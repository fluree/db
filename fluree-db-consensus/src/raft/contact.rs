//! Whether the other members can be reached at all.
//!
//! Each member opens a TCP connection to every other voter's Raft listener
//! at a fixed interval and closes it again. The peer's operating system
//! completes the connection, not its Raft tasks, so a member too busy to
//! answer a request in time, such as one staging a transaction on every
//! thread it has, still passes. A process that exited, a host that is down
//! and a network that is cut do not.
//!
//! That is what lets the leader's
//! [`LivenessMonitor`](crate::raft::liveness_monitor::LivenessMonitor) move
//! a dead member's branches in seconds and still give a slow one its time.
//!
//! Every member does this, not only the leader: when a leader dies, the one
//! elected after it already knows how long it has been unreachable.

use crate::raft::{NodeId, TypeConfig};
use openraft::Raft;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;

/// How long one connection may take, name lookup included. A lost packet
/// can fail one attempt; [`MIN_FAILURES`] allows for that.
const CONNECT_TIMEOUT: Duration = Duration::from_millis(500);

/// Failed attempts it takes to call a member unreachable, however long ago
/// the first was: this process may itself have been held up between two.
const MIN_FAILURES: u32 = 3;

/// A peer's unbroken run of failed connections.
#[derive(Clone, Copy, Debug)]
struct Failing {
    since: Instant,
    attempts: u32,
}

/// What this member knows of its peers' reachability.
#[derive(Debug, Default)]
pub struct PeerContact {
    failing: Mutex<HashMap<NodeId, Failing>>,
}

impl PeerContact {
    fn record(&self, peer: NodeId, reached: bool, started: Instant) {
        let mut failing = self.failing.lock().expect("contact lock");
        if reached {
            failing.remove(&peer);
        } else {
            failing
                .entry(peer)
                .or_insert(Failing {
                    since: started,
                    attempts: 0,
                })
                .attempts += 1;
        }
    }

    /// Since when every connection to `peer` has failed, once enough have
    /// to say so. `None` for a peer that answers or was never tried.
    pub fn unreachable_since(&self, peer: NodeId) -> Option<Instant> {
        let failing = self.failing.lock().expect("contact lock");
        failing
            .get(&peer)
            .filter(|run| run.attempts >= MIN_FAILURES)
            .map(|run| run.since)
    }

    /// Try every other voter each `interval` until cancelled.
    pub async fn run(
        self: Arc<Self>,
        raft: Arc<Raft<TypeConfig>>,
        id: NodeId,
        interval: Duration,
        cancel: CancellationToken,
    ) {
        let mut ticks = tokio::time::interval(interval);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                () = cancel.cancelled() => return,
                _ = ticks.tick() => {}
            }
            let peers: Vec<(NodeId, String)> = {
                let metrics = raft.metrics();
                let metrics = metrics.borrow();
                let membership = metrics.membership_config.membership();
                membership
                    .voter_ids()
                    .filter(|peer| *peer != id)
                    .filter_map(|peer| Some((peer, membership.get_node(&peer)?.raft_addr.clone())))
                    .collect()
            };
            self.failing
                .lock()
                .expect("contact lock")
                .retain(|peer, _| peers.iter().any(|(id, _)| id == peer));
            let started = Instant::now();
            let attempts = peers
                .iter()
                .map(|(peer, addr)| async move { (*peer, reaches(addr).await) });
            for (peer, reached) in futures::future::join_all(attempts).await {
                self.record(peer, reached, started);
            }
        }
    }
}

/// Whether a connection to `raft_addr`'s host and port succeeds. An address
/// that cannot be parsed says nothing about its member, so it passes.
async fn reaches(raft_addr: &str) -> bool {
    let Ok(url) = reqwest::Url::parse(raft_addr) else {
        return true;
    };
    let (Some(host), Some(port)) = (url.host_str(), url.port_or_known_default()) else {
        return true;
    };
    let host = host.trim_start_matches('[').trim_end_matches(']');
    matches!(
        tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect((host, port))).await,
        Ok(Ok(_))
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The listener's process never accepts, as one with every thread busy
    /// would not. Its connections complete all the same.
    #[tokio::test]
    async fn a_member_that_accepts_nothing_is_reached_until_it_is_gone() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = format!("http://{}/raft", listener.local_addr().unwrap());
        for _ in 0..5 {
            assert!(reaches(&addr).await);
        }
        drop(listener);
        assert!(!reaches(&addr).await);
    }

    #[tokio::test]
    async fn an_address_that_names_no_host_condemns_nobody() {
        assert!(reaches("not a url").await);
        assert!(reaches("unix:/run/fluree.sock").await);
    }

    #[test]
    fn a_run_of_failures_counts_from_its_first_and_ends_on_success() {
        let contact = PeerContact::default();
        let start = Instant::now();
        let at = |secs| start + Duration::from_secs(secs);
        for secs in 0..MIN_FAILURES {
            assert_eq!(contact.unreachable_since(2), None, "too few to tell");
            contact.record(2, false, at(u64::from(secs)));
        }
        assert_eq!(contact.unreachable_since(2), Some(start));
        assert_eq!(contact.unreachable_since(3), None, "another member");

        contact.record(2, true, at(10));
        assert_eq!(contact.unreachable_since(2), None);
        contact.record(2, false, at(11));
        assert_eq!(contact.unreachable_since(2), None, "a new run");
    }
}
