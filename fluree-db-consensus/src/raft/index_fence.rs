//! The index fence for a Raft cluster: the leader arbitrates.
//!
//! Every member runs an indexer worker over the one storage, so a collector
//! pass on one member must not release a blob a build on another reproduces
//! (see [`fluree_db_indexer::fence`]). The leader holds the
//! [`FenceArbiter`]; other members reach it over [`INDEX_FENCE_PATH`], and
//! their ticketed publishes are checked as `apply_index_head` proposes them.
//!
//! The arbiter's term is the leader's Raft term. A window is granted only
//! once the leader confirms with a quorum that it still leads, and its lease
//! runs from before that confirmation, so it ends before any later leader
//! issues a ticket. A member granted a window waits until it has applied the
//! leader's log as of the grant, so the heads it releases against include
//! every publish the window waited for.

use crate::raft::nameservice::RaftNameService;
use crate::raft::nameservice::{index_head_outcome, ApplyIndexHeadError, IndexHeadPublish};
use crate::raft::{NodeId, TypeConfig};
use async_trait::async_trait;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::Router;
use fluree_db_core::ContentId;
use fluree_db_indexer::fence::{
    BuildTicket, FenceArbiter, FenceError, IndexFence, PublishPermit, WindowKind, WindowLease,
};
use openraft::Raft;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

/// Path under the Raft listener for fence calls from members that do not
/// lead.
pub const INDEX_FENCE_PATH: &str = "/index_fence";

const INDEX_FENCE_MAX_BODY_BYTES: usize = 16 * 1024;

/// The longest a member asks the leader to hold a window request open, so
/// the call ends well inside its HTTP timeout.
const MAX_REMOTE_WAIT: Duration = Duration::from_secs(5);

#[derive(Debug, Serialize, Deserialize)]
enum FenceRequest {
    BeginBuild {
        ledger_name: String,
    },
    EndBuild {
        ledger_name: String,
        ticket: BuildTicket,
    },
    OpenWindow {
        ledger_name: String,
        kind: WindowKind,
        wait_ms: u64,
    },
    RenewWindow {
        ledger_name: String,
        lease: WindowLease,
    },
    CloseWindow {
        ledger_name: String,
        lease: WindowLease,
    },
}

#[derive(Debug, Serialize, Deserialize)]
enum FenceResponse {
    Ticket(Option<BuildTicket>),
    Opened(Option<Grant>),
    Renewed(bool),
    Done,
    NotLeader,
    Unavailable(String),
}

#[derive(Debug, Serialize, Deserialize)]
struct Grant {
    lease: WindowLease,
    ttl_ms: u64,
    /// The leader's applied log index once the window opened.
    applied_index: Option<u64>,
}

/// [`IndexFence`] for a Raft member. See the module docs.
pub struct RaftIndexFence {
    raft: Arc<Raft<TypeConfig>>,
    id: NodeId,
    arbiter: Arc<FenceArbiter>,
    nameservice: Arc<RaftNameService>,
}

impl std::fmt::Debug for RaftIndexFence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RaftIndexFence")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl RaftIndexFence {
    /// `arbiter` must be the one `nameservice` checks ticketed publishes
    /// against ([`RaftNameService::with_fence_arbiter`]).
    pub fn new(
        raft: Arc<Raft<TypeConfig>>,
        id: NodeId,
        arbiter: Arc<FenceArbiter>,
        nameservice: Arc<RaftNameService>,
    ) -> Self {
        Self {
            raft,
            id,
            arbiter,
            nameservice,
        }
    }

    /// The leader's term, when this member leads.
    fn leading_term(&self) -> Option<u64> {
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow();
        (metrics.current_leader == Some(self.id)).then_some(metrics.current_term)
    }

    fn applied_index(&self) -> Option<u64> {
        self.raft.metrics().borrow().last_applied.map(|l| l.index)
    }

    /// Answer a fence call as the leader.
    async fn serve(&self, request: FenceRequest) -> FenceResponse {
        let Some(term) = self.leading_term() else {
            return FenceResponse::NotLeader;
        };
        match request {
            FenceRequest::BeginBuild { ledger_name } => {
                FenceResponse::Ticket(self.arbiter.begin_build(term, &ledger_name))
            }
            FenceRequest::EndBuild {
                ledger_name,
                ticket,
            } => {
                self.arbiter.end_build(term, &ledger_name, ticket);
                FenceResponse::Done
            }
            FenceRequest::OpenWindow {
                ledger_name,
                kind,
                wait_ms,
            } => {
                let asked = Instant::now();
                if let Err(e) = self.raft.ensure_linearizable().await {
                    return FenceResponse::Unavailable(e.to_string());
                }
                if self.leading_term() != Some(term) {
                    return FenceResponse::NotLeader;
                }
                let wait = Duration::from_millis(wait_ms);
                let lease = self
                    .arbiter
                    .open_window(term, &ledger_name, kind, wait, asked)
                    .await;
                FenceResponse::Opened(lease.map(|lease| Grant {
                    lease,
                    ttl_ms: self.arbiter.ttl().as_millis() as u64,
                    applied_index: self.applied_index(),
                }))
            }
            FenceRequest::RenewWindow { ledger_name, lease } => {
                let asked = Instant::now();
                if self.raft.ensure_linearizable().await.is_err() {
                    return FenceResponse::Renewed(false);
                }
                FenceResponse::Renewed(self.arbiter.renew_window(term, &ledger_name, lease, asked))
            }
            FenceRequest::CloseWindow { ledger_name, lease } => {
                self.arbiter.close_window(term, &ledger_name, lease);
                FenceResponse::Done
            }
        }
    }

    /// Make a fence call: served here when this member leads, else by the
    /// leader.
    async fn call(
        &self,
        request: FenceRequest,
        wait: Duration,
    ) -> Result<FenceResponse, FenceError> {
        if self.leading_term().is_some() {
            return match self.serve(request).await {
                FenceResponse::NotLeader => Err(FenceError::Unavailable(
                    "this member stopped leading".to_string(),
                )),
                FenceResponse::Unavailable(e) => Err(FenceError::Unavailable(e)),
                answer => Ok(answer),
            };
        }
        let body = postcard::to_allocvec(&request)
            .map_err(|e| FenceError::Unavailable(format!("encode fence request: {e}")))?;
        let timeout = self
            .nameservice
            .leader_request_timeout()
            .unwrap_or(Duration::from_secs(10))
            + wait;
        let bytes = self
            .nameservice
            .post_to_leader(INDEX_FENCE_PATH, body, timeout)
            .await
            .map_err(FenceError::Unavailable)?
            .ok_or_else(|| {
                FenceError::Unavailable(format!(
                    "the leader runs a release without {INDEX_FENCE_PATH}; this member builds \
                     and collects nothing until it is upgraded"
                ))
            })?;
        match postcard::from_bytes(&bytes) {
            Ok(FenceResponse::NotLeader) => Err(FenceError::Unavailable(
                "the member asked no longer leads".to_string(),
            )),
            Ok(FenceResponse::Unavailable(e)) => Err(FenceError::Unavailable(e)),
            Ok(answer) => Ok(answer),
            Err(e) => Err(FenceError::Unavailable(format!(
                "decode fence response: {e}"
            ))),
        }
    }

    /// Wait until this member has applied the leader's log up to `index`.
    async fn catch_up_to(&self, index: Option<u64>) -> Result<(), FenceError> {
        let Some(index) = index else {
            return Ok(());
        };
        self.raft
            .wait(Some(MAX_REMOTE_WAIT))
            .applied_index_at_least(Some(index), "index fence window")
            .await
            .map(|_| ())
            .map_err(|e| FenceError::Unavailable(format!("apply the leader's log: {e}")))
    }
}

fn unexpected(answer: FenceResponse) -> FenceError {
    FenceError::Unavailable(format!("unexpected fence response: {answer:?}"))
}

#[async_trait]
impl IndexFence for RaftIndexFence {
    async fn begin_build(&self, ledger_name: &str) -> Result<Option<BuildTicket>, FenceError> {
        let request = FenceRequest::BeginBuild {
            ledger_name: ledger_name.to_string(),
        };
        match self.call(request, Duration::ZERO).await? {
            FenceResponse::Ticket(ticket) => Ok(ticket),
            other => Err(unexpected(other)),
        }
    }

    async fn end_build(&self, ledger_name: &str, ticket: BuildTicket) {
        let request = FenceRequest::EndBuild {
            ledger_name: ledger_name.to_string(),
            ticket,
        };
        if let Err(e) = self.call(request, Duration::ZERO).await {
            tracing::debug!(ledger_name, error = %e, "index fence ticket not returned");
        }
    }

    async fn publish_index(
        &self,
        ticket: BuildTicket,
        ledger_id: &str,
        basis: fluree_db_nameservice::WriteBasis,
        index_t: i64,
        index_id: &ContentId,
    ) -> Result<(), FenceError> {
        let args = IndexHeadPublish::new(ledger_id, &basis, index_t, index_id, false, Some(ticket));
        match self.nameservice.index_head_publish_outcome(args).await {
            Ok(Err(ApplyIndexHeadError::Fenced(reason))) => Err(FenceError::Refused(reason)),
            Ok(outcome) => index_head_outcome(outcome).map_err(FenceError::Publish),
            Err(e) => Err(FenceError::Publish(e)),
        }
    }

    async fn open_window(
        &self,
        ledger_name: &str,
        kind: WindowKind,
        wait: Duration,
    ) -> Result<Option<(WindowLease, Duration)>, FenceError> {
        let leads = self.leading_term().is_some();
        let wait = if leads {
            wait
        } else {
            wait.min(MAX_REMOTE_WAIT)
        };
        let request = FenceRequest::OpenWindow {
            ledger_name: ledger_name.to_string(),
            kind,
            wait_ms: wait.as_millis() as u64,
        };
        let grant = match self.call(request, wait).await? {
            FenceResponse::Opened(Some(grant)) => grant,
            FenceResponse::Opened(None) => return Ok(None),
            other => return Err(unexpected(other)),
        };
        if !leads {
            if let Err(e) = self.catch_up_to(grant.applied_index).await {
                self.close_window(ledger_name, grant.lease).await;
                return Err(e);
            }
        }
        Ok(Some((grant.lease, Duration::from_millis(grant.ttl_ms))))
    }

    async fn renew_window(
        &self,
        ledger_name: &str,
        lease: WindowLease,
    ) -> Result<bool, FenceError> {
        let request = FenceRequest::RenewWindow {
            ledger_name: ledger_name.to_string(),
            lease,
        };
        match self.call(request, Duration::ZERO).await? {
            FenceResponse::Renewed(renewed) => Ok(renewed),
            other => Err(unexpected(other)),
        }
    }

    async fn admit_publish(
        &self,
        ledger_name: &str,
        ticket: BuildTicket,
    ) -> Result<PublishPermit, FenceError> {
        // Only the leader builds what publishes this way.
        let Some(term) = self.leading_term() else {
            return Err(FenceError::Unavailable(
                "only the leader admits a publish outside apply_index_head".to_string(),
            ));
        };
        self.arbiter
            .begin_publish_owned(term, ledger_name, ticket)
            .map_err(FenceError::Refused)
    }

    async fn close_window(&self, ledger_name: &str, lease: WindowLease) {
        let request = FenceRequest::CloseWindow {
            ledger_name: ledger_name.to_string(),
            lease,
        };
        if let Err(e) = self.call(request, Duration::ZERO).await {
            tracing::debug!(ledger_name, error = %e, "index fence window not closed; it lapses");
        }
    }
}

/// Router for [`INDEX_FENCE_PATH`], mounted on the Raft listener beside
/// `apply_index_head`, with the same intra-cluster trust posture.
pub fn index_fence_router(fence: Arc<RaftIndexFence>) -> Router {
    Router::new()
        .route(
            INDEX_FENCE_PATH,
            post(handle_index_fence).layer(DefaultBodyLimit::max(INDEX_FENCE_MAX_BODY_BYTES)),
        )
        .with_state(fence)
}

async fn handle_index_fence(
    State(fence): State<Arc<RaftIndexFence>>,
    body: axum::body::Bytes,
) -> Response {
    let request: FenceRequest = match postcard::from_bytes(&body) {
        Ok(request) => request,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                format!("postcard decode error on fence request: {e}"),
            )
                .into_response();
        }
    };
    let answer = fence.serve(request).await;
    match postcard::to_allocvec(&answer) {
        Ok(bytes) => (
            StatusCode::OK,
            [(axum::http::header::CONTENT_TYPE, "application/octet-stream")],
            bytes,
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("postcard encode error on fence response: {e}"),
        )
            .into_response(),
    }
}
