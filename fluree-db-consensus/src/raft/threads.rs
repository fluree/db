//! The threads this member's Raft runs on.
//!
//! Staging a transaction computes on the process's async threads, for
//! seconds or minutes without yielding when the transaction is large. A few
//! at once hold every one of them, and a heartbeat that needs one is not
//! sent or answered until they end: the others elect a new leader over a
//! healthy one. So Raft has threads that no transaction runs on.

use crate::NodeId;
use tokio::runtime::{Builder, Handle, Runtime};

/// One can be held a while, by encoding a large snapshot say, and the other
/// still answers.
const THREADS: usize = 2;

/// A runtime for Raft's tasks, which end when it is dropped.
pub(crate) struct RaftThreads(Option<Runtime>);

impl RaftThreads {
    pub(crate) fn start(node: NodeId) -> std::io::Result<Self> {
        let runtime = Builder::new_multi_thread()
            .worker_threads(THREADS)
            .thread_name(format!("raft-{node}"))
            .enable_all()
            .build()?;
        Ok(Self(Some(runtime)))
    }

    pub(crate) fn handle(&self) -> &Handle {
        self.0.as_ref().expect("held until drop").handle()
    }
}

impl Drop for RaftThreads {
    fn drop(&mut self) {
        // Dropping a runtime waits for its threads, which panics on an async
        // one, where the last holder usually is.
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}
