//! Checkpoints of the replicated nameservice: capture and restore.
//!
//! A checkpoint ([`NameServiceCheckpoint`]) is the nameservice's data as of
//! one applied log entry, in a versioned form meant to be kept outside the
//! cluster and read by later releases: JSON, with every map as entries in
//! key order, so equal states write equal bytes. It leaves out what belongs
//! to the group that wrote it; see
//! [`state_machine::restore`](super::state_machine) for what is kept.
//!
//! [`capture`] takes one from a node's applied state without proposing
//! anything. [`install`] restores a checkpoint file into a group that holds
//! no data, through the restore commands, and can be run again after it
//! stops.

pub use super::state_machine::{
    checkpoint_digest, NameServiceCheckpoint, UnreadableCheckpoint, CHECKPOINT_FORMAT,
};
use serde::{Deserialize, Serialize};

#[cfg(feature = "raft")]
mod live;
#[cfg(feature = "raft")]
pub use live::{admin_router, capture, install, CaptureError, InstallError};

/// Most bytes of a checkpoint file one restore part carries.
pub const PART_BYTES: usize = 128 * 1024;

/// Longest restore operation name [`install`] proposes.
pub const MAX_OPERATION_BYTES: usize = 256;

/// Path of the checkpoint route under the cluster admin router.
pub const CHECKPOINT_PATH: &str = "/checkpoint";

/// Path of the restore route under the cluster admin router.
pub const RESTORE_PATH: &str = "/restore";

/// Largest checkpoint file the restore route accepts, as an install
/// snapshot body may be.
pub const RESTORE_MAX_BODY_BYTES: usize = 1024 * 1024 * 1024;

/// The restore route's query: the operation the install runs as.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RestoreQuery {
    pub operation: String,
}

/// The restore route's answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Restored {
    /// The log index of the commit that installed the checkpoint.
    pub log_index: u64,
}
