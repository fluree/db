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
//! stops. [`abort`] discards what a stopped install staged.

pub use super::state_machine::{
    checkpoint_digest, NameServiceCheckpoint, UnreadableCheckpoint, CHECKPOINT_FORMAT,
};
use serde::{Deserialize, Serialize};

#[cfg(feature = "raft")]
mod live;
#[cfg(feature = "raft")]
pub use live::{abort, admin_router, capture, install, AttachedStore, CaptureError, InstallError};

/// Most bytes of a checkpoint file one restore part carries.
pub const PART_BYTES: usize = 128 * 1024;

/// Longest restore operation name [`install`] proposes.
pub const MAX_OPERATION_BYTES: usize = 256;

/// Path of the checkpoint route under the cluster admin router.
pub const CHECKPOINT_PATH: &str = "/checkpoint";

/// Path of the restore route under the cluster admin router.
pub const RESTORE_PATH: &str = "/restore";

/// Path of the restore abort route under the cluster admin router.
pub const RESTORE_ABORT_PATH: &str = "/restore/abort";

/// Path of the route that says whether the cluster reads a restore's store,
/// under the cluster admin router.
pub const RESTORE_STORE_PATH: &str = "/restore/store";

/// Where a restore that writes a cluster's store leaves its
/// [`RestoreMarker`], relative to the store's root.
pub const RESTORE_MARKER_KEY: &str = "@backup/restore.json";

/// Names the restore that is writing a store, in the store itself.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RestoreMarker {
    pub operation: String,
    pub checkpoint: String,
    /// Names the store, from when the restore first found it empty. What a
    /// restore copied is recorded under it, so records of another store, or
    /// of this one before it was emptied, are never taken for it.
    pub store: String,
}

/// The restore store route's answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RestoreStore {
    /// Whether the store this cluster reads holds the operation's marker.
    pub holds_marker: bool,
}

/// Largest checkpoint file the restore route accepts, as an install
/// snapshot body may be.
pub const RESTORE_MAX_BODY_BYTES: usize = 1024 * 1024 * 1024;

/// The restore routes' query: the operation the install runs as.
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

/// The restore abort route's answer: where the operation stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "outcome")]
pub enum RestoreAbort {
    /// Nothing of the operation is staged, and it installed nothing.
    Discarded,
    /// The operation installed its checkpoint, at this log index: there is
    /// nothing to abort.
    Installed { log_index: u64 },
}
