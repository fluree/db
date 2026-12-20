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

use super::app::SharedState;
pub use super::state_machine::{
    checkpoint_digest, NameServiceCheckpoint, UnreadableCheckpoint, CHECKPOINT_FORMAT,
};
use super::state_machine::{
    CaptureRefusal, CheckpointData, CheckpointSource, Command, Response, RestoreCommand,
    RestoreRefusal,
};
use super::TypeConfig;
use openraft::Raft;
use std::collections::BTreeSet;

/// Most bytes of a checkpoint file one restore part carries.
pub const PART_BYTES: usize = 128 * 1024;

/// Longest restore operation name [`install`] proposes.
pub const MAX_OPERATION_BYTES: usize = 256;

/// Most bytes the log entry of one restore part encodes to: [`PART_BYTES`],
/// the operation name, and the entry's own framing.
///
/// openraft sends up to `max_payload_entries` log entries in one append
/// request, and a peer refuses a request larger than
/// `append_entries_max_body_bytes`. A follower catching up across a restore
/// receives its parts in full batches, so
/// [`RaftIntegration::bootstrap`](super::integration::RaftIntegration::bootstrap)
/// caps a batch at what fits that limit in entries of this size. Under the
/// defaults (300 entries, 64 MiB) the cap changes nothing.
pub const PART_ENTRY_BYTES: u64 = (PART_BYTES + MAX_OPERATION_BYTES + 256) as u64;

/// Why a checkpoint could not be captured.
#[derive(Debug, thiserror::Error)]
pub enum CaptureError {
    #[error(transparent)]
    Refused(#[from] CaptureRefusal),
    #[error("this node has applied no log entry yet")]
    NothingApplied,
}

/// Why a checkpoint could not be installed.
#[derive(Debug, thiserror::Error)]
pub enum InstallError {
    #[error("the operation name is {0} bytes; at most {MAX_OPERATION_BYTES} are allowed")]
    OperationTooLong(usize),
    #[error(transparent)]
    Unreadable(#[from] UnreadableCheckpoint),
    #[error("restore refused: {0:?}")]
    Refused(RestoreRefusal),
    #[error("restore proposal failed: {0}")]
    Propose(String),
    #[error("unexpected response to a restore command: {0}")]
    Unexpected(String),
}

/// This node's applied state as a checkpoint. The state is cloned under the
/// read lock, as a snapshot build clones it, and converted after the lock
/// is released.
///
/// A follower's applied state can trail the leader's. To capture every
/// write acknowledged before a point, capture on the leader after
/// [`Raft::ensure_linearizable`]; the checkpoint's source names the entry
/// it holds either way.
pub async fn capture(state: &SharedState) -> Result<NameServiceCheckpoint, CaptureError> {
    let (captured, applied) = {
        let (guard, applied) = state.read_applied().await;
        (guard.clone(), applied)
    };
    let applied = applied.ok_or(CaptureError::NothingApplied)?;
    Ok(NameServiceCheckpoint {
        format: CHECKPOINT_FORMAT,
        source: CheckpointSource {
            term: applied.term,
            index: applied.index,
        },
        data: CheckpointData::capture(captured)?,
    })
}

/// Install the checkpoint file `file` into the group `raft` leads, as
/// restore `operation`, returning the log index of the commit.
///
/// Run on the leader. The file is read before anything is proposed, then
/// sent as it is in pieces of [`PART_BYTES`], and the group installs it
/// only if the pieces joined have the [`checkpoint_digest`] the operation
/// names. Resumable: run again with the same operation and file after a
/// failure, it sends only the parts not yet staged, and once committed it
/// answers with the commit's index. The same operation with another file
/// is refused.
pub async fn install(
    raft: &Raft<TypeConfig>,
    operation: &str,
    file: &[u8],
) -> Result<u64, InstallError> {
    if operation.len() > MAX_OPERATION_BYTES {
        return Err(InstallError::OperationTooLong(operation.len()));
    }
    NameServiceCheckpoint::from_json(file)?;
    let pieces: Vec<&[u8]> = file.chunks(PART_BYTES).collect();
    let count = u32::try_from(pieces.len())
        .map_err(|_| InstallError::Unexpected(format!("{} parts", pieces.len())))?;
    let begin = RestoreCommand::Begin {
        operation: operation.to_string(),
        digest: checkpoint_digest(file),
        parts: count,
    };
    let received: BTreeSet<u32> = match propose(raft, begin).await? {
        Response::RestoreStaging { received } => received.into_iter().collect(),
        Response::Restored { log_index } => return Ok(log_index),
        other => return Err(refused(other)),
    };
    for (number, piece) in (0..count).zip(pieces) {
        if received.contains(&number) {
            continue;
        }
        let part = RestoreCommand::Part {
            operation: operation.to_string(),
            number,
            bytes: piece.to_vec(),
        };
        match propose(raft, part).await? {
            Response::RestorePartStaged { .. } => {}
            Response::Restored { log_index } => return Ok(log_index),
            other => return Err(refused(other)),
        }
    }
    let commit = RestoreCommand::Commit {
        operation: operation.to_string(),
    };
    match propose(raft, commit).await? {
        Response::Restored { log_index } => Ok(log_index),
        other => Err(refused(other)),
    }
}

async fn propose(
    raft: &Raft<TypeConfig>,
    command: RestoreCommand,
) -> Result<Response, InstallError> {
    raft.client_write(Command::Restore(command))
        .await
        .map(|written| written.data)
        .map_err(|e| InstallError::Propose(e.to_string()))
}

fn refused(response: Response) -> InstallError {
    match response {
        Response::RestoreRefused { reason } => InstallError::Refused(reason),
        other => InstallError::Unexpected(format!("{other:?}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft::state_machine::{checkpoint_fixture, NewLedger, RestoreCommand};
    use crate::raft::state_machine_adapter::{NameServiceObserver, StateMachineAdapter};
    use crate::raft::storage::memory::MemoryRaftStorage;
    use openraft::storage::RaftStateMachine;
    use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId};
    use std::sync::Arc;

    fn checkpoint() -> NameServiceCheckpoint {
        NameServiceCheckpoint {
            format: CHECKPOINT_FORMAT,
            source: CheckpointSource { term: 2, index: 31 },
            data: CheckpointData::capture(checkpoint_fixture()).unwrap(),
        }
    }

    #[test]
    fn a_checkpoint_round_trips_through_json() {
        let checkpoint = checkpoint();
        let json = checkpoint.to_json();
        assert_eq!(NameServiceCheckpoint::from_json(&json).unwrap(), checkpoint);
    }

    /// States holding the same data in hash maps, each of which iterates
    /// in an order of its own.
    #[test]
    fn equal_states_write_equal_bytes() {
        let file = checkpoint().to_json();
        for _ in 0..8 {
            assert_eq!(checkpoint().to_json(), file);
        }
    }

    #[test]
    fn an_unknown_format_is_refused_before_anything_else_is_read() {
        let unknown = br#"{"format": 2, "something": "else"}"#;
        assert_eq!(
            NameServiceCheckpoint::from_json(unknown),
            Err(UnreadableCheckpoint::UnsupportedFormat(2))
        );
        assert!(matches!(
            NameServiceCheckpoint::from_json(br#"{"format": 1}"#),
            Err(UnreadableCheckpoint::Malformed(_))
        ));
    }

    /// The bound a batch of restore parts is capped by holds every part.
    #[test]
    fn a_restore_part_entry_fits_its_bound() {
        let entry: Entry<TypeConfig> = Entry {
            log_id: LogId {
                leader_id: CommittedLeaderId::new(u64::MAX, u64::MAX),
                index: u64::MAX,
            },
            payload: EntryPayload::Normal(Command::Restore(RestoreCommand::Part {
                operation: "o".repeat(MAX_OPERATION_BYTES),
                number: u32::MAX,
                bytes: vec![u8::MAX; PART_BYTES],
            })),
        };
        let encoded = postcard::to_allocvec(&entry).unwrap().len() as u64;
        assert!(
            encoded <= PART_ENTRY_BYTES,
            "{encoded} > {PART_ENTRY_BYTES}"
        );
        let batch = openraft::Config::default().max_payload_entries;
        let limit =
            fluree_raft_core::network::RaftTransportConfig::default().append_entries_max_body_bytes;
        assert!(
            batch * PART_ENTRY_BYTES <= limit as u64,
            "the default batch is capped"
        );
    }

    fn log_id(index: u64) -> LogId<crate::raft::NodeId> {
        LogId {
            leader_id: CommittedLeaderId::new(3, 0),
            index,
        }
    }

    #[tokio::test]
    async fn a_capture_names_the_entry_its_state_was_reduced_through() {
        let mut sm = StateMachineAdapter::new(
            Arc::new(MemoryRaftStorage::new()),
            NameServiceObserver::new(),
        );
        assert!(matches!(
            capture(&sm.shared_state()).await,
            Err(CaptureError::NothingApplied)
        ));
        let create = |index: u64, ledger: &str| Entry::<TypeConfig> {
            log_id: log_id(index),
            payload: EntryPayload::Normal(Command::CreateLedger(NewLedger {
                ledger_id: ledger.into(),
                branch: "main".into(),
                created_at_millis: 0,
            })),
        };
        sm.apply([create(1, "a/db"), create(2, "b/db")])
            .await
            .unwrap();
        let checkpoint = capture(&sm.shared_state()).await.unwrap();
        assert_eq!(checkpoint.source, CheckpointSource { term: 3, index: 2 });
        let ledgers: Vec<&str> = checkpoint
            .data
            .ledgers
            .iter()
            .map(|(name, _)| name.as_str())
            .collect();
        assert_eq!(ledgers, ["a/db", "b/db"]);
    }
}
