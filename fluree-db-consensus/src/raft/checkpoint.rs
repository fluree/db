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
use super::{NodeId, TypeConfig};
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Query, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response as HttpResponse};
use axum::routing::{get, post};
use axum::{Json, Router};
use openraft::error::{CheckIsLeaderError, ClientWriteError, RaftError};
use openraft::Raft;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::sync::Arc;

/// Most bytes of a checkpoint file one restore part carries.
pub const PART_BYTES: usize = 128 * 1024;

/// Longest restore operation name [`install`] proposes.
pub const MAX_OPERATION_BYTES: usize = 256;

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
    #[error("restore refused: {0}")]
    Refused(RestoreRefusal),
    /// This node stopped leading, or never led. A run on the leader
    /// resumes the restore.
    #[error("not leader{}", leader_hint(*leader))]
    NotLeader { leader: Option<NodeId> },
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
        .map_err(|e| match e {
            RaftError::APIError(ClientWriteError::ForwardToLeader(to)) => InstallError::NotLeader {
                leader: to.leader_id,
            },
            other => InstallError::Propose(other.to_string()),
        })
}

fn leader_hint(leader: Option<NodeId>) -> String {
    leader.map_or_else(String::new, |id| format!(" — try node {id}"))
}

fn refused(response: Response) -> InstallError {
    match response {
        Response::RestoreRefused { reason } => InstallError::Refused(reason),
        other => InstallError::Unexpected(format!("{other:?}")),
    }
}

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

#[derive(Clone)]
struct CheckpointAdmin {
    raft: Arc<Raft<TypeConfig>>,
    state: SharedState,
}

/// Checkpoint routes, for the cluster admin router and its operator
/// credentials:
///
/// - `GET` [`CHECKPOINT_PATH`]: on the leader, after a linearizable read,
///   its applied state as a checkpoint file, so the checkpoint holds every
///   write acknowledged before the request.
/// - `POST` [`RESTORE_PATH`]`?operation=<id>`: [`install`] the posted
///   checkpoint file into this group, which must hold no data, answered
///   with [`Restored`]. Posting again resumes the operation.
///
/// Both need the leader: a follower answers 421 naming it, as the other
/// cluster routes do.
pub fn admin_router(raft: Arc<Raft<TypeConfig>>, state: SharedState) -> Router {
    Router::new()
        .route(CHECKPOINT_PATH, get(handle_checkpoint))
        .route(
            RESTORE_PATH,
            post(handle_restore).layer(DefaultBodyLimit::max(RESTORE_MAX_BODY_BYTES)),
        )
        .with_state(CheckpointAdmin { raft, state })
}

fn not_leader(leader: Option<NodeId>) -> HttpResponse {
    (
        StatusCode::MISDIRECTED_REQUEST,
        format!("not leader{}", leader_hint(leader)),
    )
        .into_response()
}

async fn handle_checkpoint(State(admin): State<CheckpointAdmin>) -> HttpResponse {
    if let Err(e) = admin.raft.ensure_linearizable().await {
        return match e {
            RaftError::APIError(CheckIsLeaderError::ForwardToLeader(to)) => {
                not_leader(to.leader_id)
            }
            RaftError::APIError(other) => {
                (StatusCode::SERVICE_UNAVAILABLE, other.to_string()).into_response()
            }
            RaftError::Fatal(fatal) => {
                (StatusCode::INTERNAL_SERVER_ERROR, fatal.to_string()).into_response()
            }
        };
    }
    match capture(&admin.state).await {
        Ok(checkpoint) => (
            [(header::CONTENT_TYPE, "application/json")],
            checkpoint.to_json(),
        )
            .into_response(),
        Err(e @ CaptureError::Refused(_)) => (StatusCode::CONFLICT, e.to_string()).into_response(),
        Err(e @ CaptureError::NothingApplied) => {
            (StatusCode::SERVICE_UNAVAILABLE, e.to_string()).into_response()
        }
    }
}

async fn handle_restore(
    State(admin): State<CheckpointAdmin>,
    Query(query): Query<RestoreQuery>,
    file: Bytes,
) -> HttpResponse {
    match install(&admin.raft, &query.operation, &file).await {
        Ok(log_index) => Json(Restored { log_index }).into_response(),
        Err(InstallError::NotLeader { leader }) => not_leader(leader),
        Err(e @ (InstallError::OperationTooLong(_) | InstallError::Unreadable(_))) => {
            (StatusCode::BAD_REQUEST, e.to_string()).into_response()
        }
        Err(e @ InstallError::Refused(_)) => (StatusCode::CONFLICT, e.to_string()).into_response(),
        Err(e @ InstallError::Propose(_)) => {
            (StatusCode::SERVICE_UNAVAILABLE, e.to_string()).into_response()
        }
        Err(e @ InstallError::Unexpected(_)) => {
            (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft::state_machine::{checkpoint_fixture, NewLedger};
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
