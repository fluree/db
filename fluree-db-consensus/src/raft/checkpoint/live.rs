//! Capture from a running group, install into one, and the admin routes
//! that serve both.

use super::super::app::SharedState;
use super::super::state_machine::{
    CaptureRefusal, CheckpointData, CheckpointSource, Command, Response, RestoreCommand,
    RestoreRefusal,
};
use super::super::{NodeId, TypeConfig};
use super::{
    checkpoint_digest, NameServiceCheckpoint, RestoreAbort, RestoreMarker, RestoreQuery,
    RestoreStore, Restored, UnreadableCheckpoint, CHECKPOINT_FORMAT, CHECKPOINT_PATH,
    MAX_OPERATION_BYTES, PART_BYTES, RESTORE_ABORT_PATH, RESTORE_MARKER_KEY,
    RESTORE_MAX_BODY_BYTES, RESTORE_PATH, RESTORE_STORE_PATH,
};
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Query, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response as HttpResponse};
use axum::routing::{get, post};
use axum::{Json, Router};
use fluree_db_core::Storage;
use openraft::error::{CheckIsLeaderError, ClientWriteError, RaftError};
use openraft::Raft;
use std::collections::BTreeSet;
use std::sync::{Arc, OnceLock};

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

/// Abort restore `operation` in the group `raft` leads: discard the parts
/// it staged, so another operation can restore into the group. An
/// operation that committed is not undone; the answer says where it
/// installed. Run on the leader.
pub async fn abort(raft: &Raft<TypeConfig>, operation: &str) -> Result<RestoreAbort, InstallError> {
    if operation.len() > MAX_OPERATION_BYTES {
        return Err(InstallError::OperationTooLong(operation.len()));
    }
    let command = RestoreCommand::Abort {
        operation: operation.to_string(),
    };
    match propose(raft, command).await? {
        Response::RestoreAborted => Ok(RestoreAbort::Discarded),
        Response::Restored { log_index } => Ok(RestoreAbort::Installed { log_index }),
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

/// The store this node reads ledgers from, once the engine is attached.
pub type AttachedStore = Arc<OnceLock<Arc<dyn Storage>>>;

#[derive(Clone)]
struct CheckpointAdmin {
    raft: Arc<Raft<TypeConfig>>,
    state: SharedState,
    store: AttachedStore,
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
/// - `POST` [`RESTORE_ABORT_PATH`]`?operation=<id>`: [`abort`] the
///   operation, answered with [`RestoreAbort`].
/// - `GET` [`RESTORE_STORE_PATH`]`?operation=<id>`: whether `store` holds
///   the operation's marker, answered with [`RestoreStore`]. A restore asks
///   before it copies, so one that writes a store this cluster does not
///   read stops there.
///
/// All need the leader: a follower answers 421 naming it, as the other
/// cluster routes do.
pub fn admin_router(
    raft: Arc<Raft<TypeConfig>>,
    state: SharedState,
    store: AttachedStore,
) -> Router {
    Router::new()
        .route(CHECKPOINT_PATH, get(handle_checkpoint))
        .route(
            RESTORE_PATH,
            post(handle_restore).layer(DefaultBodyLimit::max(RESTORE_MAX_BODY_BYTES)),
        )
        .route(RESTORE_ABORT_PATH, post(handle_abort))
        .route(RESTORE_STORE_PATH, get(handle_store))
        .with_state(CheckpointAdmin { raft, state, store })
}

fn not_leader(leader: Option<NodeId>) -> HttpResponse {
    (
        StatusCode::MISDIRECTED_REQUEST,
        format!("not leader{}", leader_hint(leader)),
    )
        .into_response()
}

/// Fails, with the answer to give, unless this node leads.
async fn leading(raft: &Raft<TypeConfig>) -> Result<(), HttpResponse> {
    raft.ensure_linearizable()
        .await
        .map(|_| ())
        .map_err(|e| match e {
            RaftError::APIError(CheckIsLeaderError::ForwardToLeader(to)) => {
                not_leader(to.leader_id)
            }
            RaftError::APIError(other) => {
                (StatusCode::SERVICE_UNAVAILABLE, other.to_string()).into_response()
            }
            RaftError::Fatal(fatal) => {
                (StatusCode::INTERNAL_SERVER_ERROR, fatal.to_string()).into_response()
            }
        })
}

async fn handle_checkpoint(State(admin): State<CheckpointAdmin>) -> HttpResponse {
    if let Err(answer) = leading(&admin.raft).await {
        return answer;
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
        Err(e) => install_failure(e),
    }
}

async fn handle_store(
    State(admin): State<CheckpointAdmin>,
    Query(query): Query<RestoreQuery>,
) -> HttpResponse {
    if let Err(answer) = leading(&admin.raft).await {
        return answer;
    }
    let Some(store) = admin.store.get() else {
        let why = "this node has no store attached that it can look in";
        return (StatusCode::SERVICE_UNAVAILABLE, why).into_response();
    };
    let address = format!("fluree:{}://{RESTORE_MARKER_KEY}", store.storage_method());
    let holds_marker = match store.read_bytes(&address).await {
        Ok(bytes) => serde_json::from_slice::<RestoreMarker>(&bytes)
            .is_ok_and(|marker| marker.operation == query.operation),
        Err(fluree_db_core::Error::NotFound(_)) => false,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    };
    Json(RestoreStore { holds_marker }).into_response()
}

async fn handle_abort(
    State(admin): State<CheckpointAdmin>,
    Query(query): Query<RestoreQuery>,
) -> HttpResponse {
    match abort(&admin.raft, &query.operation).await {
        Ok(outcome) => Json(outcome).into_response(),
        Err(e) => install_failure(e),
    }
}

fn install_failure(e: InstallError) -> HttpResponse {
    match e {
        InstallError::NotLeader { leader } => not_leader(leader),
        e @ (InstallError::OperationTooLong(_) | InstallError::Unreadable(_)) => {
            (StatusCode::BAD_REQUEST, e.to_string()).into_response()
        }
        e @ InstallError::Refused(_) => (StatusCode::CONFLICT, e.to_string()).into_response(),
        e @ InstallError::Propose(_) => {
            (StatusCode::SERVICE_UNAVAILABLE, e.to_string()).into_response()
        }
        e @ InstallError::Unexpected(_) => {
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
