//! `NameService` adapter over the replicated state machine.
//!
//! Cluster nodes need a way to resolve current ledger heads and to
//! publish index-build results without faking the broader nameservice
//! trait surface. [`RaftNameService`] does both:
//!
//! - **Reads** ([`NameServiceLookup`]) go straight to the shared
//!   [`SharedState`](super::state_machine_adapter::SharedState) the
//!   state-machine adapter writes to under apply — followers (and
//!   the leader, before its local cache catches up) observe
//!   committed log state without an openraft RPC.
//! - **Index publishing** ([`IndexPublisher`]) proposes
//!   [`Command::AdvanceIndexHead`](super::state_machine::Command::AdvanceIndexHead)
//!   through Raft via the held handle. Every node's state machine
//!   then updates its
//!   [`RefEntry::index`](super::state_machine::RefEntry::index) under
//!   apply, so subsequent reads observe the new index head as soon
//!   as the entry commits.
//! - **Commit publishing** ([`CommitPublisher`]) proposes
//!   [`Command::ApplyHead`](super::state_machine::Command::ApplyHead)
//!   against the current per-branch queue front. The caller (the
//!   queue worker) stages and writes the commit blob before invoking
//!   `publish_commit`; the trait method only handles the head
//!   advance. The `queue_id` is sampled from the shared state at
//!   call time — the state machine validates the front matches at
//!   apply time and returns [`QueueDesync`](super::state_machine::DesyncReason)
//!   on a race.
//!
//! # Stale-publish handling
//!
//! Only the current leader has a meaningful publish path. A
//! stepped-down leader whose in-flight indexer build finishes a tick
//! after the transition hits openraft's
//! [`ClientWriteError::ForwardToLeader`] — we map that to `Ok(())`
//! because the new leader will run its own build against its own
//! state, and rejecting the call would just produce log noise.
//!
//! # What's NOT tracked here
//!
//! The state machine carries ledger lifecycle, branch commit heads,
//! and published index heads — but not default contexts, ledger
//! configuration, or graph-source records. The lookup methods report
//! those as absent (None / 0 / empty), which is what
//! [`LedgerState::load`] needs for a follower reload: it falls back
//! to genesis-snapshot replay from the content store using the
//! branch head walked from `commit_head_id`.
//!
//! [`LedgerState::load`]: fluree_db_ledger::LedgerState::load

use crate::raft::commit_worker::{QueueOutcomePublisher, QueuePoisonError};
use crate::raft::staged_receipt::{AppliedReceipt, StagedReceiptMap, StashGuard};
use crate::raft::state_machine::{
    Command as SmCommand, ConfigUpdate, DesyncReason, EntryPoisoning, FencedBranchRecord,
    IndexState, NameServiceState, NewIndexHead, NoOpCompletion, PoisonReason, RecordedTally,
    RefCas, RefKey, ResetHeadSnapshot, Response as SmResponse, StagedHead, StoredConfig,
    StoredStatus, VersionedJson,
};
use crate::raft::state_machine_adapter::SharedState;
use crate::raft::{ClusterNode, NodeId, TypeConfig};
use async_trait::async_trait;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::Router;
use fluree_db_core::ledger_id::{format_ledger_id, split_ledger_id, split_persisted_ledger_id};
use fluree_db_core::{ContentId, InstanceId, LedgerId};
use fluree_db_indexer::fence::{BuildTicket, FenceArbiter};
use fluree_db_nameservice::WriteBasis;
use fluree_db_nameservice::{
    AdminPublisher, BranchLifecycle, CasResult, CommitPublisher, ConfigCasResult, ConfigLookup,
    ConfigPublisher, ConfigValue, GraphSourceLookup, GraphSourcePublisher, GraphSourceRecord,
    GraphSourceType, IndexPublisher, LedgerHeads, NameServiceError, NameServiceLookup,
    NsLookupResult, NsRecord, NsRecordSnapshot, RefKind, RefLookup, RefPublisher, RefValue, Result,
    StatusCasResult, StatusLookup, StatusPublisher, StatusValue,
};
use fluree_db_nameservice::{
    BranchRecordStore, DroppedLedger, Fence, FenceOutcome, LedgerRegistry, NameBinding,
    RegistryCas, Versioned,
};
use openraft::error::{ClientWriteError, RaftError};
use openraft::Raft;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::sync::Arc;

/// `NameService` adapter over the replicated state machine — reads
/// the shared state directly, writes the index head through Raft.
///
/// Construct with the same [`SharedState`] handle the state-machine
/// adapter holds and the same `Arc<Raft<TypeConfig>>` the rest of
/// the integration uses; the type owns its references so it's safe
/// to clone freely.
pub struct RaftNameService {
    state: SharedState,
    raft: Arc<Raft<TypeConfig>>,
    /// When set, `publish_commit` peeks the staged receipt for the
    /// queue front and threads its tally into [`StagedHead::tally`]
    /// so the cached idempotency record carries the same tally a
    /// later retry would expect to see. Off → tally lands as `None`,
    /// which only affects metric reporting on idempotent retries.
    staged_receipts: Option<Arc<StagedReceiptMap>>,
    /// Pair set by [`Self::with_forwarding`] to make `publish_commit`
    /// role-aware: on a non-leader node it ferries the staged receipt
    /// to the current leader's `apply_staged_commit` endpoint
    /// instead of trying to propose locally (which would just return
    /// `ForwardToLeader`). When unset, `publish_commit` behaves as it
    /// did before distributed workers — assumes leader-only callers.
    forwarding: Option<ForwardingConfig>,
    /// What this node has installed of the erasure activations; its
    /// records report each branch at the generation installed here.
    /// Unset, they report the replicated generation.
    erasure: Option<Arc<crate::raft::erasure::ErasureNode>>,
    /// Set once this node checks its writes against collection intents.
    checks_writes: std::sync::atomic::AtomicBool,
    /// The engine that proves the steps this node's leader hands it.
    prover: std::sync::OnceLock<proving::Prover>,
    /// The arbiter a ticketed index publish is checked against while this
    /// member leads: see [`crate::raft::index_fence`].
    fence_arbiter: Option<Arc<FenceArbiter>>,
}

/// Per-node forwarding configuration for [`RaftNameService`]. Held as
/// a unit so callers can't partially configure (e.g. set `id` but
/// forget `http_client`) — all three are needed for any forwarding
/// to happen.
#[derive(Clone)]
struct ForwardingConfig {
    id: NodeId,
    http_client: reqwest::Client,
    /// Per-request timeout for the `apply_staged_commit` /
    /// `apply_queue_poison` POSTs. The shared `http_client` carries
    /// a `connect_timeout` for dead-peer detection but no request
    /// timeout — without an explicit cap here, a connected-but-
    /// stalled leader hangs the worker on `send().await`
    /// indefinitely instead of falling through to the outer
    /// backoff/retry path. Sourced from
    /// [`NetworkConfig::cross_node_propose_timeout`] at construction.
    request_timeout: std::time::Duration,
}

impl RaftNameService {
    pub fn new(state: SharedState, raft: Arc<Raft<TypeConfig>>) -> Self {
        Self {
            state,
            raft,
            staged_receipts: None,
            forwarding: None,
            erasure: None,
            checks_writes: std::sync::atomic::AtomicBool::new(false),
            prover: std::sync::OnceLock::new(),
            fence_arbiter: None,
        }
    }

    /// Check ticketed index publishes against `arbiter` while this member
    /// leads. The [`RaftIndexFence`](crate::raft::index_fence::RaftIndexFence)
    /// that issues the tickets holds the same arbiter.
    pub fn with_fence_arbiter(mut self, arbiter: Arc<FenceArbiter>) -> Self {
        self.fence_arbiter = Some(arbiter);
        self
    }

    /// This node checks its writes against collection intents from now:
    /// it answers [`COLLECT_READY_PATH`] so.
    pub fn checks_writes_from_now(&self) {
        self.checks_writes
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    pub(crate) fn checks_writes(&self) -> bool {
        self.checks_writes.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Report records at the erasure generation `node` has installed.
    pub fn with_erasure_node(mut self, node: Arc<crate::raft::erasure::ErasureNode>) -> Self {
        self.erasure = Some(node);
        self
    }

    /// Wait up to `timeout` until this node has installed every erasure
    /// activation it has applied that reaches `ledger_id`.
    pub async fn wait_erasures_installed(
        &self,
        ledger_id: &str,
        timeout: std::time::Duration,
    ) -> std::result::Result<(), String> {
        let Some(node) = self.erasure.as_ref().filter(|n| !n.installed_everything()) else {
            return Ok(());
        };
        let key = ref_key_of(ledger_id).map_err(|e| e.to_string())?;
        if node.wait_installed(&self.state, &key, timeout).await {
            Ok(())
        } else {
            Err(format!(
                "this node has not yet installed an erasure activated on {ledger_id}"
            ))
        }
    }

    /// Every activation numbered below this is installed on this node.
    fn installed_through(&self) -> u64 {
        self.erasure
            .as_ref()
            .map_or(u64::MAX, |node| node.installed_through())
    }

    /// Wire the [`StagedReceiptMap`] this nameservice peeks for
    /// per-queue tally values. Pair it with the same handle the
    /// [`Worker`](super::commit_worker::Worker) stashes into and the
    /// [`StateMachineAdapter`](super::state_machine_adapter::StateMachineAdapter)
    /// consumes from.
    pub fn with_staged_receipts(mut self, staged_receipts: Arc<StagedReceiptMap>) -> Self {
        self.staged_receipts = Some(staged_receipts);
        self
    }

    /// Enable cross-node `apply_staged_commit` / `apply_queue_poison`
    /// forwarding from follower nodes. With this set,
    /// [`Self::publish_commit_fenced`] and
    /// [`Self::poison_queue_entry`](QueuePoisonPublisher::poison_queue_entry)
    /// on a non-leader node POST to the current leader's matching
    /// endpoint instead of attempting a local propose; without it,
    /// the previous leader-only contract holds.
    ///
    /// `request_timeout` is the per-request cap on those POSTs —
    /// typically threaded through from
    /// [`NetworkConfig::cross_node_propose_timeout`](crate::raft::network::NetworkConfig::cross_node_propose_timeout).
    /// Takes a
    /// [`RaftHttpClient`](crate::raft::network::RaftHttpClient) rather
    /// than a bare `reqwest::Client`: these POSTs go to a
    /// membership-supplied URL, so the no-redirects guarantee is what
    /// keeps the SSRF check on that URL meaningful.
    pub fn with_forwarding(
        mut self,
        id: NodeId,
        http_client: crate::raft::network::RaftHttpClient,
        request_timeout: std::time::Duration,
    ) -> Self {
        self.forwarding = Some(ForwardingConfig {
            id,
            http_client: http_client.inner().clone(),
            request_timeout,
        });
        self
    }
}

impl fmt::Debug for RaftNameService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RaftNameService").finish()
    }
}

/// Build the state-machine command an `IndexPublisher::publish_index`
/// call translates into. Extracted so the construction is testable
/// without spinning up a Raft instance.
fn build_advance_index_command(
    ledger_id: &str,
    index_t: i64,
    index_id: &ContentId,
) -> std::result::Result<SmCommand, NameServiceError> {
    let args = build_index_head_args(ledger_id, index_t, index_id)?;
    Ok(SmCommand::AdvanceIndexHead(args))
}

/// Build the state-machine command an
/// `AdminPublisher::publish_index_allow_equal` call translates into.
fn build_rewrite_index_command(
    ledger_id: &str,
    index_t: i64,
    index_id: &ContentId,
) -> std::result::Result<SmCommand, NameServiceError> {
    let args = build_index_head_args(ledger_id, index_t, index_id)?;
    Ok(SmCommand::RewriteIndexHead(args))
}

fn build_index_head_args(
    ledger_id: &str,
    index_t: i64,
    index_id: &ContentId,
) -> std::result::Result<NewIndexHead, NameServiceError> {
    let (ledger_name, branch) = split_ledger_id(ledger_id)?;
    let applied_at_millis = crate::raft::current_millis();
    Ok(NewIndexHead {
        ledger_id: ledger_name,
        branch,
        new_index_head: index_id.clone(),
        t: index_t,
        applied_at_millis,
    })
}

/// Translate the apply outcome into the `IndexPublisher::publish_index`
/// result.
///
/// - [`SmResponse::IndexAdvanced`] / [`SmResponse::IndexStale`] →
///   `Ok(())`. Stale is the racing-indexer case: another publisher
///   landed at a `t` ≥ ours. The cluster's view of the latest index
///   is already at-least-as-fresh as the one we tried to publish.
/// - [`SmResponse::IndexAhead`] → `Err(Storage)`. The proposer's view
///   of `commit_t` was wrong (almost always: a leadership transition
///   where the new leader had reset to an older state). The caller's
///   indexer should re-stage against the current commit head.
/// - [`SmResponse::LedgerNotFound`] → `Err(not_found)`. Ledger gone
///   mid-build (drop / membership change).
/// - [`SmResponse::LedgerRetracted`] → `Err(Retracted)`. Branch
///   tombstoned mid-build; its refs are frozen, so the built index
///   has nowhere to land.
/// - Anything else → `Err(Storage)` "unexpected variant". None of the
///   other variants are reachable for this command; if one appears
///   it's a state-machine bug worth surfacing rather than swallowing.
fn map_advance_index_response(resp: SmResponse) -> Result<()> {
    match resp {
        SmResponse::IndexAdvanced { .. } => Ok(()),
        // Stale = concurrent indexer published a t >= ours. The
        // cluster's view of the latest index is already at-least-as
        // fresh; nothing to surface.
        SmResponse::IndexStale { .. } => Ok(()),
        SmResponse::IndexAhead {
            commit_t,
            proposed_t,
        } => Err(NameServiceError::storage(format!(
            "raft AdvanceIndexHead rejected: index_t={proposed_t} > commit_t={commit_t} \
             (proposer ran ahead of applied state; re-stage from current commit head)"
        ))),
        SmResponse::LedgerNotFound { ledger_id } => Err(NameServiceError::not_found(ledger_id)),
        SmResponse::LedgerRetracted { ledger_id } => Err(NameServiceError::Retracted(ledger_id)),
        other => Err(NameServiceError::storage(format!(
            "unexpected Response variant for AdvanceIndexHead: {other:?}"
        ))),
    }
}

/// Construct an [`NsRecord`] from the state machine's view of a
/// single branch. Returns `None` when no [`LedgerRecord`] exists for
/// `ledger_name` or the branch isn't registered on it.
///
/// Fields the state machine doesn't track
/// (`default_context`/`config_id`) fall back to their `NsRecord::new`
/// defaults — see the module docs for why that's enough for
/// follower reload.
fn record_from_state(
    state: &NameServiceState,
    ledger_name: &str,
    branch: &str,
    installed_through: u64,
) -> Option<NsRecord> {
    let ledger = state.ledgers.get(ledger_name)?;
    if !ledger.branches.iter().any(|b| b == branch) {
        return None;
    }
    let id = LedgerId::from_persisted_parts(ledger_name, branch)
        .inspect_err(|e| {
            tracing::warn!(
                ledger_name,
                branch,
                error = %e,
                "Skipping nameservice record whose id is invalid; rename or remove it"
            );
        })
        .ok()?;
    let mut record = NsRecord::new(id);
    record.config_version = Some(
        state
            .config
            .get(record.ledger_id.as_str())
            .map_or(0, |c| c.v),
    );
    let ref_key = RefKey::new(ledger_name, branch);
    if let Some(entry) = state.refs.get(&ref_key) {
        record.commit_head_id = Some(entry.head.clone());
        record.commit_t = entry.t;
        if let Some(index) = &entry.index {
            record.index_head_id = Some(index.head.clone());
            record.index_t = index.t;
        }
        record.source_branch = entry.source_branch.clone();
        record.branches = entry.branches;
    }
    // A reset to an unborn branch removes its ref, but not the revision of
    // the change it made.
    record.index_seq = state.index_seqs.get(&ref_key).copied().unwrap_or(0);
    record.retracted = state.retracted.contains(&ref_key);
    record.erasure_generation =
        crate::raft::state_machine::view_generation(state, &ref_key, installed_through);
    if let Some(f) = state.fences.get(&ref_key) {
        record.fence = Some(Fence::from_u64(f.fence));
        record.frozen = f.frozen;
        if !state.refs.contains_key(&ref_key) {
            record.source_branch = f.source_branch.clone();
            record.branches = f.children;
        }
    }
    Some(record)
}

/// A branch record as reads see it: see
/// [`fluree_db_nameservice::resolve_record`].
fn resolved_from_state(
    state: &NameServiceState,
    ledger_name: &str,
    branch: &str,
    installed_through: u64,
) -> Result<Option<NsRecord>> {
    let Some(record) = record_from_state(state, ledger_name, branch, installed_through) else {
        return Ok(None);
    };
    let binding: Option<NameBinding> = match state.bindings.get(ledger_name) {
        Some(entry) => versioned_from_json(entry)?.map(|v| v.value),
        None => None,
    };
    Ok(fluree_db_nameservice::resolve_record(
        binding.as_ref(),
        record,
    ))
}

/// `command` by a writer holding `fence`; see [`SmCommand::Fenced`].
/// Every write presents a fence: one presenting none is refused here,
/// before it is proposed. (The state machine still applies a bare command to
/// a branch that has no fence, as it did when entries from before fencing
/// were written, so the log replays as it applied.)
fn fenced_command(ledger_id: &str, command: SmCommand, fence: Option<Fence>) -> Result<SmCommand> {
    match fence {
        Some(fence) => Ok(SmCommand::Fenced {
            fence: fence.as_u64(),
            command: Box::new(command),
        }),
        None => Err(NameServiceError::fenced(ledger_id)),
    }
}

/// A refused fence as an error.
fn check_fence_response(response: &SmResponse, ledger_id: &str) -> Result<()> {
    match response {
        SmResponse::FenceMismatch | SmResponse::FenceMissing | SmResponse::FenceFrozen => {
            Err(NameServiceError::fenced(ledger_id))
        }
        _ => Ok(()),
    }
}

/// `command`, made from a view of `key` at erasure `generation`, and of
/// `source` if it was built from another branch's view too; see
/// [`SmCommand::AtGeneration`]. A view of `key` no erasure has reached
/// presents none, as every write did before erasure generations. A source
/// is always presented: the state machine checks only what is listed
/// besides the written branch.
fn at_generation(
    command: SmCommand,
    key: RefKey,
    generation: u64,
    source: Option<(RefKey, u64)>,
) -> SmCommand {
    let generations: Vec<_> = (generation > 0)
        .then_some((key, generation))
        .into_iter()
        .chain(source)
        .collect();
    if generations.is_empty() {
        return command;
    }
    SmCommand::AtGeneration {
        generations,
        command: Box::new(command),
    }
}

/// The source `basis` presents, keyed for the state machine.
fn basis_source(basis: &WriteBasis) -> Result<Option<(RefKey, u64)>> {
    basis
        .source
        .as_ref()
        .map(|(id, generation)| Ok((ref_key_of(id)?, *generation)))
        .transpose()
}

/// `command` presenting the collection intents its writer had loaded when
/// it began ([`SmCommand::Seen`]), once the cluster collects; before, a
/// member a release behind may not decode it. `None` for a write in no
/// scope once the cluster collects: nothing it stored was checked.
pub(crate) fn by_writer(
    collecting: bool,
    command: SmCommand,
    seen: Option<u64>,
) -> Option<SmCommand> {
    match (collecting, seen) {
        (false, _) => Some(command),
        (true, Some(seen)) => Some(SmCommand::Seen {
            seen,
            command: Box::new(command),
        }),
        (true, None) => None,
    }
}

/// Why a write in no scope is refused once the cluster collects.
fn unchecked(what: &str) -> NameServiceError {
    NameServiceError::ApplyRejected(format!(
        "{what} ran outside a write scope, so what it names was not checked against the \
         cluster's garbage collection"
    ))
}

/// [`at_generation`] for a write to `ledger_id` presenting `basis`.
fn at_basis(command: SmCommand, ledger_id: &str, basis: &WriteBasis) -> Result<SmCommand> {
    Ok(at_generation(
        command,
        ref_key_of(ledger_id)?,
        basis.erasure_generation,
        basis_source(basis)?,
    ))
}

/// Why a write the state machine refused for its erasure generation must
/// be made again from a fresh view, if it did.
fn erasure_refusal(response: &SmResponse) -> Option<String> {
    match response {
        SmResponse::ErasureGenerationMoved {
            ledger_id,
            current,
            presented,
        } => Some(format!(
            "{ledger_id} was written from a view at erasure generation {}; the branch is at \
             {current}",
            presented.unwrap_or(0)
        )),
        SmResponse::ErasureHeld {
            ledger_id,
            until_millis,
        } => Some(format!(
            "{ledger_id} is held for an erasure activation until {until_millis}"
        )),
        SmResponse::CollectionMoved {
            deleting: Some(deleting),
        } => Some(format!(
            "the write began before collection intent {deleting}, whose deletion has begun"
        )),
        SmResponse::CollectionMoved { deleting: None } => {
            Some("the write was built before the cluster began collecting".to_string())
        }
        _ => None,
    }
}

/// A write refused for its erasure generation as an error: the writer
/// loads the branch again and makes it again.
fn check_erasure_response(response: &SmResponse) -> Result<()> {
    match erasure_refusal(response) {
        Some(reason) => Err(NameServiceError::apply_lagged(reason)),
        None => Ok(()),
    }
}

/// The fence `key`'s branch carries and whether it is frozen, as
/// [`fluree_db_nameservice::check_write_fence`] takes it.
fn stored_fence(state: &NameServiceState, key: &RefKey) -> Option<(Option<Fence>, bool)> {
    match state.fences.get(key) {
        Some(f) => Some((Some(Fence::from_u64(f.fence)), f.frozen)),
        None => {
            record_from_state(state, &key.ledger_name, &key.branch, u64::MAX).map(|_| (None, false))
        }
    }
}

/// Where `key`'s artifacts live: under its ledger's binding root. A key no
/// binding lists is a ledger from before bindings that the new leader has
/// not bound yet; its data is under its name, the root the migration binds
/// it to.
pub(crate) fn storage_namespace_in(
    state: &NameServiceState,
    key: &RefKey,
) -> Result<fluree_db_core::StorageNamespace> {
    let root = match state.bindings.get(&key.ledger_name) {
        Some(entry) => versioned_from_json::<NameBinding>(entry)?.map(|v| v.value.root),
        None => None,
    };
    Ok(match root {
        Some(root) => root.namespace(&key.branch),
        None => fluree_db_core::StorageNamespace::legacy(&key.id()?),
    })
}

#[async_trait]
impl NameServiceLookup for RaftNameService {
    async fn lookup(&self, ledger_id: &str) -> Result<Option<NsRecord>> {
        let (name, branch) = split_ledger_id(ledger_id)?;
        let state = self.state.read().await;
        resolved_from_state(&state, &name, &branch, self.installed_through())
    }

    /// One lock, two field reads. Mirrors `get_ref`: retracted branches are
    /// tombstoned here (`None`) even though `lookup` still returns them.
    async fn heads(&self, ledger_id: &str) -> Result<Option<LedgerHeads>> {
        let (name, branch) = split_ledger_id(ledger_id)?;
        let state = self.state.read().await;
        if !state.ledgers.contains_key(&name) {
            return Ok(None);
        }
        let ref_key = RefKey::new(&name, &branch);
        if state.retracted.contains(&ref_key) {
            return Ok(None);
        }
        let entry = state.refs.get(&ref_key);
        let index = entry.and_then(|e| e.index.as_ref());
        Ok(Some(LedgerHeads {
            commit: RefValue {
                id: entry.map(|e| e.head.clone()),
                t: entry.map(|e| e.t).unwrap_or(0),
            },
            index: RefValue {
                id: index.map(|i| i.head.clone()),
                t: index.map(|i| i.t).unwrap_or(0),
            },
        }))
    }

    async fn all_records(&self) -> Result<Vec<NsRecord>> {
        let state = self.state.read().await;
        let mut records = Vec::new();
        for (ledger_name, ledger) in &state.ledgers {
            for branch in &ledger.branches {
                if let Some(record) =
                    resolved_from_state(&state, ledger_name, branch, self.installed_through())?
                {
                    records.push(record);
                }
            }
        }
        Ok(records)
    }
}

#[async_trait]
impl IndexPublisher for RaftNameService {
    async fn publish_index_fenced(
        &self,
        ledger_id: &str,
        basis: WriteBasis,
        index_t: i64,
        index_id: &ContentId,
    ) -> Result<()> {
        self.publish_index_head(IndexHeadPublish::new(
            ledger_id, &basis, index_t, index_id, false, None,
        ))
        .await
    }
}

#[async_trait]
impl AdminPublisher for RaftNameService {
    async fn publish_index_allow_equal_fenced(
        &self,
        ledger_id: &str,
        basis: WriteBasis,
        index_t: i64,
        index_id: &ContentId,
    ) -> Result<()> {
        self.publish_index_head(IndexHeadPublish::new(
            ledger_id, &basis, index_t, index_id, true, None,
        ))
        .await
    }

    async fn clear_frozen_index(&self, ledger_id: &str) -> Result<bool> {
        let cmd = SmCommand::ClearFrozenIndex {
            key: ref_key_of(ledger_id)?,
        };
        match self.submit_lifecycle(cmd).await? {
            SmResponse::FrozenIndexCleared { cleared } => Ok(cleared),
            other => Err(NameServiceError::storage(format!(
                "unexpected Response variant for ClearFrozenIndex: {other:?}"
            ))),
        }
    }
}

impl RaftNameService {
    /// Publish an index this member built. A member that does not lead
    /// sends it to the leader's [`APPLY_INDEX_HEAD_PATH`], as a commit
    /// worker sends its staged commit, so each branch's owner can index
    /// it. A leader that steps down between the check and the propose
    /// hands it on the same way.
    async fn publish_index_head(&self, args: IndexHeadPublish) -> Result<()> {
        self.index_head_publish_outcome(args)
            .await
            .and_then(index_head_outcome)
    }

    /// [`Self::publish_index_head`], answering with the leader's outcome
    /// itself; `Err` when no leader could be asked.
    pub(crate) async fn index_head_publish_outcome(
        &self,
        args: IndexHeadPublish,
    ) -> Result<std::result::Result<(), ApplyIndexHeadError>> {
        if let Some(forwarding) = &self.forwarding {
            if !self.is_local_leader(forwarding.id).await {
                return self.publish_index_head_via_leader(&args, forwarding).await;
            }
        }
        match self.apply_index_head(args.clone()).await {
            Err(ApplyIndexHeadError::NotLeader { .. }) if self.forwarding.is_some() => {
                let forwarding = self.forwarding.as_ref().expect("checked by the guard");
                self.publish_index_head_via_leader(&args, forwarding).await
            }
            outcome => Ok(outcome),
        }
    }

    /// Handle the cross-node index-head RPC on the leader, or a publish
    /// this member makes while it leads: propose `AdvanceIndexHead`, or
    /// `RewriteIndexHead` for an admin rebuild.
    pub async fn apply_index_head(
        &self,
        args: IndexHeadPublish,
    ) -> std::result::Result<(), ApplyIndexHeadError> {
        let basis = args.basis();
        let IndexHeadPublish {
            ledger_id,
            index_t,
            index_id,
            rewrite,
            ticket,
            ..
        } = args;
        // A ticketed build publishes only if no window opened on its ledger
        // since the ticket, and windows wait for it until it has applied.
        let _admitted = match ticket {
            Some(ticket) => Some(self.admit_ticketed_publish(&ledger_id, ticket)?),
            None => None,
        };
        let cmd = if rewrite {
            build_rewrite_index_command(&ledger_id, index_t, &index_id)
        } else {
            build_advance_index_command(&ledger_id, index_t, &index_id)
        }
        .map_err(|e| ApplyIndexHeadError::Rejected(e.to_string()))?;
        // Presented as the member that built it loaded the branch: its
        // fence, and its view's erasure generation.
        let cmd = fenced_command(&ledger_id, cmd, basis.fence)
            .map_err(|_| ApplyIndexHeadError::WriteFenced(ledger_id.clone()))?;
        let cmd = at_basis(cmd, &ledger_id, &basis)
            .map_err(|e| ApplyIndexHeadError::Rejected(e.to_string()))?;
        let resp = self
            .raft
            .client_write(cmd)
            .await
            .map_err(map_propose_error::<ApplyIndexHeadError>)?;
        if check_fence_response(&resp.data, &ledger_id).is_err() {
            return Err(ApplyIndexHeadError::WriteFenced(ledger_id));
        }
        if let Some(reason) = erasure_refusal(&resp.data) {
            return Err(ApplyIndexHeadError::Lagged(reason));
        }
        map_advance_index_response(resp.data).map_err(|e| match e {
            NameServiceError::NotFound(id) => ApplyIndexHeadError::LedgerNotFound(id),
            NameServiceError::Retracted(id) => ApplyIndexHeadError::LedgerRetracted(id),
            other => ApplyIndexHeadError::Rejected(other.to_string()),
        })
    }

    fn admit_ticketed_publish(
        &self,
        ledger_id: &str,
        ticket: BuildTicket,
    ) -> std::result::Result<fluree_db_indexer::fence::PublishGuard<'_>, ApplyIndexHeadError> {
        let arbiter = self.fence_arbiter.as_ref().ok_or_else(|| {
            ApplyIndexHeadError::Fenced("this member arbitrates no index fence".to_string())
        })?;
        let metrics = self.raft.metrics().borrow().clone();
        let leads = self
            .forwarding
            .as_ref()
            .is_none_or(|f| metrics.current_leader == Some(f.id));
        if !leads {
            return Err(ApplyIndexHeadError::NotLeader {
                leader: metrics.current_leader,
            });
        }
        let ledger_name = split_ledger_id(ledger_id)
            .map(|(name, _)| name)
            .map_err(|e| ApplyIndexHeadError::Rejected(e.to_string()))?;
        arbiter
            .begin_publish(metrics.current_term, &ledger_name, ticket)
            .map_err(ApplyIndexHeadError::Fenced)
    }

    async fn publish_index_head_via_leader(
        &self,
        args: &IndexHeadPublish,
        forwarding: &ForwardingConfig,
    ) -> Result<std::result::Result<(), ApplyIndexHeadError>> {
        let leader_url = self.lookup_leader_raft_url().await.ok_or_else(|| {
            NameServiceError::propose_unresolved(
                "no leader is known to publish the index through; retry once one is elected"
                    .to_string(),
            )
        })?;
        let target = format!(
            "{}{}",
            leader_url.trim_end_matches('/'),
            APPLY_INDEX_HEAD_PATH
        );
        let body = postcard::to_allocvec(args)
            .map_err(|e| NameServiceError::storage(format!("encode IndexHeadPublish: {e}")))?;
        // A request that reached the leader may have proposed the head
        // before its answer was lost.
        let resp = forwarding
            .http_client
            .post(&target)
            .header(reqwest::header::CONTENT_TYPE, POSTCARD_MIME)
            .body(body)
            .timeout(forwarding.request_timeout)
            .send()
            .await
            .map_err(|e| {
                NameServiceError::propose_unresolved(format!(
                    "{APPLY_INDEX_HEAD_PATH} on the leader: {e}"
                ))
            })?;
        let status = resp.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Err(NameServiceError::storage(format!(
                "the leader runs a release without {APPLY_INDEX_HEAD_PATH}, so only its own \
                 indexer publishes indexes until it is upgraded"
            )));
        }
        if !status.is_success() {
            return Err(NameServiceError::storage(format!(
                "{APPLY_INDEX_HEAD_PATH} on the leader returned HTTP {status}"
            )));
        }
        let bytes = resp.bytes().await.map_err(|e| {
            NameServiceError::propose_unresolved(format!(
                "{APPLY_INDEX_HEAD_PATH} response body: {e}"
            ))
        })?;
        postcard::from_bytes(&bytes).map_err(|e| {
            NameServiceError::storage(format!("decode {APPLY_INDEX_HEAD_PATH} response: {e}"))
        })
    }
}

/// The trait-surface result of an index-head propose, wherever it ran.
pub(crate) fn index_head_outcome(
    outcome: std::result::Result<(), ApplyIndexHeadError>,
) -> Result<()> {
    match outcome {
        Ok(()) => Ok(()),
        Err(ApplyIndexHeadError::LedgerNotFound(id)) => Err(NameServiceError::not_found(id)),
        Err(ApplyIndexHeadError::LedgerRetracted(id)) => Err(NameServiceError::Retracted(id)),
        Err(ApplyIndexHeadError::Rejected(msg) | ApplyIndexHeadError::Fenced(msg)) => {
            Err(NameServiceError::storage(msg))
        }
        Err(ApplyIndexHeadError::WriteFenced(id)) => Err(NameServiceError::fenced(id)),
        Err(ApplyIndexHeadError::Lagged(reason)) => Err(NameServiceError::apply_lagged(reason)),
        // Not-leader at submission and step-down mid-propose arrive as
        // the same error, and a fatal can strike after the entry was
        // appended: the head may still land.
        Err(e @ (ApplyIndexHeadError::NotLeader { .. } | ApplyIndexHeadError::RaftPropose(_))) => {
            Err(NameServiceError::propose_unresolved(format!(
                "index head publish unresolved: {e}"
            )))
        }
    }
}

/// Path under [`apply_index_head_router`]'s root for the cross-node
/// index-head RPC: a member that does not lead publishes the indexes it
/// builds here.
pub const APPLY_INDEX_HEAD_PATH: &str = "/apply_index_head";

/// Body cap for [`APPLY_INDEX_HEAD_PATH`]: a ledger id, a content id, a
/// `t` and a flag.
const APPLY_INDEX_HEAD_MAX_BODY_BYTES: usize = 64 * 1024;

/// An index a member built, for the leader to publish.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexHeadPublish {
    /// `name:branch`.
    pub ledger_id: String,
    pub index_t: i64,
    pub index_id: ContentId,
    /// An admin rebuild (`RewriteIndexHead`), which may publish the
    /// current index's `t` again, rather than an advance.
    pub rewrite: bool,
    /// The build's index fence ticket: see [`crate::raft::index_fence`].
    pub ticket: Option<BuildTicket>,
    /// The [`WriteBasis`] the member presents: the branch's fence, its
    /// view's erasure generation, and a source branch's, as it loaded them.
    pub fence: Option<u64>,
    pub erasure_generation: u64,
    pub source: Option<(String, u64)>,
}

impl IndexHeadPublish {
    pub fn new(
        ledger_id: &str,
        basis: &WriteBasis,
        index_t: i64,
        index_id: &ContentId,
        rewrite: bool,
        ticket: Option<BuildTicket>,
    ) -> Self {
        Self {
            ledger_id: ledger_id.to_string(),
            index_t,
            index_id: index_id.clone(),
            rewrite,
            ticket,
            fence: basis.fence.map(Fence::as_u64),
            erasure_generation: basis.erasure_generation,
            source: basis.source.clone(),
        }
    }

    /// The basis this publish presents.
    pub fn basis(&self) -> WriteBasis {
        WriteBasis {
            fence: self.fence.map(Fence::from_u64),
            erasure_generation: self.erasure_generation,
            source: self.source.clone(),
        }
    }
}

/// How the leader answered an [`IndexHeadPublish`]. Sent over the wire.
#[derive(Clone, Debug, Serialize, Deserialize, thiserror::Error)]
pub enum ApplyIndexHeadError {
    #[error("not the leader; current leader: {leader:?}")]
    NotLeader { leader: Option<NodeId> },
    #[error("raft propose failed: {0}")]
    RaftPropose(String),
    #[error("ledger not found: {0}")]
    LedgerNotFound(String),
    #[error("ledger retracted: {0}")]
    LedgerRetracted(String),
    /// The state machine refused the head, e.g. one past the commit head.
    #[error("{0}")]
    Rejected(String),
    /// The index fence refused a ticketed build: a window opened on its
    /// ledger since the build began.
    #[error("index publish refused: {0}")]
    Fenced(String),
    /// The branch's fence refused the write: the branch was dropped or
    /// restored since the member loaded it.
    #[error("write fenced on {0}")]
    WriteFenced(String),
    /// Refused for the erasure generation it was built at; the member
    /// loads the branch again.
    #[error("{0}")]
    Lagged(String),
}

impl FromRaftWriteError for ApplyIndexHeadError {
    fn not_leader(leader: Option<NodeId>) -> Self {
        Self::NotLeader { leader }
    }
    fn raft_propose(msg: String) -> Self {
        Self::RaftPropose(msg)
    }
}

/// Axum router exposing the cross-node index-head RPC under
/// [`APPLY_INDEX_HEAD_PATH`], mounted beside `apply_staged_commit` with
/// the same intra-cluster trust posture and no auth layer.
pub fn apply_index_head_router(ns: Arc<RaftNameService>) -> Router {
    Router::new()
        .route(
            APPLY_INDEX_HEAD_PATH,
            post(handle_apply_index_head)
                .layer(DefaultBodyLimit::max(APPLY_INDEX_HEAD_MAX_BODY_BYTES)),
        )
        .with_state(ns)
}

/// HTTP handler for [`APPLY_INDEX_HEAD_PATH`]: decodes a postcard
/// [`IndexHeadPublish`] and answers a postcard
/// `Result<(), ApplyIndexHeadError>` with HTTP 200. HTTP statuses are
/// reserved for transport failures.
async fn handle_apply_index_head(
    State(ns): State<Arc<RaftNameService>>,
    body: axum::body::Bytes,
) -> Response {
    let args: IndexHeadPublish = match postcard::from_bytes(&body) {
        Ok(args) => args,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                format!("postcard decode error on IndexHeadPublish: {e}"),
            )
                .into_response();
        }
    };
    let outcome = ns.apply_index_head(args).await;
    match postcard::to_allocvec(&outcome) {
        Ok(bytes) => (
            StatusCode::OK,
            [(reqwest::header::CONTENT_TYPE, POSTCARD_MIME)],
            bytes,
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("postcard encode error on {APPLY_INDEX_HEAD_PATH} response: {e}"),
        )
            .into_response(),
    }
}

/// Peek the queue_id at the front of `ref_key`'s queue; surface an
/// empty queue as a `publish_commit` error so callers stash-cleanup.
fn peek_queue_front_id(
    state: &NameServiceState,
    ref_key: &RefKey,
) -> std::result::Result<u64, NameServiceError> {
    state
        .queues
        .get(ref_key)
        .and_then(|q| q.front())
        .map(|entry| entry.queue_id)
        .ok_or_else(|| {
            NameServiceError::storage(format!(
                "publish_commit on {}: per-branch queue is empty — \
                 nothing staged for this branch",
                ref_key.ledger_id()
            ))
        })
}

/// Build the state-machine command a [`CommitPublisher::publish_commit_fenced`]
/// call translates into.
///
/// The `queue_id` is recovered from the worker's stash entry for the
/// branch — the worker's `StashGuard` keys by the entry's `queue_id`
/// it just staged, so reading it back from the stash returns the
/// exact value the caller is publishing for. The peek-the-queue-front
/// fallback runs only when the stash is unavailable (no stash
/// configured, or drained by an admin clear between stash and
/// publish); the state machine still validates queue_id matches the
/// actual front and returns [`SmResponse::QueueDesync`] if it
/// doesn't.
fn build_apply_head_command(
    state: &NameServiceState,
    ledger_id: &str,
    commit_t: i64,
    commit_id: &ContentId,
    staged_receipts: Option<&StagedReceiptMap>,
) -> std::result::Result<SmCommand, NameServiceError> {
    let (ledger_name, branch) = split_ledger_id(ledger_id)?;
    let ref_key = RefKey::new(&ledger_name, &branch);
    let queue_id = match staged_receipts.and_then(|s| s.peek_queue_id_for(&ref_key)) {
        Some(qid) => qid,
        None => peek_queue_front_id(state, &ref_key)?,
    };
    let applied_at_millis = crate::raft::current_millis();
    let metadata = staged_receipts.and_then(|s| s.peek_transact_metadata(queue_id));
    let tally = metadata
        .as_ref()
        .and_then(|m| m.tally.as_ref())
        .map(RecordedTally::from);
    let flake_count = metadata.map(|m| m.flake_count as u64).unwrap_or(0);
    Ok(SmCommand::ApplyHead(StagedHead {
        ledger_id: ledger_name,
        branch,
        queue_id,
        commit_id: commit_id.clone(),
        commit_t,
        applied_at_millis,
        tally,
        flake_count,
    }))
}

/// The tally a transact receipt carries, as the state machine records it.
fn transact_tally(receipt: &AppliedReceipt) -> Option<RecordedTally> {
    match receipt {
        AppliedReceipt::Transact(t) => t.tally.as_ref().map(RecordedTally::from),
        _ => None,
    }
}

fn no_op_command(ref_key: &RefKey, queue_id: u64, tally: Option<RecordedTally>) -> SmCommand {
    SmCommand::CompleteNoOp(NoOpCompletion {
        ledger_id: ref_key.ledger_name.clone(),
        branch: ref_key.branch.clone(),
        queue_id,
        applied_at_millis: crate::raft::current_millis(),
        tally,
    })
}

/// A head-moving propose that did not return an apply outcome. Each case
/// leaves the outcome unresolved except a membership error, which a
/// propose of this kind never causes.
fn head_propose_failure(
    err: RaftError<NodeId, ClientWriteError<NodeId, ClusterNode>>,
    command: &str,
) -> NameServiceError {
    match err {
        // Stepped-down leader: the new leader's worker will observe the
        // same queue entry and re-stage. This must stay an error (unlike
        // `publish_index`) so the caller's stash cleanup runs. Returning
        // Ok would tell the worker the head landed and leave the staged
        // receipt in place to later override the receipt the new leader
        // commits. If leadership was lost after the entry was accepted,
        // it can still commit under the new leader, so the outcome is
        // unresolved rather than failed.
        RaftError::APIError(ClientWriteError::ForwardToLeader(_)) => {
            NameServiceError::propose_unresolved(format!(
                "{command} forwarded to leader (stepped down between stage and propose); \
                 caller should drop the stash and let the new leader's worker re-stage"
            ))
        }
        RaftError::APIError(ClientWriteError::ChangeMembershipError(e)) => {
            NameServiceError::storage(format!(
                "unexpected ChangeMembershipError on {command}: {e}"
            ))
        }
        // A fatal raft error can strike after the entry was appended; it
        // may still replicate and commit.
        RaftError::Fatal(f) => {
            NameServiceError::propose_unresolved(format!("raft fatal during {command}: {f}"))
        }
    }
}

/// Translate the apply outcome into the `CommitPublisher::publish_commit`
/// result.
///
/// - [`SmResponse::HeadApplied`] → `Ok(())`.
/// - [`SmResponse::QueueDesync`] with a `HeadNotMonotonic` reason →
///   `Err(ApplyLagged)`. The state machine left the entry at the
///   queue front expecting a retry: the worker staged on a local
///   view lagging the replicated head, so it refreshes and
///   re-stages the same entry rather than dropping it.
/// - [`SmResponse::QueueDesync`] with any other reason →
///   `Err(ApplyStale)` with the reason inlined. Common causes are
///   admin preemption (`QueueCleared`), former-leader straggler
///   proposals (`WrongFront`), or a state-machine invariant break.
///   The worker maps `ApplyStale` to `WorkerError::Stale` and drops
///   its local install — same recovery shape as the
///   follower-forward path, so the leader-owned worker doesn't
///   loop on a condition that can't recover by retrying the same
///   propose.
/// - [`SmResponse::LedgerNotFound`] → `Err(not_found)`.
/// - [`SmResponse::LedgerRetracted`] → `Err(Retracted)`. Terminal —
///   the branch was administratively retracted and any in-flight
///   staged commit no longer applies; the worker drops the install
///   and moves on (the retract command already drained the queue,
///   so there's nothing to poison).
/// - Anything else → `Err(Storage)`. None of the other variants are
///   reachable for an ApplyHead command; if one appears it's a
///   state-machine bug worth surfacing rather than swallowing.
fn map_apply_head_response(resp: SmResponse) -> Result<()> {
    match resp {
        SmResponse::HeadApplied { .. } => Ok(()),
        SmResponse::QueueDesync {
            ledger_id,
            requested_queue_id,
            reason: reason @ DesyncReason::HeadNotMonotonic { .. },
        } => Err(NameServiceError::apply_lagged(format!(
            "raft ApplyHead on {ledger_id} (queue_id={requested_queue_id}): {}",
            describe_desync_reason(&reason)
        ))),
        SmResponse::QueueDesync {
            ledger_id,
            requested_queue_id,
            reason,
        } => Err(NameServiceError::apply_stale(format!(
            "raft ApplyHead desynced on {ledger_id} (queue_id={requested_queue_id}): \
             {}",
            describe_desync_reason(&reason)
        ))),
        SmResponse::LedgerNotFound { ledger_id } => Err(NameServiceError::not_found(ledger_id)),
        SmResponse::LedgerRetracted { ledger_id } => Err(NameServiceError::Retracted(ledger_id)),
        other => Err(NameServiceError::storage(format!(
            "unexpected Response variant for ApplyHead: {other:?}"
        ))),
    }
}

fn describe_desync_reason(reason: &DesyncReason) -> String {
    match reason {
        DesyncReason::WrongFront { actual_queue_id } => {
            format!("queue front is now {actual_queue_id}")
        }
        DesyncReason::QueueCleared { reason } => {
            format!("queue cleared by admin command ({reason:?})")
        }
        DesyncReason::HeadNotMonotonic {
            current_t,
            proposed_t,
        } => format!(
            "proposed commit_t {proposed_t} would not advance current head (t={current_t}); \
             local Fluree handle is behind the replicated head"
        ),
        DesyncReason::InvariantViolated { description } => {
            format!("state-machine invariant violated: {description}")
        }
    }
}

// ===========================================================================
// Cross-node ApplyHead: types + handler method
// ===========================================================================

/// RPC payload a follower's worker sends to the current leader after
/// it finishes staging a queue entry. The leader stashes the typed
/// receipt and proposes [`Command::ApplyHead`] on the follower's
/// behalf; the apply resolves the parked waiter on the leader with
/// the ferried receipt instead of falling back to
/// [`AppliedReceipt::Minimal`].
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StagedCommit {
    /// Branch identity that owns the staged entry.
    pub ref_key: RefKey,
    /// Queue ID of the entry the follower staged. The state machine
    /// re-validates that this matches the queue front at apply time;
    /// a mismatch is reported back as [`ApplyStagedCommitResponse::Stale`].
    pub queue_id: u64,
    /// Content id of the commit blob the follower wrote to CAS.
    pub commit_id: ContentId,
    /// Logical time of the staged commit.
    pub commit_t: i64,
    /// Typed staging receipt to stash on the leader so the waiter
    /// resolves with full per-op detail.
    pub receipt: AppliedReceipt,
    /// Erasure generation of the view the commit was staged on.
    pub erasure_generation: u64,
    /// The other branch the commit was built from, and the erasure
    /// generation of its view; see [`WriteBasis::source`].
    pub erasure_source: Option<(RefKey, u64)>,
    /// The collection intents the staging writer had loaded when it began;
    /// see [`SmCommand::Seen`]. `None` outside a write scope.
    pub seen: Option<u64>,
}

mod activation;
mod collection;
mod proving;
pub mod read_index;
mod wire;

/// Outcome of a cross-node ApplyHead proposal.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum ApplyStagedCommitResponse {
    /// The head was applied at `commit_t`. The follower's worker can
    /// retire the queue entry locally.
    Applied { commit_t: i64 },
    /// The queue front no longer matches the proposed `queue_id`.
    /// Typically a racing worker already advanced past this entry;
    /// the caller should drop its local stash and re-poll its queue.
    Stale {
        /// Queue ID currently at the front, if any. `None` means the
        /// queue is empty (likely admin-cleared between stage and propose).
        current_front_queue_id: Option<u64>,
    },
    /// The entry is still at the queue front, but the staged
    /// `commit_t` doesn't advance the replicated head — the caller
    /// staged against a local view lagging the replicated state
    /// (`DesyncReason::HeadNotMonotonic`). The state machine left
    /// the entry in place; the caller should refresh its local view
    /// and re-stage the same entry.
    ///
    /// Appended after `Stale` so postcard's positional variant
    /// indices keep old-follower decoding of the earlier variants
    /// intact during a rolling upgrade; an old follower receiving
    /// this variant fails decode and falls back to its
    /// backoff-and-retry transport-error path.
    Lagged {
        /// `t` of the replicated head the propose failed to advance.
        current_t: i64,
        /// `t` the staged commit carried.
        proposed_t: i64,
    },
    /// The entry is still at the queue front, but the commit was staged
    /// on a view an erasure activation has since replaced, or the
    /// branch is held while one is prepared. The caller loads the
    /// branch again and re-stages. Appended, as `Lagged` was.
    ErasureMoved { reason: String },
}

/// Errors returned by [`RaftNameService::apply_staged_commit`]. Sent
/// to the follower over the wire — kept `Serialize`/`Deserialize` so
/// the HTTP transport carries structured failures, not just opaque
/// status codes.
#[derive(Clone, Debug, Serialize, Deserialize, thiserror::Error)]
pub enum ApplyStagedCommitError {
    /// The replicated state has no `LedgerRecord` for the named
    /// ledger — possibly purged between the follower's stage and
    /// this propose attempt.
    #[error("ledger {0} not found")]
    LedgerNotFound(String),
    /// The branch has been administratively retracted. The queue
    /// was drained at retract time, so any in-flight staged commit
    /// no longer applies. Terminal — distinguished from
    /// [`Self::InvariantViolated`] so callers can drop the staged
    /// install rather than misclassify a benign operator action as
    /// a state-machine invariant break.
    #[error("ledger {0} has been retracted")]
    LedgerRetracted(String),
    /// The receiving node isn't the current leader. The caller
    /// should look up the new leader (if known) and retry.
    #[error("not the leader; current leader: {leader:?}")]
    NotLeader { leader: Option<NodeId> },
    /// Raft `client_write` reported a non-forwardable failure
    /// (membership change error, fatal storage error). The message
    /// is the underlying error's `Display`.
    #[error("raft propose failed: {0}")]
    RaftPropose(String),
    /// The state machine returned a [`SmResponse`] variant that's
    /// not reachable for an `ApplyHead` command — points to a
    /// state-machine bug, not a caller mistake.
    #[error("state machine invariant violated: {0}")]
    InvariantViolated(String),
    /// A receipt is already stashed under this `queue_id` on the
    /// leader — typically a second follower racing the first under
    /// an ownership flap. The in-flight ferry usually decides the
    /// entry, but its handler can also be dropped between stash and
    /// propose (TCP reset — the stash guard cleans up and no
    /// propose happens), so the caller must retry rather than treat
    /// the entry as decided: if the first ferry landed, the retry
    /// resolves as a queue-front race and advances.
    #[error("a receipt is already stashed for queue_id {queue_id}")]
    AlreadyStashed { queue_id: u64 },
}

/// RPC payload a follower's worker sends to the current leader when
/// it wants to poison a queue entry it can't successfully stage.
/// The leader proposes [`Command::PoisonQueueEntry`] on the
/// follower's behalf.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QueuePoison {
    pub ref_key: RefKey,
    pub queue_id: u64,
    pub reason: PoisonReason,
}

/// RPC payload a follower's worker sends to the current leader to complete
/// an entry that changed nothing on a branch with no head. The leader
/// stashes the receipt and proposes [`SmCommand::CompleteNoOp`] on the
/// follower's behalf.
///
/// It has a route of its own rather than riding [`StagedCommit`]: a leader
/// from before the command proposes an `ApplyHead` for any staged commit,
/// which would give the branch a head, while a route it does not have
/// answers 404 and the worker retries until the leader is upgraded.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QueueNoOp {
    pub ref_key: RefKey,
    pub queue_id: u64,
    pub receipt: AppliedReceipt,
}

/// Errors returned by [`RaftNameService::apply_queue_poison`]. Sent
/// to the follower over the wire — kept `Serialize`/`Deserialize` so
/// the HTTP transport carries structured failures, not just opaque
/// status codes.
#[derive(Clone, Debug, Serialize, Deserialize, thiserror::Error)]
pub enum ApplyQueuePoisonError {
    /// The receiving node isn't the current leader. The caller
    /// should look up the new leader (if known) and retry.
    #[error("not the leader; current leader: {leader:?}")]
    NotLeader { leader: Option<NodeId> },
    /// Raft `client_write` reported a non-forwardable failure
    /// (membership change error, fatal storage error). The message
    /// is the underlying error's `Display`.
    #[error("raft propose failed: {0}")]
    RaftPropose(String),
}

impl RaftNameService {
    /// Handle the cross-node ApplyHead RPC: stash the ferried
    /// receipt, propose `Command::ApplyHead`, return the outcome.
    /// Called by the HTTP handler on the leader after a follower's
    /// worker forwards its staged work.
    ///
    /// Receipt-stash lifecycle uses a [`StashGuard`] over the
    /// `client_write` await so every exit path — including the
    /// handler future being dropped between stash and propose
    /// (axum task abort on shutdown, hyper TCP RST) — runs `Drop`
    /// and removes the receipt. The adapter `take`s on the Applied
    /// path; the guard's `Drop` is a no-op `take` in that case.
    ///
    /// [`StashGuard::try_stash`] rejects a duplicate ferry for the
    /// same `queue_id` (a second follower racing under an
    /// ownership flap) rather than silently overwriting the first
    /// ferry's receipt and resolving the waiter against the wrong
    /// stash payload.
    pub async fn apply_staged_commit(
        &self,
        args: StagedCommit,
    ) -> std::result::Result<ApplyStagedCommitResponse, ApplyStagedCommitError> {
        let StagedCommit {
            ref_key,
            queue_id,
            commit_id,
            commit_t,
            receipt,
            erasure_generation,
            erasure_source,
            seen,
        } = args;

        let tally = transact_tally(&receipt);
        let flake_count = match &receipt {
            AppliedReceipt::Transact(t) => t.flake_count as u64,
            _ => 0,
        };
        let cmd = at_generation(
            SmCommand::ApplyHead(StagedHead {
                ledger_id: ref_key.ledger_name.clone(),
                branch: ref_key.branch.clone(),
                queue_id,
                commit_id: commit_id.clone(),
                commit_t,
                applied_at_millis: crate::raft::current_millis(),
                tally,
                flake_count,
            }),
            ref_key.clone(),
            erasure_generation,
            erasure_source,
        );
        // A follower whose worker checked nothing presents no intent.
        let collecting = self.state.read().await.collect.enabled;
        let cmd = by_writer(collecting, cmd, seen.or(Some(0))).expect("presents a fence");

        let _guard = match self.staged_receipts.as_ref() {
            Some(stash) => match StashGuard::try_stash(stash, queue_id, ref_key.clone(), receipt) {
                Some(g) => Some(g),
                None => return Err(ApplyStagedCommitError::AlreadyStashed { queue_id }),
            },
            None => None,
        };

        let resp = self
            .raft
            .client_write(cmd)
            .await
            .map_err(map_propose_error)?;
        self.queue_write_outcome(&ref_key, resp.data, "ApplyHead")
            .await
    }

    /// Handle the cross-node no-op completion RPC: stash the ferried
    /// receipt and propose [`SmCommand::CompleteNoOp`], as
    /// [`Self::apply_staged_commit`] does for a staged commit.
    pub async fn apply_queue_no_op(
        &self,
        args: QueueNoOp,
    ) -> std::result::Result<ApplyStagedCommitResponse, ApplyStagedCommitError> {
        let QueueNoOp {
            ref_key,
            queue_id,
            receipt,
        } = args;
        let cmd = no_op_command(&ref_key, queue_id, transact_tally(&receipt));
        let _guard = match self.staged_receipts.as_ref() {
            Some(stash) => match StashGuard::try_stash(stash, queue_id, ref_key.clone(), receipt) {
                Some(g) => Some(g),
                None => return Err(ApplyStagedCommitError::AlreadyStashed { queue_id }),
            },
            None => None,
        };
        let resp = self
            .raft
            .client_write(cmd)
            .await
            .map_err(map_propose_error)?;
        self.queue_write_outcome(&ref_key, resp.data, "CompleteNoOp")
            .await
    }

    /// The outcome of a queue-front write a follower ferried, for the
    /// follower to act on.
    async fn queue_write_outcome(
        &self,
        ref_key: &RefKey,
        response: SmResponse,
        command: &str,
    ) -> std::result::Result<ApplyStagedCommitResponse, ApplyStagedCommitError> {
        match response {
            SmResponse::HeadApplied { commit_t, .. } => {
                Ok(ApplyStagedCommitResponse::Applied { commit_t })
            }
            SmResponse::QueueDesync {
                reason:
                    DesyncReason::HeadNotMonotonic {
                        current_t,
                        proposed_t,
                    },
                ..
            } => Ok(ApplyStagedCommitResponse::Lagged {
                current_t,
                proposed_t,
            }),
            SmResponse::QueueDesync { .. } => Ok(ApplyStagedCommitResponse::Stale {
                current_front_queue_id: self.current_front_queue_id(ref_key).await,
            }),
            response if erasure_refusal(&response).is_some() => {
                Ok(ApplyStagedCommitResponse::ErasureMoved {
                    reason: erasure_refusal(&response).unwrap_or_default(),
                })
            }
            SmResponse::LedgerNotFound { ledger_id } => {
                Err(ApplyStagedCommitError::LedgerNotFound(ledger_id))
            }
            SmResponse::LedgerRetracted { ledger_id } => {
                Err(ApplyStagedCommitError::LedgerRetracted(ledger_id))
            }
            other => Err(ApplyStagedCommitError::InvariantViolated(format!(
                "unexpected Response variant for {command}: {other:?}"
            ))),
        }
    }

    /// Peek the current queue front's `queue_id`, or `None` if the
    /// queue is empty / absent. Used to give followers a hint about
    /// why their proposal raced.
    async fn current_front_queue_id(&self, ref_key: &RefKey) -> Option<u64> {
        let state = self.state.read().await;
        state
            .queues
            .get(ref_key)
            .and_then(|q| q.front())
            .map(|entry| entry.queue_id)
    }

    /// Handle the cross-node `PoisonQueueEntry` RPC: propose the
    /// poison from the leader and return the outcome. Called by the
    /// HTTP handler on the leader after a follower-owned worker
    /// forwards a deterministic staging failure.
    ///
    /// The state-machine response (`Poisoned` vs `QueueDesync`) is
    /// informational once the poison is durably proposed — either
    /// way the entry is done from the worker's perspective — so
    /// success collapses to `Ok(())`. Only Raft-side failures
    /// surface as `Err`.
    pub async fn apply_queue_poison(
        &self,
        args: QueuePoison,
    ) -> std::result::Result<(), ApplyQueuePoisonError> {
        let QueuePoison {
            ref_key,
            queue_id,
            reason,
        } = args;
        let cmd = SmCommand::PoisonQueueEntry(EntryPoisoning {
            ledger_id: ref_key.ledger_name.clone(),
            branch: ref_key.branch.clone(),
            queue_id,
            reason,
            applied_at_millis: crate::raft::current_millis(),
        });
        match self.raft.client_write(cmd).await {
            Ok(_) => Ok(()),
            Err(err) => Err(map_propose_error(err)),
        }
    }
}

/// Path under [`apply_staged_commit_router`]'s root for the cross-node
/// ApplyHead RPC. Exposed so the client side (see
/// [`Self::publish_commit_fenced`] on a follower) can build the outbound URL
/// without hardcoding the route string twice.
pub const APPLY_STAGED_COMMIT_PATH: &str = "/apply_staged_commit";

const POSTCARD_MIME: &str = "application/octet-stream";

/// Axum router exposing the cross-node ApplyHead RPC under
/// [`APPLY_STAGED_COMMIT_PATH`]. Caller nests this under whatever
/// base path the openraft RPC router (see
/// [`crate::raft::network::router`]) is mounted at — typically `/raft`
/// — so the full URL becomes `<base>/raft/apply_staged_commit`.
///
/// `network_config` supplies the per-route body-size cap. Without an
/// explicit cap the route falls back to axum's 2 MiB default —
/// the sibling openraft RPCs all set their own cap, and an
/// oversize receipt 413s into the follower worker's retry-forever
/// path.
///
/// No auth layer is applied. The endpoint follows the same
/// trust-the-VPC posture as the openraft RPCs: operators bind the
/// raft port to peer addresses only.
pub fn apply_staged_commit_router(
    ns: Arc<RaftNameService>,
    network_config: &crate::raft::network::NetworkConfig,
) -> Router {
    Router::new()
        .route(
            APPLY_STAGED_COMMIT_PATH,
            post(handle_apply_staged_commit).layer(DefaultBodyLimit::max(
                network_config.apply_staged_commit_max_body_bytes,
            )),
        )
        .with_state(ns)
}

/// HTTP handler for [`APPLY_STAGED_COMMIT_PATH`]. Decodes a postcard
/// [`StagedCommit`] body, dispatches to
/// [`RaftNameService::apply_staged_commit`], and encodes the
/// outcome (success **or** logical failure) as a postcard
/// `Result<ApplyStagedCommitResponse, ApplyStagedCommitError>` body
/// with HTTP 200. HTTP-level statuses are reserved for
/// transport-level failures (decode error, encode error).
async fn handle_apply_staged_commit(
    State(ns): State<Arc<RaftNameService>>,
    body: axum::body::Bytes,
) -> Response {
    let args: StagedCommit = match wire::StagedCommit::decode(&body) {
        Ok(args) => args.into(),
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                format!("postcard decode error on StagedCommit: {e}"),
            )
                .into_response();
        }
    };

    let outcome = ns.apply_staged_commit(args).await;
    encode_apply_staged_commit_response(outcome)
}

/// Encode the application-level `Result` as a postcard body with HTTP
/// 200. Both `Ok` and `Err` variants travel in the body so the client
/// can pattern-match on structured outcomes; HTTP non-2xx is reserved
/// for transport failures.
fn encode_apply_staged_commit_response(
    outcome: std::result::Result<ApplyStagedCommitResponse, ApplyStagedCommitError>,
) -> Response {
    match postcard::to_allocvec(&outcome) {
        Ok(bytes) => (
            StatusCode::OK,
            [(reqwest::header::CONTENT_TYPE, POSTCARD_MIME)],
            bytes,
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("postcard encode error on apply_staged_commit response: {e}"),
        )
            .into_response(),
    }
}

/// Path under [`apply_queue_poison_router`]'s root for the cross-node
/// `PoisonQueueEntry` RPC. Exposed so the client side (see
/// `RaftNameService`'s [`QueuePoisonPublisher`] impl) can build the
/// outbound URL without hardcoding the route string twice.
pub const APPLY_QUEUE_POISON_PATH: &str = "/apply_queue_poison";

/// Axum router exposing the cross-node `PoisonQueueEntry` RPC under
/// [`APPLY_QUEUE_POISON_PATH`]. Caller nests this under the same
/// `/raft` mount the openraft RPCs and `apply_staged_commit` use —
/// same intra-cluster trust posture, no auth layer.
///
/// `network_config` supplies the per-route body-size cap. The body
/// is tiny (`ref_key` + `queue_id` + structured `PoisonReason`),
/// but the cap is pinned to a deliberate value for parity with the
/// sibling RPCs and so the route can't silently inherit the axum
/// default if someone ever changes how the router is mounted.
pub fn apply_queue_poison_router(
    ns: Arc<RaftNameService>,
    network_config: &crate::raft::network::NetworkConfig,
) -> Router {
    Router::new()
        .route(
            APPLY_QUEUE_POISON_PATH,
            post(handle_apply_queue_poison).layer(DefaultBodyLimit::max(
                network_config.apply_queue_poison_max_body_bytes,
            )),
        )
        .with_state(ns)
}

/// HTTP handler for [`APPLY_QUEUE_POISON_PATH`]. Decodes a postcard
/// [`QueuePoison`] body, dispatches to
/// [`RaftNameService::apply_queue_poison`], and encodes the
/// outcome (success **or** logical failure) as a postcard
/// `Result<(), ApplyQueuePoisonError>` body with HTTP 200.
/// HTTP-level statuses are reserved for transport-level failures.
async fn handle_apply_queue_poison(
    State(ns): State<Arc<RaftNameService>>,
    body: axum::body::Bytes,
) -> Response {
    let args: QueuePoison = match postcard::from_bytes(&body) {
        Ok(args) => args,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                format!("postcard decode error on QueuePoison: {e}"),
            )
                .into_response();
        }
    };

    let outcome = ns.apply_queue_poison(args).await;
    match postcard::to_allocvec(&outcome) {
        Ok(bytes) => (
            StatusCode::OK,
            [(reqwest::header::CONTENT_TYPE, POSTCARD_MIME)],
            bytes,
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("postcard encode error on apply_queue_poison response: {e}"),
        )
            .into_response(),
    }
}

/// Path under [`apply_queue_no_op_router`]'s root for the cross-node
/// [`SmCommand::CompleteNoOp`] RPC; see [`QueueNoOp`].
pub const APPLY_QUEUE_NO_OP_PATH: &str = "/apply_queue_no_op";

/// Axum router exposing [`APPLY_QUEUE_NO_OP_PATH`], mounted beside
/// [`apply_queue_poison_router`] with the same trust posture and body cap.
pub fn apply_queue_no_op_router(
    ns: Arc<RaftNameService>,
    network_config: &crate::raft::network::NetworkConfig,
) -> Router {
    Router::new()
        .route(
            APPLY_QUEUE_NO_OP_PATH,
            post(handle_apply_queue_no_op).layer(DefaultBodyLimit::max(
                network_config.apply_queue_poison_max_body_bytes,
            )),
        )
        .with_state(ns)
}

/// HTTP handler for [`APPLY_QUEUE_NO_OP_PATH`]: a postcard [`QueueNoOp`]
/// in, the outcome encoded as [`handle_apply_staged_commit`] encodes its.
async fn handle_apply_queue_no_op(
    State(ns): State<Arc<RaftNameService>>,
    body: axum::body::Bytes,
) -> Response {
    let args: QueueNoOp = match postcard::from_bytes(&body) {
        Ok(args) => args,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                format!("postcard decode error on QueueNoOp: {e}"),
            )
                .into_response();
        }
    };
    let outcome = ns.apply_queue_no_op(args).await;
    encode_apply_staged_commit_response(outcome)
}

/// Path under [`erasure_report_router`]'s root for a member's erasure
/// report, which a follower posts to the leader.
pub const ERASURE_REPORT_PATH: &str = "/erasure_report";

/// A member's erasure report on its way to the leader.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum ErasureReport {
    /// See [`ErasureCommand::Ready`](super::state_machine::ErasureCommand::Ready).
    Ready {
        through: u64,
        node: NodeId,
        incarnation: super::state_machine::Incarnation,
    },
    /// See [`ErasureCommand::Cleaned`](super::state_machine::ErasureCommand::Cleaned).
    Cleaned {
        applied: u64,
        node: NodeId,
        incarnation: super::state_machine::Incarnation,
    },
}

impl ErasureReport {
    fn command(self) -> super::state_machine::ErasureCommand {
        use super::state_machine::ErasureCommand;
        match self {
            ErasureReport::Ready {
                through,
                node,
                incarnation,
            } => ErasureCommand::Ready {
                through,
                node,
                incarnation,
            },
            ErasureReport::Cleaned {
                applied,
                node,
                incarnation,
            } => ErasureCommand::Cleaned {
                applied,
                node,
                incarnation,
            },
        }
    }
}

/// Errors the leader returns for an [`ErasureReport`].
#[derive(Clone, Debug, Serialize, Deserialize, thiserror::Error)]
pub enum ApplyErasureReportError {
    #[error("not the leader; current leader: {leader:?}")]
    NotLeader { leader: Option<NodeId> },
    #[error("raft propose failed: {0}")]
    RaftPropose(String),
}

impl FromRaftWriteError for ApplyErasureReportError {
    fn not_leader(leader: Option<NodeId>) -> Self {
        Self::NotLeader { leader }
    }
    fn raft_propose(msg: String) -> Self {
        Self::RaftPropose(msg)
    }
}

/// Path under [`erasure_report_router`]'s root the leader posts a proving
/// step to, again until the member answers how it ended.
pub const ERASURE_PROVE_PATH: &str = "/erasure_prove";

/// Axum router for [`ERASURE_REPORT_PATH`] and [`ERASURE_PROVE_PATH`],
/// mounted beside [`apply_queue_poison_router`] with the same trust
/// posture. A report or a step is as small as a poison, so each takes the
/// same body cap.
pub fn erasure_report_router(
    ns: Arc<RaftNameService>,
    network_config: &crate::raft::network::NetworkConfig,
) -> Router {
    let cap = DefaultBodyLimit::max(network_config.apply_queue_poison_max_body_bytes);
    Router::new()
        .route(ERASURE_REPORT_PATH, post(handle_erasure_report).layer(cap))
        .route(
            ERASURE_PROVE_PATH,
            post(proving::handle_erasure_prove).layer(cap),
        )
        .with_state(ns)
}

async fn handle_erasure_report(
    State(ns): State<Arc<RaftNameService>>,
    body: axum::body::Bytes,
) -> Response {
    let report: ErasureReport = match postcard::from_bytes(&body) {
        Ok(report) => report,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                format!("postcard decode error on ErasureReport: {e}"),
            )
                .into_response();
        }
    };
    let outcome = ns.propose_erasure_report(report).await;
    match postcard::to_allocvec(&outcome) {
        Ok(bytes) => (
            StatusCode::OK,
            [(reqwest::header::CONTENT_TYPE, POSTCARD_MIME)],
            bytes,
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("postcard encode error on erasure_report response: {e}"),
        )
            .into_response(),
    }
}

/// Path under [`hand_over_work_router`]'s root for a member that is about
/// to stop; see [`RaftNameService::hand_over_work`].
pub const HAND_OVER_WORK_PATH: &str = "/hand_over_work";

/// The member whose branches go to the others.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
struct HandOverWork {
    member: NodeId,
}

/// Axum router for [`HAND_OVER_WORK_PATH`], mounted beside
/// [`apply_queue_poison_router`] with the same trust posture and body cap.
pub fn hand_over_work_router(
    ns: Arc<RaftNameService>,
    network_config: &crate::raft::network::NetworkConfig,
) -> Router {
    let cap = DefaultBodyLimit::max(network_config.apply_queue_poison_max_body_bytes);
    Router::new()
        .route(HAND_OVER_WORK_PATH, post(handle_hand_over_work).layer(cap))
        .with_state(ns)
}

async fn handle_hand_over_work(
    State(ns): State<Arc<RaftNameService>>,
    body: axum::body::Bytes,
) -> Response {
    let HandOverWork { member } = match postcard::from_bytes(&body) {
        Ok(args) => args,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                format!("postcard decode error on HandOverWork: {e}"),
            )
                .into_response();
        }
    };
    match ns.propose_hand_over(member).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => (StatusCode::SERVICE_UNAVAILABLE, e).into_response(),
    }
}

/// Path under [`collect_spare_router`]'s root for a writer's spare of a
/// condemned address, which a follower posts to the leader.
pub const COLLECT_SPARE_PATH: &str = "/collect_spare";

/// Path under [`collect_spare_router`]'s root the leader asks, before the
/// cluster collects, whether a member checks its writes. Answered with
/// the member's node id once it does; a member a release behind has no
/// such route.
pub const COLLECT_READY_PATH: &str = "/collect_ready";

/// A writer's spare on its way to the leader; see
/// [`CollectCommand::Spare`](super::state_machine::CollectCommand::Spare).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SpareAddress {
    pub number: u64,
    pub address: String,
}

/// What a spare found; see [`fluree_db_api::collect::Spared`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SpareOutcome {
    Kept,
    Refused,
    Closed,
}

impl From<SpareOutcome> for fluree_db_api::collect::Spared {
    fn from(outcome: SpareOutcome) -> Self {
        match outcome {
            SpareOutcome::Kept => Self::Kept,
            SpareOutcome::Refused => Self::Refused,
            SpareOutcome::Closed => Self::Closed,
        }
    }
}

/// Errors the leader returns for a [`SpareAddress`].
#[derive(Clone, Debug, Serialize, Deserialize, thiserror::Error)]
pub enum ApplySpareError {
    #[error("not the leader; current leader: {leader:?}")]
    NotLeader { leader: Option<NodeId> },
    #[error("raft propose failed: {0}")]
    RaftPropose(String),
    #[error("unexpected response to a spare: {0}")]
    Unexpected(String),
}

impl FromRaftWriteError for ApplySpareError {
    fn not_leader(leader: Option<NodeId>) -> Self {
        Self::NotLeader { leader }
    }
    fn raft_propose(msg: String) -> Self {
        Self::RaftPropose(msg)
    }
}

/// Axum router for [`COLLECT_SPARE_PATH`], mounted beside
/// [`erasure_report_router`] with the same trust posture and body cap.
pub fn collect_spare_router(
    ns: Arc<RaftNameService>,
    network_config: &crate::raft::network::NetworkConfig,
) -> Router {
    Router::new()
        .route(
            COLLECT_SPARE_PATH,
            post(handle_collect_spare).layer(DefaultBodyLimit::max(
                network_config.apply_queue_poison_max_body_bytes,
            )),
        )
        .route(COLLECT_READY_PATH, post(handle_collect_ready))
        .with_state(ns)
}

async fn handle_collect_ready(State(ns): State<Arc<RaftNameService>>) -> Response {
    if !ns.checks_writes() {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let id = ns.raft.metrics().borrow().id;
    match postcard::to_allocvec(&id) {
        Ok(bytes) => (
            StatusCode::OK,
            [(reqwest::header::CONTENT_TYPE, POSTCARD_MIME)],
            bytes,
        )
            .into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn handle_collect_spare(
    State(ns): State<Arc<RaftNameService>>,
    body: axum::body::Bytes,
) -> Response {
    let args: SpareAddress = match postcard::from_bytes(&body) {
        Ok(args) => args,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                format!("postcard decode error on SpareAddress: {e}"),
            )
                .into_response();
        }
    };
    let outcome = ns.propose_spare(args).await;
    match postcard::to_allocvec(&outcome) {
        Ok(bytes) => (
            StatusCode::OK,
            [(reqwest::header::CONTENT_TYPE, POSTCARD_MIME)],
            bytes,
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("postcard encode error on collect_spare response: {e}"),
        )
            .into_response(),
    }
}

/// Translate openraft's structured `client_write` failure into one
/// of the cross-node RPC error enums. Both
/// [`ApplyStagedCommitError`] and [`ApplyQueuePoisonError`] carry
/// the same two variants the leader can surface from
/// `raft.client_write` — `NotLeader` for `ForwardToLeader`,
/// `RaftPropose` for everything else — so the mapping is parametric
/// in the target type and shared via this trait. The variant type
/// already encodes which RPC failed; the `RaftPropose` message
/// carries only the underlying error's `Display` without a
/// per-RPC decoration.
trait FromRaftWriteError {
    fn not_leader(leader: Option<NodeId>) -> Self;
    fn raft_propose(msg: String) -> Self;
}

impl FromRaftWriteError for ApplyStagedCommitError {
    fn not_leader(leader: Option<NodeId>) -> Self {
        Self::NotLeader { leader }
    }
    fn raft_propose(msg: String) -> Self {
        Self::RaftPropose(msg)
    }
}

impl FromRaftWriteError for ApplyQueuePoisonError {
    fn not_leader(leader: Option<NodeId>) -> Self {
        Self::NotLeader { leader }
    }
    fn raft_propose(msg: String) -> Self {
        Self::RaftPropose(msg)
    }
}

fn map_propose_error<E: FromRaftWriteError>(
    err: RaftError<NodeId, ClientWriteError<NodeId, ClusterNode>>,
) -> E {
    match err {
        RaftError::APIError(ClientWriteError::ForwardToLeader(forward)) => {
            E::not_leader(forward.leader_id)
        }
        RaftError::APIError(ClientWriteError::ChangeMembershipError(e)) => {
            E::raft_propose(format!("unexpected ChangeMembershipError: {e}"))
        }
        RaftError::Fatal(f) => E::raft_propose(format!("raft fatal: {f}")),
    }
}

/// Classify the structured `apply_staged_commit` response into the
/// trait-surface [`NameServiceError`] the caller's outer retry vs
/// poison vs drop logic switches on.
///
/// - [`Applied`](ApplyStagedCommitResponse::Applied) → `Ok(())`.
/// - [`Stale`](ApplyStagedCommitResponse::Stale) → [`ApplyStale`](NameServiceError::ApplyStale).
///   The queue front advanced past our `queue_id` or the queue was
///   admin-cleared; retrying never matches. Worker drops the local
///   install and moves on.
/// - [`LedgerNotFound`](ApplyStagedCommitError::LedgerNotFound) →
///   [`NotFound`](NameServiceError::NotFound). Terminal; worker
///   poisons with `PoisonReason::LedgerNotFound`.
/// - [`Lagged`](ApplyStagedCommitResponse::Lagged) →
///   [`ApplyLagged`](NameServiceError::ApplyLagged). The entry is
///   still at the queue front; the worker refreshes its local view
///   and re-stages the same entry.
/// - [`LedgerRetracted`](ApplyStagedCommitError::LedgerRetracted) →
///   [`Retracted`](NameServiceError::Retracted). Terminal; worker
///   drops the install and moves on (the retract command already
///   drained the queue, so the staged commit has nowhere to land —
///   same drop-and-advance semantics as a `Stale` outcome, no
///   spurious poison record).
/// - [`InvariantViolated`](ApplyStagedCommitError::InvariantViolated) →
///   [`ApplyRejected`](NameServiceError::ApplyRejected). Terminal;
///   worker poisons with `PoisonReason::WorkerPanic`.
/// - [`AlreadyStashed`](ApplyStagedCommitError::AlreadyStashed) →
///   [`ApplyLagged`](NameServiceError::ApplyLagged). Another ferry
///   for this `queue_id` is in flight on the leader, but it isn't
///   guaranteed to land — its handler can die between stash and
///   propose, leaving the entry undecided. The worker retries
///   after a backoff: a landed first ferry surfaces as a
///   queue-front race on the retry (drop-and-advance), a dead one
///   gets the entry decided by the retry itself. Drop-and-advance
///   here instead would mark the possibly-undecided entry as
///   committed and skip it forever.
/// - [`NotLeader`](ApplyStagedCommitError::NotLeader),
///   [`RaftPropose`](ApplyStagedCommitError::RaftPropose) →
///   [`ProposeUnresolved`](NameServiceError::ProposeUnresolved).
///   The propose may have committed on the leader; the worker
///   keeps its staged blob and retries.
fn classify_apply_staged_commit_outcome(
    outcome: std::result::Result<ApplyStagedCommitResponse, ApplyStagedCommitError>,
    queue_id: u64,
) -> std::result::Result<(), NameServiceError> {
    match outcome {
        Ok(ApplyStagedCommitResponse::Applied { .. }) => Ok(()),
        Ok(ApplyStagedCommitResponse::Stale {
            current_front_queue_id,
        }) => Err(NameServiceError::apply_stale(format!(
            "queue_id {queue_id} no longer at front (current front: {current_front_queue_id:?})"
        ))),
        Ok(ApplyStagedCommitResponse::Lagged {
            current_t,
            proposed_t,
        }) => Err(NameServiceError::apply_lagged(format!(
            "queue_id {queue_id} still at front, but proposed commit_t {proposed_t} would not \
             advance current head (t={current_t}); local view lags the replicated head"
        ))),
        Ok(ApplyStagedCommitResponse::ErasureMoved { reason }) => {
            Err(NameServiceError::apply_lagged(reason))
        }
        Err(ApplyStagedCommitError::LedgerNotFound(id)) => Err(NameServiceError::not_found(id)),
        Err(ApplyStagedCommitError::LedgerRetracted(id)) => Err(NameServiceError::Retracted(id)),
        Err(ApplyStagedCommitError::InvariantViolated(msg)) => {
            Err(NameServiceError::apply_rejected(format!(
                "apply_staged_commit invariant violated: {msg}"
            )))
        }
        Err(ApplyStagedCommitError::AlreadyStashed { queue_id }) => {
            Err(NameServiceError::apply_lagged(format!(
                "queue_id {queue_id} already has a ferry in flight on the leader; \
                 retry after it resolves"
            )))
        }
        // NotLeader can't distinguish "stale leader lookup, nothing
        // submitted" from "stepped down mid-propose, entry may still
        // commit"; RaftPropose fatals can likewise strike after the
        // entry was appended. Both leave the outcome unresolved.
        Err(
            e @ (ApplyStagedCommitError::NotLeader { .. } | ApplyStagedCommitError::RaftPropose(_)),
        ) => Err(NameServiceError::propose_unresolved(format!(
            "leader could not resolve apply_staged_commit: {e}"
        ))),
    }
}

#[async_trait]
impl CommitPublisher for RaftNameService {
    async fn publish_commit_fenced(
        &self,
        ledger_id: &str,
        basis: WriteBasis,
        commit_t: i64,
        commit_id: &ContentId,
    ) -> Result<()> {
        let fence = basis.fence;
        // The head applies through the branch's queue, which a drop
        // clears, so the fence is checked here rather than in the state
        // machine; see `state_machine::fenced_branch`.
        {
            let (name, branch) = split_ledger_id(ledger_id)?;
            let state = self.state.read().await;
            fluree_db_nameservice::check_write_fence(
                ledger_id,
                stored_fence(&state, &RefKey::new(name, branch)),
                fence,
            )?;
        }

        // With forwarding enabled, a non-leader node ferries the
        // staged work to the current leader's `apply_staged_commit`
        // endpoint instead of attempting a local propose (which would
        // just bounce back as ForwardToLeader). Without forwarding,
        // the legacy leader-only contract applies.
        if let Some(forwarding) = &self.forwarding {
            if !self.is_local_leader(forwarding.id).await {
                return self
                    .publish_commit_via_leader(ledger_id, &basis, commit_t, commit_id, forwarding)
                    .await;
            }
        }

        self.publish_commit_locally(ledger_id, &basis, commit_t, commit_id)
            .await
    }

    /// The state-machine carries every published commit under its
    /// `ledger_id:branch` alias, so the alias to write into the
    /// commit's `ns` field is the same string the caller passed in.
    /// Private publishing isn't a concept here — the cluster is the
    /// only nameservice.
    fn publishing_ledger_id(&self, ledger_id: &str) -> Option<String> {
        Some(ledger_id.to_string())
    }
}

impl RaftNameService {
    async fn is_local_leader(&self, id: NodeId) -> bool {
        self.raft.current_leader().await == Some(id)
    }

    /// POST a postcard `body` to `path` on the leader's Raft listener and
    /// return the answer's body. `Ok(None)` when the leader does not serve
    /// `path`: it runs an earlier release.
    pub(crate) async fn post_to_leader(
        &self,
        path: &str,
        body: Vec<u8>,
        timeout: std::time::Duration,
    ) -> std::result::Result<Option<Vec<u8>>, String> {
        let forwarding = self
            .forwarding
            .as_ref()
            .ok_or_else(|| "this member does not forward to the leader".to_string())?;
        let leader_url = self
            .lookup_leader_raft_url()
            .await
            .ok_or_else(|| "no leader is known".to_string())?;
        let target = format!("{}{}", leader_url.trim_end_matches('/'), path);
        let resp = forwarding
            .http_client
            .post(&target)
            .header(reqwest::header::CONTENT_TYPE, POSTCARD_MIME)
            .body(body)
            .timeout(timeout)
            .send()
            .await
            .map_err(|e| format!("{path} on the leader: {e}"))?;
        let status = resp.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !status.is_success() {
            return Err(format!("{path} on the leader returned HTTP {status}"));
        }
        resp.bytes()
            .await
            .map(|b| Some(b.to_vec()))
            .map_err(|e| format!("{path} response body: {e}"))
    }

    /// The per-request timeout for calls to the leader.
    pub(crate) fn leader_request_timeout(&self) -> Option<std::time::Duration> {
        self.forwarding.as_ref().map(|f| f.request_timeout)
    }

    /// In-process propose path — used on the leader and as the
    /// legacy fallback when forwarding isn't configured. Peeks the
    /// queue front under the read lock, drops the lock before
    /// `client_write`, then maps the apply outcome onto the trait's
    /// `Result<(), NameServiceError>` contract.
    async fn publish_commit_locally(
        &self,
        ledger_id: &str,
        basis: &WriteBasis,
        commit_t: i64,
        commit_id: &ContentId,
    ) -> Result<()> {
        let (cmd, collecting) = {
            let state = self.state.read().await;
            let cmd = build_apply_head_command(
                &state,
                ledger_id,
                commit_t,
                commit_id,
                self.staged_receipts.as_deref(),
            )?;
            (cmd, state.collect.enabled)
        };
        let cmd = by_writer(
            collecting,
            at_basis(cmd, ledger_id, basis)?,
            fluree_db_api::collect::seen(),
        )
        .ok_or_else(|| unchecked("publishing a commit"))?;

        match self.raft.client_write(cmd).await {
            Ok(resp) => {
                check_erasure_response(&resp.data)?;
                map_apply_head_response(resp.data)
            }
            Err(err) => Err(head_propose_failure(err, "ApplyHead")),
        }
    }

    /// Follower path — pulls the local queue_id and stashed receipt,
    /// POSTs them to the current leader's `apply_staged_commit`
    /// endpoint, maps the structured response onto the trait's
    /// `Result<(), NameServiceError>` contract.
    ///
    /// Taking the receipt out of the local stash is deliberate: if
    /// the RPC succeeds the leader's stash takes over, and if it
    /// fails the worker's outer error path re-stages the same entry
    /// (idempotent against the state machine's `queue_id` check).
    /// Holding a duplicate on the follower would leak.
    ///
    /// `queue_id` is sourced from the stash entry the worker wrote
    /// before calling — atomic take by branch returns the exact
    /// `(queue_id, receipt)` pair the worker stashed. Falling back
    /// to a queue-front peek would let a queue shift between stage
    /// and ferry attribute the worker's `commit_id` to a different
    /// `queue_id`.
    async fn publish_commit_via_leader(
        &self,
        ledger_id: &str,
        basis: &WriteBasis,
        commit_t: i64,
        commit_id: &ContentId,
        forwarding: &ForwardingConfig,
    ) -> Result<()> {
        let (ledger_name, branch) = split_ledger_id(ledger_id)?;
        let ref_key = RefKey::new(&ledger_name, &branch);

        let (queue_id, receipt) = match self
            .staged_receipts
            .as_ref()
            .and_then(|s| s.take_pending(&ref_key))
        {
            Some(pair) => pair,
            None => {
                // Stash empty — degraded fallback. Reachable only
                // if the worker skipped stashing or an admin clear
                // drained the stash between stash and publish. The
                // queue-front peek + Minimal receipt matches the
                // pre-stash-lookup behavior; the state machine
                // still validates the queue_id and returns
                // QueueDesync if the front shifted.
                let queue_id = {
                    let state = self.state.read().await;
                    peek_queue_front_id(&state, &ref_key)?
                };
                (
                    queue_id,
                    AppliedReceipt::Minimal {
                        commit_id: commit_id.clone(),
                        commit_t,
                    },
                )
            }
        };

        let args = StagedCommit {
            ref_key,
            queue_id,
            commit_id: commit_id.clone(),
            commit_t,
            receipt,
            erasure_generation: basis.erasure_generation,
            seen: fluree_db_api::collect::seen(),
            erasure_source: basis_source(basis)?,
        };

        let body = postcard::to_allocvec(&wire::StagedCommit::from(args)).map_err(|e| {
            NameServiceError::storage(format!("postcard encode of StagedCommit: {e}"))
        })?;
        let outcome = self
            .ferry_to_leader(APPLY_STAGED_COMMIT_PATH, body, forwarding)
            .await?;
        classify_apply_staged_commit_outcome(outcome, queue_id)
    }

    /// POST a queue-front write to the current leader's `path` and decode
    /// the outcome it computed.
    async fn ferry_to_leader(
        &self,
        path: &str,
        body: Vec<u8>,
        forwarding: &ForwardingConfig,
    ) -> Result<std::result::Result<ApplyStagedCommitResponse, ApplyStagedCommitError>> {
        let (leader, leader_url) = self.lookup_leader().await.ok_or_else(|| {
            NameServiceError::storage(format!(
                "no leader currently elected; cross-node {path} deferred"
            ))
        })?;
        let answer = async {
            let resp = forwarding
                .http_client
                .post(format!("{}{path}", leader_url.trim_end_matches('/')))
                .header(reqwest::header::CONTENT_TYPE, POSTCARD_MIME)
                .body(body)
                .timeout(forwarding.request_timeout)
                .send()
                .await
                .map_err(|e| {
                    // The request may have reached the leader before the
                    // failure (timeout covers send + response read), so
                    // the propose may have committed.
                    NameServiceError::propose_unresolved(format!("{path} POST to leader: {e}"))
                })?;

            if !resp.status().is_success() {
                // A non-2xx can arise before the propose (request decode
                // rejected, or a leader without the route) or after it
                // (post-propose handler failure); the status alone can't
                // distinguish them.
                return Err(NameServiceError::propose_unresolved(format!(
                    "{path} returned HTTP {}",
                    resp.status()
                )));
            }

            resp.bytes().await.map_err(|e| {
                // 2xx headers arrived, so the leader computed an outcome;
                // it was lost with the body.
                NameServiceError::propose_unresolved(format!("read {path} body: {e}"))
            })
        };
        // The ledger is held until this returns, and its readers wait.
        let body_bytes =
            crate::raft::forward::unless_gone(self.raft.as_ref(), leader, &leader_url, answer)
                .await
                .ok_or_else(|| {
                    NameServiceError::propose_unresolved(format!(
                        "{path} POST to leader: it is gone and another has been elected"
                    ))
                })??;
        postcard::from_bytes(&body_bytes).map_err(|e| {
            // Outcome delivered but unreadable — includes a newer
            // leader sending a response variant this node doesn't
            // know yet (rolling upgrade).
            NameServiceError::propose_unresolved(format!("postcard decode of {path} response: {e}"))
        })
    }

    /// Complete a no-op on a branch with no head from the leader; the
    /// receipt is in this node's stash already.
    async fn complete_no_op_locally(&self, ref_key: &RefKey, queue_id: u64) -> Result<()> {
        let tally = self
            .staged_receipts
            .as_deref()
            .and_then(|s| s.peek_transact_metadata(queue_id))
            .and_then(|m| m.tally.as_ref().map(RecordedTally::from));
        match self
            .raft
            .client_write(no_op_command(ref_key, queue_id, tally))
            .await
        {
            Ok(resp) => map_apply_head_response(resp.data),
            Err(err) => Err(head_propose_failure(err, "CompleteNoOp")),
        }
    }

    /// Ferry a no-op completion to the leader's [`APPLY_QUEUE_NO_OP_PATH`],
    /// taking the receipt from the stash as
    /// [`Self::publish_commit_via_leader`] does.
    async fn complete_no_op_via_leader(
        &self,
        ref_key: &RefKey,
        queue_id: u64,
        forwarding: &ForwardingConfig,
    ) -> Result<()> {
        let receipt = match self
            .staged_receipts
            .as_ref()
            .and_then(|s| s.take_pending(ref_key))
        {
            Some((stashed_id, receipt)) if stashed_id == queue_id => receipt,
            _ => AppliedReceipt::Minimal {
                commit_id: fluree_db_transact::CommitReceipt::no_op_commit_id(),
                commit_t: 0,
            },
        };
        let args = QueueNoOp {
            ref_key: ref_key.clone(),
            queue_id,
            receipt,
        };
        let body = postcard::to_allocvec(&args)
            .map_err(|e| NameServiceError::storage(format!("postcard encode of QueueNoOp: {e}")))?;
        let outcome = self
            .ferry_to_leader(APPLY_QUEUE_NO_OP_PATH, body, forwarding)
            .await?;
        classify_apply_staged_commit_outcome(outcome, queue_id)
    }

    /// Resolve the current leader's `raft_addr` from the replicated
    /// membership snapshot. `None` if no leader is currently elected,
    /// the membership entry for the leader is somehow missing, or
    /// the leader's reported `raft_addr` fails the SSRF guard
    /// (loopback / link-local / unspecified — see
    /// [`crate::raft::forward::is_valid_leader_url`]). Loopback is
    /// permitted when this node's own `raft_addr` is also on
    /// loopback (single-host test/dev cluster).
    async fn lookup_leader_raft_url(&self) -> Option<String> {
        self.lookup_leader().await.map(|(_, url)| url)
    }

    /// [`Self::lookup_leader_raft_url`], with the leader's id.
    async fn lookup_leader(&self) -> Option<(NodeId, String)> {
        let leader_id = self.raft.current_leader().await?;
        let forwarding = self.forwarding.as_ref()?;
        let nodes: Vec<(NodeId, ClusterNode)> = self
            .raft
            .metrics()
            .borrow()
            .membership_config
            .nodes()
            .map(|(id, node)| (*id, node.clone()))
            .collect();
        let allow_loopback = nodes
            .iter()
            .find(|(id, _)| *id == forwarding.id)
            .is_some_and(|(_, node)| crate::raft::forward::self_addr_is_loopback(&node.raft_addr));
        let leader_addr = nodes
            .into_iter()
            .find(|(id, _)| *id == leader_id)
            .map(|(_, node)| node.raft_addr)?;
        crate::raft::forward::is_valid_leader_url(&leader_addr, allow_loopback)
            .then_some((leader_id, leader_addr))
    }

    /// Forward [`SmCommand::PoisonQueueEntry`] to the current leader's
    /// `apply_queue_poison` endpoint. Parallel to
    /// [`Self::publish_commit_via_leader`] — same `ForwardingConfig`
    /// for leader lookup + outbound HTTP, same wire transport
    /// (postcard body, structured result), same trust posture.
    async fn poison_queue_entry_via_leader(
        &self,
        ref_key: &RefKey,
        queue_id: u64,
        reason: PoisonReason,
        forwarding: &ForwardingConfig,
    ) -> std::result::Result<(), QueuePoisonError> {
        let args = QueuePoison {
            ref_key: ref_key.clone(),
            queue_id,
            reason,
        };

        let leader_url = self
            .lookup_leader_raft_url()
            .await
            .ok_or(QueuePoisonError::NoLeader)?;
        let target = format!(
            "{}{}",
            leader_url.trim_end_matches('/'),
            APPLY_QUEUE_POISON_PATH
        );

        let body = postcard::to_allocvec(&args)
            .map_err(|e| QueuePoisonError::Codec(format!("encode QueuePoison: {e}")))?;

        let resp = forwarding
            .http_client
            .post(&target)
            .header(reqwest::header::CONTENT_TYPE, POSTCARD_MIME)
            .body(body)
            .timeout(forwarding.request_timeout)
            .send()
            .await
            .map_err(|e| QueuePoisonError::Transport(e.to_string()))?;

        if !resp.status().is_success() {
            return Err(QueuePoisonError::HttpStatus(resp.status()));
        }

        let body_bytes = resp
            .bytes()
            .await
            .map_err(|e| QueuePoisonError::Transport(format!("read response body: {e}")))?;
        let outcome: std::result::Result<(), ApplyQueuePoisonError> =
            postcard::from_bytes(&body_bytes).map_err(|e| {
                QueuePoisonError::Codec(format!("decode apply_queue_poison response: {e}"))
            })?;
        outcome.map_err(|e| QueuePoisonError::RaftPropose(e.to_string()))
    }

    /// Leader-side fast path: propose `PoisonQueueEntry` via local
    /// `client_write`. Used when forwarding isn't configured or this
    /// node currently is the leader. Mirrors
    /// [`Self::publish_commit_locally`].
    async fn poison_queue_entry_locally(
        &self,
        ref_key: &RefKey,
        queue_id: u64,
        reason: PoisonReason,
    ) -> std::result::Result<(), QueuePoisonError> {
        self.apply_queue_poison(QueuePoison {
            ref_key: ref_key.clone(),
            queue_id,
            reason,
        })
        .await
        .map_err(|e| QueuePoisonError::RaftPropose(e.to_string()))
    }
}

#[async_trait]
impl QueueOutcomePublisher for RaftNameService {
    async fn poison_queue_entry(
        &self,
        ref_key: &RefKey,
        queue_id: u64,
        reason: PoisonReason,
    ) -> std::result::Result<(), QueuePoisonError> {
        // Dispatch by local-leader status, the same shape
        // `publish_commit` uses for ApplyHead. Without forwarding,
        // assume the legacy leader-only contract — caller knows it's
        // the leader.
        if let Some(forwarding) = &self.forwarding {
            if !self.is_local_leader(forwarding.id).await {
                return self
                    .poison_queue_entry_via_leader(ref_key, queue_id, reason, forwarding)
                    .await;
            }
        }
        self.poison_queue_entry_locally(ref_key, queue_id, reason)
            .await
    }

    async fn complete_no_op(&self, ref_key: &RefKey, queue_id: u64) -> Result<()> {
        if let Some(forwarding) = &self.forwarding {
            if !self.is_local_leader(forwarding.id).await {
                return self
                    .complete_no_op_via_leader(ref_key, queue_id, forwarding)
                    .await;
            }
        }
        self.complete_no_op_locally(ref_key, queue_id).await
    }
}

impl RaftNameService {
    /// Report that `node`, in run `incarnation`, has installed every
    /// erasure activation numbered below `through`: proposed here on the
    /// leader, posted to the leader elsewhere.
    pub async fn report_erasure(&self, report: ErasureReport) -> std::result::Result<(), String> {
        if let Some(forwarding) = &self.forwarding {
            if !self.is_local_leader(forwarding.id).await {
                return self.erasure_report_via_leader(&report, forwarding).await;
            }
        }
        self.propose_erasure_report(report)
            .await
            .map_err(|e| e.to_string())
    }

    /// Propose an [`ErasureReport`] on this node, the leader.
    pub async fn propose_erasure_report(
        &self,
        report: ErasureReport,
    ) -> std::result::Result<(), ApplyErasureReportError> {
        self.raft
            .client_write(SmCommand::Erasure(report.command()))
            .await
            .map_err(map_propose_error)?;
        Ok(())
    }

    /// Have the other members take over the branches this one owns, before
    /// it stops. They start on them as the change applies; without it they
    /// wait until this member has been gone for
    /// [`LivenessConfig::gone_after`](crate::raft::liveness_monitor::LivenessConfig::gone_after).
    ///
    /// It gets its share back from the leader's
    /// [`LivenessMonitor`](crate::raft::liveness_monitor::LivenessMonitor)
    /// once it is back and has kept up for a while.
    pub async fn hand_over_work(&self) -> std::result::Result<(), String> {
        let Some(forwarding) = &self.forwarding else {
            return Ok(());
        };
        if self.is_local_leader(forwarding.id).await {
            return self.propose_hand_over(forwarding.id).await;
        }
        let leader_url = self
            .lookup_leader_raft_url()
            .await
            .ok_or_else(|| "no leader currently elected".to_string())?;
        let body = postcard::to_allocvec(&HandOverWork {
            member: forwarding.id,
        })
        .map_err(|e| format!("encode HandOverWork: {e}"))?;
        let resp = forwarding
            .http_client
            .post(format!(
                "{}{HAND_OVER_WORK_PATH}",
                leader_url.trim_end_matches('/')
            ))
            .header(reqwest::header::CONTENT_TYPE, POSTCARD_MIME)
            .body(body)
            .timeout(forwarding.request_timeout)
            .send()
            .await
            .map_err(|e| e.to_string())?;
        if !resp.status().is_success() {
            return Err(format!("the leader answered HTTP {}", resp.status()));
        }
        Ok(())
    }

    /// Propose on this node, the leader, that `member` owns no branches.
    /// Not when no other member could own them: they would have no owner
    /// at all, where a restart brings `member` back to them.
    async fn propose_hand_over(&self, member: NodeId) -> std::result::Result<(), String> {
        {
            let state = self.state.read().await;
            let eligible = &state.worker_eligible_voters;
            if !eligible.contains(&member) || eligible.len() == 1 {
                return Ok(());
            }
        }
        let command =
            SmCommand::SetWorkerEligibility(crate::raft::state_machine::WorkerEligibility {
                voter: member,
                eligible: false,
                applied_at_millis: crate::raft::current_millis(),
            });
        match self.raft.client_write(command).await {
            Ok(resp) => match resp.data {
                SmResponse::WorkerEligibilitySet { .. } => Ok(()),
                other => Err(format!("unexpected response to a handover: {other:?}")),
            },
            Err(e) => Err(e.to_string()),
        }
    }

    /// Propose a [`SpareAddress`] on this node, the leader.
    pub async fn propose_spare(
        &self,
        args: SpareAddress,
    ) -> std::result::Result<SpareOutcome, ApplySpareError> {
        let SpareAddress { number, address } = args;
        let response = self
            .raft
            .client_write(SmCommand::Collect(
                super::state_machine::CollectCommand::Spare { number, address },
            ))
            .await
            .map_err(map_propose_error)?;
        match response.data {
            SmResponse::Spared => Ok(SpareOutcome::Kept),
            SmResponse::SpareRefused { .. } => Ok(SpareOutcome::Refused),
            SmResponse::IntentClosed { .. } => Ok(SpareOutcome::Closed),
            other => Err(ApplySpareError::Unexpected(format!("{other:?}"))),
        }
    }

    async fn spare_via_leader(
        &self,
        args: &SpareAddress,
        forwarding: &ForwardingConfig,
    ) -> std::result::Result<SpareOutcome, String> {
        let leader_url = self
            .lookup_leader_raft_url()
            .await
            .ok_or_else(|| "no leader currently elected".to_string())?;
        let target = format!("{}{}", leader_url.trim_end_matches('/'), COLLECT_SPARE_PATH);
        let body = postcard::to_allocvec(args).map_err(|e| format!("encode SpareAddress: {e}"))?;
        let resp = forwarding
            .http_client
            .post(&target)
            .header(reqwest::header::CONTENT_TYPE, POSTCARD_MIME)
            .body(body)
            .timeout(forwarding.request_timeout)
            .send()
            .await
            .map_err(|e| e.to_string())?;
        if !resp.status().is_success() {
            return Err(format!("collect_spare returned HTTP {}", resp.status()));
        }
        let bytes = resp.bytes().await.map_err(|e| e.to_string())?;
        let outcome: std::result::Result<SpareOutcome, ApplySpareError> =
            postcard::from_bytes(&bytes).map_err(|e| format!("decode collect_spare: {e}"))?;
        outcome.map_err(|e| e.to_string())
    }

    async fn erasure_report_via_leader(
        &self,
        report: &ErasureReport,
        forwarding: &ForwardingConfig,
    ) -> std::result::Result<(), String> {
        let leader_url = self
            .lookup_leader_raft_url()
            .await
            .ok_or_else(|| "no leader currently elected".to_string())?;
        let target = format!(
            "{}{}",
            leader_url.trim_end_matches('/'),
            ERASURE_REPORT_PATH
        );
        let body =
            postcard::to_allocvec(report).map_err(|e| format!("encode ErasureReport: {e}"))?;
        let resp = forwarding
            .http_client
            .post(&target)
            .header(reqwest::header::CONTENT_TYPE, POSTCARD_MIME)
            .body(body)
            .timeout(forwarding.request_timeout)
            .send()
            .await
            .map_err(|e| e.to_string())?;
        if !resp.status().is_success() {
            return Err(format!("erasure_report returned HTTP {}", resp.status()));
        }
        let bytes = resp.bytes().await.map_err(|e| e.to_string())?;
        let outcome: std::result::Result<(), ApplyErasureReportError> =
            postcard::from_bytes(&bytes).map_err(|e| format!("decode erasure_report: {e}"))?;
        outcome.map_err(|e| e.to_string())
    }

    /// Submit a lifecycle command through Raft and surface the
    /// response. Maps `ForwardToLeader` to a storage error so callers
    /// (typically the HTTP route layer) can redirect — silently
    /// swallowing a lifecycle failure would let the client believe
    /// the change took effect when it didn't.
    async fn submit_lifecycle(&self, cmd: SmCommand) -> Result<SmResponse> {
        match self.raft.client_write(cmd).await {
            Ok(resp) => Ok(resp.data),
            Err(RaftError::APIError(ClientWriteError::ForwardToLeader(leader))) => {
                Err(NameServiceError::storage(format!(
                    "raft client_write rejected — not leader (leader: {leader:?})"
                )))
            }
            Err(RaftError::APIError(ClientWriteError::ChangeMembershipError(e))) => {
                Err(NameServiceError::storage(format!(
                    "unexpected ChangeMembershipError on lifecycle command: {e}"
                )))
            }
            Err(RaftError::Fatal(f)) => Err(NameServiceError::storage(format!(
                "raft fatal during lifecycle command: {f}"
            ))),
        }
    }
}

fn versioned_from_json<T: serde::de::DeserializeOwned>(
    entry: &VersionedJson,
) -> Result<Option<Versioned<T>>> {
    match &entry.json {
        Some(json) => Ok(Some(Versioned {
            value: serde_json::from_str(json)?,
            version: entry.version,
        })),
        None => Ok(None),
    }
}

fn registry_cas_from_response<T: serde::de::DeserializeOwned>(
    response: SmResponse,
) -> Result<RegistryCas<T>> {
    match response {
        SmResponse::RegistryCasUpdated { version } => Ok(RegistryCas::Updated { version }),
        SmResponse::RegistryCasConflict { actual } => Ok(RegistryCas::Conflict {
            actual: match actual {
                Some(entry) => versioned_from_json(&entry)?,
                None => None,
            },
        }),
        other => Err(NameServiceError::storage(format!(
            "unexpected registry response: {other:?}"
        ))),
    }
}

fn fence_outcome_from_response(response: SmResponse) -> Result<FenceOutcome> {
    match response {
        SmResponse::FenceApplied
        | SmResponse::BranchFrozen { .. }
        | SmResponse::BranchDeleted { .. } => Ok(FenceOutcome::Applied),
        SmResponse::FenceMissing => Ok(FenceOutcome::Missing),
        SmResponse::FenceMismatch => Ok(FenceOutcome::Mismatch),
        other => Err(NameServiceError::storage(format!(
            "unexpected fenced-branch response: {other:?}"
        ))),
    }
}

/// The key of a stored record, read under the stored-record grammar: the
/// record store's operations act on ids a binding or a listing holds, and so
/// must reach a branch an earlier release wrote under a name no request can
/// address.
fn ref_key_of(ledger_id: &str) -> Result<RefKey> {
    let (name, branch) = split_persisted_ledger_id(ledger_id)?;
    Ok(RefKey::new(name, branch))
}

#[async_trait]
impl LedgerRegistry for RaftNameService {
    async fn get_binding(&self, name: &str) -> Result<Option<Versioned<NameBinding>>> {
        let state = self.state.read().await;
        match state.bindings.get(name) {
            Some(entry) => versioned_from_json(entry),
            None => Ok(None),
        }
    }

    async fn cas_binding(
        &self,
        name: &str,
        expected: Option<u64>,
        new: Option<&NameBinding>,
    ) -> Result<RegistryCas<NameBinding>> {
        let cmd = SmCommand::CasBinding {
            name: name.to_string(),
            expected,
            json: new.map(serde_json::to_string).transpose()?,
        };
        registry_cas_from_response(self.submit_lifecycle(cmd).await?)
    }

    async fn list_bindings(&self) -> Result<Vec<(String, Versioned<NameBinding>)>> {
        let state = self.state.read().await;
        let mut found = Vec::new();
        for (name, entry) in &state.bindings {
            if let Some(binding) = versioned_from_json(entry)? {
                found.push((name.clone(), binding));
            }
        }
        Ok(found)
    }

    async fn get_dropped(&self, instance: &InstanceId) -> Result<Option<Versioned<DroppedLedger>>> {
        let state = self.state.read().await;
        match state.dropped.get(instance.as_str()) {
            Some(entry) => versioned_from_json(entry),
            None => Ok(None),
        }
    }

    async fn cas_dropped(
        &self,
        instance: &InstanceId,
        expected: Option<u64>,
        new: Option<&DroppedLedger>,
    ) -> Result<RegistryCas<DroppedLedger>> {
        let cmd = SmCommand::CasDropped {
            instance: instance.to_string(),
            expected,
            json: new.map(serde_json::to_string).transpose()?,
        };
        registry_cas_from_response(self.submit_lifecycle(cmd).await?)
    }

    async fn list_dropped(&self) -> Result<Vec<Versioned<DroppedLedger>>> {
        let state = self.state.read().await;
        let mut found = Vec::new();
        for entry in state.dropped.values() {
            if let Some(dropped) = versioned_from_json(entry)? {
                found.push(dropped);
            }
        }
        Ok(found)
    }

    fn max_dropped_entry_bytes(&self) -> Option<usize> {
        None
    }
}

#[async_trait]
impl BranchRecordStore for RaftNameService {
    async fn raw_record(&self, ledger_id: &str) -> Result<Option<NsRecord>> {
        let (name, branch) = split_persisted_ledger_id(ledger_id)?;
        let state = self.state.read().await;
        Ok(record_from_state(
            &state,
            &name,
            &branch,
            self.installed_through(),
        ))
    }

    async fn all_raw_records(&self) -> Result<Vec<NsRecord>> {
        let state = self.state.read().await;
        Ok(state
            .ledgers
            .iter()
            .flat_map(|(name, ledger)| {
                ledger.branches.iter().filter_map(|branch| {
                    record_from_state(&state, name, branch, self.installed_through())
                })
            })
            .collect())
    }

    async fn insert_record(&self, record: &NsRecord) -> Result<Option<NsRecord>> {
        let cmd = SmCommand::InsertBranchRecord(FencedBranchRecord {
            key: RefKey::new(&record.name, &record.branch),
            fence: record.fence.map(Fence::as_u64),
            frozen: record.frozen,
            retracted: record.retracted,
            head: record
                .commit_head_id
                .clone()
                .map(|id| (id, record.commit_t)),
            index: record.index_head_id.clone().map(|head| IndexState {
                head,
                t: record.index_t,
            }),
            source_branch: record.source_branch.clone(),
            branches: record.branches,
            applied_at_millis: crate::raft::current_millis(),
        });
        match self.submit_lifecycle(cmd).await? {
            SmResponse::BranchRecordInserted => Ok(None),
            SmResponse::BranchRecordExists => self.raw_record(&record.ledger_id).await,
            other => Err(NameServiceError::storage(format!(
                "unexpected insert response: {other:?}"
            ))),
        }
    }

    async fn adopt_record(&self, ledger_id: &str, fence: Fence) -> Result<FenceOutcome> {
        let cmd = SmCommand::AdoptBranch {
            key: ref_key_of(ledger_id)?,
            fence: fence.as_u64(),
        };
        fence_outcome_from_response(self.submit_lifecycle(cmd).await?)
    }

    async fn freeze_record(&self, ledger_id: &str, fence: Fence) -> Result<FenceOutcome> {
        let cmd = SmCommand::FreezeBranch {
            key: ref_key_of(ledger_id)?,
            fence: fence.as_u64(),
            applied_at_millis: crate::raft::current_millis(),
        };
        fence_outcome_from_response(self.submit_lifecycle(cmd).await?)
    }

    async fn thaw_record(&self, ledger_id: &str, fence: Fence) -> Result<FenceOutcome> {
        let cmd = SmCommand::ThawBranch {
            key: ref_key_of(ledger_id)?,
            fence: fence.as_u64(),
        };
        fence_outcome_from_response(self.submit_lifecycle(cmd).await?)
    }

    async fn delete_record(&self, ledger_id: &str, fence: Fence) -> Result<FenceOutcome> {
        let cmd = SmCommand::DeleteBranch {
            key: ref_key_of(ledger_id)?,
            fence: fence.as_u64(),
            applied_at_millis: crate::raft::current_millis(),
        };
        fence_outcome_from_response(self.submit_lifecycle(cmd).await?)
    }
}

fn build_reset_head_command(
    ledger_id: &str,
    snapshot: NsRecordSnapshot,
) -> std::result::Result<SmCommand, NameServiceError> {
    let (ledger_name, branch) = split_ledger_id(ledger_id)?;
    Ok(SmCommand::ResetHead {
        ledger_id: ledger_name,
        branch,
        snapshot: ResetHeadSnapshot {
            commit_head_id: snapshot.commit_head_id,
            commit_t: snapshot.commit_t,
            index_head_id: snapshot.index_head_id,
            index_t: snapshot.index_t,
        },
        applied_at_millis: crate::raft::current_millis(),
    })
}

fn map_reset_head_response(resp: SmResponse) -> Result<()> {
    match resp {
        SmResponse::HeadReset { .. } => Ok(()),
        SmResponse::LedgerNotFound { ledger_id } => Err(NameServiceError::not_found(ledger_id)),
        other => Err(NameServiceError::storage(format!(
            "unexpected Response variant for ResetHead: {other:?}"
        ))),
    }
}

#[async_trait]
impl BranchLifecycle for RaftNameService {
    async fn reset_head_fenced(
        &self,
        ledger_id: &str,
        basis: WriteBasis,
        snapshot: NsRecordSnapshot,
    ) -> Result<()> {
        let fence = basis.fence;
        let cmd = fenced_command(
            ledger_id,
            build_reset_head_command(ledger_id, snapshot)?,
            fence,
        )?;
        let cmd = at_basis(cmd, ledger_id, &basis)?;
        let response = self.submit_lifecycle(cmd).await?;
        check_fence_response(&response, ledger_id)?;
        check_erasure_response(&response)?;
        map_reset_head_response(response)
    }
}

#[async_trait]
impl RefLookup for RaftNameService {
    async fn get_ref(&self, ledger_id: &str, kind: RefKind) -> Result<Option<RefValue>> {
        let (name, branch) = split_ledger_id(ledger_id)?;
        let state = self.state.read().await;
        if !state.ledgers.contains_key(&name) {
            return Ok(None);
        }
        // Retracted branches are tombstoned — the `lookup` surface
        // returns the full `NsRecord` so tools can see the
        // `retracted: true` flag, but the active-read surface
        // (`get_ref`) reports the branch as gone. Without this
        // pairing the data-plane query path would happily resolve
        // a head ref for a branch the operator soft-deleted.
        let ref_key = RefKey::new(&name, &branch);
        if state.retracted.contains(&ref_key) {
            return Ok(None);
        }
        match kind {
            RefKind::CommitHead => {
                let entry = state.refs.get(&ref_key);
                Ok(Some(RefValue {
                    id: entry.map(|e| e.head.clone()),
                    t: entry.map(|e| e.t).unwrap_or(0),
                }))
            }
            RefKind::IndexHead => {
                let index = state.refs.get(&ref_key).and_then(|e| e.index.as_ref());
                Ok(Some(RefValue {
                    id: index.map(|i| i.head.clone()),
                    t: index.map(|i| i.t).unwrap_or(0),
                }))
            }
        }
    }
}

#[async_trait]
impl RefPublisher for RaftNameService {
    async fn compare_and_set_ref_fenced(
        &self,
        ledger_id: &str,
        basis: WriteBasis,
        kind: RefKind,
        expected: Option<&RefValue>,
        new: &RefValue,
    ) -> Result<CasResult> {
        let fence = basis.fence;
        let (ledger_name, branch) = split_ledger_id(ledger_id)?;
        let cmd = fenced_command(
            ledger_id,
            SmCommand::CompareAndSetRef(RefCas {
                ledger_id: ledger_name,
                branch,
                kind,
                expected: expected.cloned(),
                new: new.clone(),
                applied_at_millis: crate::raft::current_millis(),
            }),
            fence,
        )?;
        let cmd = at_basis(cmd, ledger_id, &basis)?;
        // A commit head names commits and transactions collection may
        // condemn; an index head names nothing it does.
        let cmd = match kind {
            RefKind::CommitHead => {
                let collecting = self.state.read().await.collect.enabled;
                by_writer(collecting, cmd, fluree_db_api::collect::seen())
                    .ok_or_else(|| unchecked("setting a commit head"))?
            }
            RefKind::IndexHead => cmd,
        };
        let response = self.submit_lifecycle(cmd).await?;
        check_fence_response(&response, ledger_id)?;
        check_erasure_response(&response)?;
        match response {
            SmResponse::RefCasUpdated => Ok(CasResult::Updated),
            SmResponse::RefCasConflict { actual } => Ok(CasResult::Conflict { actual }),
            SmResponse::LedgerNotFound { ledger_id } => Err(NameServiceError::not_found(ledger_id)),
            SmResponse::LedgerRetracted { ledger_id } => {
                Err(NameServiceError::Retracted(ledger_id))
            }
            // `IndexAhead` from an `IndexHead` CAS proposing past
            // the branch's commit watermark maps to a `Conflict`
            // with no actual value.
            SmResponse::IndexAhead { .. } => Ok(CasResult::Conflict { actual: None }),
            other => Err(NameServiceError::storage(format!(
                "unexpected Response variant for CompareAndSetRef: {other:?}"
            ))),
        }
    }
}

#[async_trait]
impl GraphSourceLookup for RaftNameService {
    async fn lookup_graph_source(
        &self,
        graph_source_id: &str,
    ) -> Result<Option<GraphSourceRecord>> {
        // Keyed by canonical `name:branch`, as every other backend resolves.
        let key = LedgerId::parse(graph_source_id)?.to_string();
        let state = self.state.read().await;
        Ok(state.graph_sources.get(&key).cloned())
    }

    /// Resolve `resource_id` against the ledger map first, then the
    /// graph-source map. Ledger ids and graph-source ids share the
    /// `name:branch` namespace; the ledger record wins on collision.
    async fn lookup_any(&self, resource_id: &str) -> Result<NsLookupResult> {
        if let Some(record) = self.lookup(resource_id).await? {
            return Ok(NsLookupResult::Ledger(record));
        }
        let key = LedgerId::parse(resource_id)?.to_string();
        let state = self.state.read().await;
        if let Some(record) = state.graph_sources.get(&key).cloned() {
            return Ok(NsLookupResult::GraphSource(record));
        }
        Ok(NsLookupResult::NotFound)
    }

    async fn all_graph_source_records(&self) -> Result<Vec<GraphSourceRecord>> {
        let state = self.state.read().await;
        Ok(state.graph_sources.values().cloned().collect())
    }
}

#[async_trait]
impl GraphSourcePublisher for RaftNameService {
    async fn publish_graph_source(
        &self,
        name: &str,
        branch: &str,
        source_type: GraphSourceType,
        config: &str,
        dependencies: &[String],
    ) -> Result<()> {
        let cmd = SmCommand::PublishGraphSource {
            name: name.to_string(),
            branch: branch.to_string(),
            source_type,
            config: config.to_string(),
            dependencies: dependencies.to_vec(),
        };
        match self.submit_lifecycle(cmd).await? {
            SmResponse::GraphSourcePublished => Ok(()),
            other => Err(NameServiceError::storage(format!(
                "unexpected Response variant for PublishGraphSource: {other:?}"
            ))),
        }
    }

    async fn publish_graph_source_index(
        &self,
        name: &str,
        branch: &str,
        index_id: &ContentId,
        index_t: i64,
        sources: &[(String, u64)],
    ) -> Result<()> {
        let cmd = SmCommand::PublishGraphSourceIndex {
            name: name.to_string(),
            branch: branch.to_string(),
            index_id: index_id.clone(),
            index_t,
        };
        // Built from source views: each presents its generation, as a
        // write from one view does (see `at_generation`).
        let cmd = if sources.iter().any(|(_, g)| *g > 0) {
            SmCommand::AtGeneration {
                generations: sources
                    .iter()
                    .map(|(id, g)| Ok((ref_key_of(id)?, *g)))
                    .collect::<Result<_>>()?,
                command: Box::new(cmd),
            }
        } else {
            cmd
        };
        let response = self.submit_lifecycle(cmd).await?;
        check_erasure_response(&response)?;
        match response {
            SmResponse::GraphSourceIndexAdvanced { .. }
            | SmResponse::GraphSourceIndexStale { .. }
            | SmResponse::GraphSourceNotFound { .. } => Ok(()),
            other => Err(NameServiceError::storage(format!(
                "unexpected Response variant for PublishGraphSourceIndex: {other:?}"
            ))),
        }
    }

    async fn publish_graph_source_index_allow_equal(
        &self,
        name: &str,
        branch: &str,
        index_id: &ContentId,
        index_t: i64,
        sources: &[(String, u64)],
    ) -> Result<()> {
        let cmd = SmCommand::RewriteGraphSourceIndex {
            name: name.to_string(),
            branch: branch.to_string(),
            index_id: index_id.clone(),
            index_t,
        };
        let cmd = if sources.iter().any(|(_, g)| *g > 0) {
            SmCommand::AtGeneration {
                generations: sources
                    .iter()
                    .map(|(id, g)| Ok((ref_key_of(id)?, *g)))
                    .collect::<Result<_>>()?,
                command: Box::new(cmd),
            }
        } else {
            cmd
        };
        let response = self.submit_lifecycle(cmd).await?;
        check_erasure_response(&response)?;
        match response {
            SmResponse::GraphSourceIndexAdvanced { .. }
            | SmResponse::GraphSourceIndexStale { .. }
            | SmResponse::GraphSourceNotFound { .. } => Ok(()),
            other => Err(NameServiceError::storage(format!(
                "unexpected Response variant for RewriteGraphSourceIndex: {other:?}"
            ))),
        }
    }

    async fn retract_graph_source(&self, name: &str, branch: &str) -> Result<()> {
        let cmd = SmCommand::RetractGraphSource {
            name: name.to_string(),
            branch: branch.to_string(),
        };
        match self.submit_lifecycle(cmd).await? {
            SmResponse::GraphSourceRetracted { .. }
            | SmResponse::GraphSourceAlreadyRetracted { .. } => Ok(()),
            other => Err(NameServiceError::storage(format!(
                "unexpected Response variant for RetractGraphSource: {other:?}"
            ))),
        }
    }

    async fn reset_graph_source_index(&self, name: &str, branch: &str) -> Result<()> {
        let cmd = SmCommand::ResetGraphSourceIndex {
            name: name.to_string(),
            branch: branch.to_string(),
        };
        match self.submit_lifecycle(cmd).await? {
            SmResponse::GraphSourceIndexReset | SmResponse::NoOp => Ok(()),
            other => Err(NameServiceError::storage(format!(
                "unexpected Response variant for ResetGraphSourceIndex: {other:?}"
            ))),
        }
    }
}

#[async_trait]
impl StatusLookup for RaftNameService {
    async fn get_status(&self, ledger_id: &str) -> Result<Option<StatusValue>> {
        let (name, branch) = split_ledger_id(ledger_id)?;
        // `state.status` is keyed by the canonical `name:branch`
        // form (`push_status` canonicalizes before proposing), so a
        // bare-name read finds what a full-form push wrote.
        let canonical = format_ledger_id(&name, &branch);
        let state = self.state.read().await;
        let branch_registered = state
            .ledgers
            .get(&name)
            .is_some_and(|l| l.branches.iter().any(|b| b == &branch));
        if !branch_registered {
            return Ok(None);
        }
        let stored = state
            .status
            .get(&canonical)
            .cloned()
            .unwrap_or_else(StoredStatus::initial);
        Ok(Some(StatusValue::from(&stored)))
    }
}

#[async_trait]
impl StatusPublisher for RaftNameService {
    async fn push_status_fenced(
        &self,
        ledger_id: &str,
        fence: Option<Fence>,
        expected: Option<&StatusValue>,
        new: &StatusValue,
    ) -> Result<StatusCasResult> {
        // Canonicalize before proposing so `"db"` and `"db:main"`
        // address the same replicated entry. The state machine keys
        // on the command's string verbatim — canonicalizing inside
        // apply would make mixed-version nodes replay the same log
        // entry to different keys. Values convert to the
        // postcard-safe `StoredStatus` form here for the same
        // reason: the apply compares and stores the command's bytes
        // verbatim.
        let (name, branch) = split_ledger_id(ledger_id)?;
        let cmd = fenced_command(
            ledger_id,
            SmCommand::PushStatus {
                ledger_id: format_ledger_id(&name, &branch),
                expected: expected.map(StoredStatus::from),
                new: StoredStatus::from(new),
            },
            fence,
        )?;
        let response = self.submit_lifecycle(cmd).await?;
        check_fence_response(&response, ledger_id)?;
        match response {
            SmResponse::StatusUpdated => Ok(StatusCasResult::Updated),
            SmResponse::StatusConflict { actual } => Ok(StatusCasResult::Conflict {
                actual: actual.as_ref().map(StatusValue::from),
            }),
            other => Err(NameServiceError::storage(format!(
                "unexpected Response variant for PushStatus: {other:?}"
            ))),
        }
    }
}

#[async_trait]
impl ConfigLookup for RaftNameService {
    async fn get_config(&self, ledger_id: &str) -> Result<Option<ConfigValue>> {
        let (name, branch) = split_ledger_id(ledger_id)?;
        // Same canonical keying as `get_status` above.
        let canonical = format_ledger_id(&name, &branch);
        let state = self.state.read().await;
        let branch_registered = state
            .ledgers
            .get(&name)
            .is_some_and(|l| l.branches.iter().any(|b| b == &branch));
        if !branch_registered {
            return Ok(None);
        }
        let stored = state
            .config
            .get(&canonical)
            .cloned()
            .unwrap_or_else(StoredConfig::unborn);
        Ok(Some(ConfigValue::from(&stored)))
    }
}

#[async_trait]
impl fluree_db_api::collect::Spare for RaftNameService {
    async fn spare(
        &self,
        number: u64,
        address: &str,
    ) -> std::result::Result<fluree_db_api::collect::Spared, String> {
        let args = SpareAddress {
            number,
            address: address.to_string(),
        };
        if let Some(forwarding) = &self.forwarding {
            if !self.is_local_leader(forwarding.id).await {
                return self
                    .spare_via_leader(&args, forwarding)
                    .await
                    .map(Into::into);
            }
        }
        self.propose_spare(args)
            .await
            .map(Into::into)
            .map_err(|e| e.to_string())
    }
}

#[async_trait]
impl ConfigPublisher for RaftNameService {
    async fn push_config_fenced(
        &self,
        ledger_id: &str,
        fence: Option<Fence>,
        expected: Option<&ConfigValue>,
        new: &ConfigValue,
    ) -> Result<ConfigCasResult> {
        let push = ConfigPush {
            ledger_id: ledger_id.to_string(),
            fence: fence.map(Fence::as_u64),
            expected: expected.map(StoredConfig::from),
            new: StoredConfig::from(new),
            seen: fluree_db_api::collect::seen(),
        };
        // A member that does not lead sends it to the leader: retention
        // registers a branch from whichever member builds its index.
        let outcome = match &self.forwarding {
            Some(forwarding) if !self.is_local_leader(forwarding.id).await => {
                let body = postcard::to_allocvec(&push)
                    .map_err(|e| NameServiceError::storage(format!("encode ConfigPush: {e}")))?;
                let bytes = self
                    .post_to_leader(APPLY_CONFIG_PUSH_PATH, body, forwarding.request_timeout)
                    .await
                    .map_err(NameServiceError::storage)?
                    .ok_or_else(|| {
                        NameServiceError::storage(format!(
                            "the leader runs a release without {APPLY_CONFIG_PUSH_PATH}"
                        ))
                    })?;
                postcard::from_bytes(&bytes).map_err(|e| {
                    NameServiceError::storage(format!("decode {APPLY_CONFIG_PUSH_PATH}: {e}"))
                })?
            }
            _ => self.apply_config_push(push).await,
        };
        config_push_result(outcome, ledger_id)
    }
}

impl RaftNameService {
    /// Propose a configuration push on this member, the leader.
    async fn apply_config_push(&self, push: ConfigPush) -> ConfigPushOutcome {
        let ConfigPush {
            ledger_id,
            fence,
            expected,
            new,
            seen,
        } = push;
        // Same canonicalize-before-propose contract as `push_status`.
        let built = split_ledger_id(&ledger_id)
            .map_err(NameServiceError::from)
            .and_then(|(name, branch)| {
                fenced_command(
                    &ledger_id,
                    SmCommand::PushConfig(Box::new(ConfigUpdate {
                        ledger_id: format_ledger_id(&name, &branch),
                        expected,
                        new,
                    })),
                    fence.map(Fence::from_u64),
                )
            });
        let cmd = match built {
            Ok(cmd) => cmd,
            Err(NameServiceError::Fenced(_)) => return ConfigPushOutcome::Fenced,
            Err(e) => return ConfigPushOutcome::Failed(e.to_string()),
        };
        // Of what a configuration names, collection condemns only
        // registration chunks, whose updates run in scopes.
        let collecting = self.state.read().await.collect.enabled;
        let cmd = by_writer(collecting, cmd.clone(), seen).unwrap_or(cmd);
        let response = match self.submit_lifecycle(cmd).await {
            Ok(response) => response,
            Err(e) => return ConfigPushOutcome::Failed(e.to_string()),
        };
        if let Some(reason) = erasure_refusal(&response) {
            return ConfigPushOutcome::Lagged(reason);
        }
        if check_fence_response(&response, &ledger_id).is_err() {
            return ConfigPushOutcome::Fenced;
        }
        match response {
            SmResponse::ConfigUpdated => ConfigPushOutcome::Updated,
            SmResponse::ConfigConflict { actual } => ConfigPushOutcome::Conflict(actual),
            other => ConfigPushOutcome::Failed(format!(
                "unexpected Response variant for PushConfig: {other:?}"
            )),
        }
    }
}

/// Path under [`apply_config_push_router`]'s root: a member that does not
/// lead pushes a branch's configuration here, as retention's registration
/// does from whichever member builds the branch's index.
pub const APPLY_CONFIG_PUSH_PATH: &str = "/apply_config_push";

/// A configuration push, as a member that does not lead sends it.
#[derive(Debug, Serialize, Deserialize)]
struct ConfigPush {
    ledger_id: String,
    fence: Option<u64>,
    expected: Option<StoredConfig>,
    new: StoredConfig,
    /// The collection intents the writer had loaded when its scope began.
    seen: Option<u64>,
}

/// How the leader answered a [`ConfigPush`].
#[derive(Debug, Serialize, Deserialize)]
enum ConfigPushOutcome {
    Updated,
    Conflict(Option<StoredConfig>),
    Fenced,
    Lagged(String),
    Failed(String),
}

fn config_push_result(outcome: ConfigPushOutcome, ledger_id: &str) -> Result<ConfigCasResult> {
    match outcome {
        ConfigPushOutcome::Updated => Ok(ConfigCasResult::Updated),
        ConfigPushOutcome::Conflict(actual) => Ok(ConfigCasResult::Conflict {
            actual: actual.as_ref().map(ConfigValue::from),
        }),
        ConfigPushOutcome::Fenced => Err(NameServiceError::fenced(ledger_id)),
        ConfigPushOutcome::Lagged(reason) => Err(NameServiceError::apply_lagged(reason)),
        ConfigPushOutcome::Failed(message) => Err(NameServiceError::storage(message)),
    }
}

/// Axum router for [`APPLY_CONFIG_PUSH_PATH`], mounted beside
/// `apply_index_head` with the same intra-cluster trust posture.
pub fn apply_config_push_router(
    ns: Arc<RaftNameService>,
    network_config: &crate::raft::network::NetworkConfig,
) -> Router {
    Router::new()
        .route(
            APPLY_CONFIG_PUSH_PATH,
            post(handle_apply_config_push).layer(DefaultBodyLimit::max(
                network_config.apply_queue_poison_max_body_bytes,
            )),
        )
        .with_state(ns)
}

async fn handle_apply_config_push(
    State(ns): State<Arc<RaftNameService>>,
    body: axum::body::Bytes,
) -> Response {
    let push: ConfigPush = match postcard::from_bytes(&body) {
        Ok(push) => push,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                format!("postcard decode error on ConfigPush: {e}"),
            )
                .into_response();
        }
    };
    let outcome = ns.apply_config_push(push).await;
    match postcard::to_allocvec(&outcome) {
        Ok(bytes) => (
            StatusCode::OK,
            [(reqwest::header::CONTENT_TYPE, POSTCARD_MIME)],
            bytes,
        )
            .into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

fn heads_from_stored(
    stored: Option<&crate::raft::state_machine::StoredReasoningIndexes>,
) -> Result<fluree_db_nameservice::ReasoningIndexes> {
    match stored {
        Some(stored) if !stored.json.is_empty() => serde_json::from_str(&stored.json)
            .map_err(|e| NameServiceError::storage(format!("reasoning-indexes document: {e}"))),
        _ => Ok(fluree_db_nameservice::ReasoningIndexes::default()),
    }
}

#[async_trait]
impl fluree_db_nameservice::ReasoningIndexesLookup for RaftNameService {
    async fn get_reasoning_indexes(
        &self,
        ledger_id: &str,
    ) -> Result<Option<fluree_db_nameservice::ReasoningIndexes>> {
        let (name, branch) = split_ledger_id(ledger_id)?;
        let canonical = format_ledger_id(&name, &branch);
        let state = self.state.read().await;
        let branch_registered = state
            .ledgers
            .get(&name)
            .is_some_and(|l| l.branches.iter().any(|b| b == &branch));
        if !branch_registered {
            return Ok(None);
        }
        heads_from_stored(state.reasoning_indexes.get(&canonical)).map(Some)
    }
}

#[async_trait]
impl fluree_db_nameservice::ReasoningIndexesPublisher for RaftNameService {
    async fn push_reasoning_indexes_fenced(
        &self,
        ledger_id: &str,
        fence: Option<Fence>,
        expected_v: i64,
        new: &fluree_db_nameservice::ReasoningIndexes,
    ) -> Result<fluree_db_nameservice::ReasoningIndexesCasResult> {
        use fluree_db_nameservice::ReasoningIndexesCasResult;
        let (name, branch) = split_ledger_id(ledger_id)?;
        let json = serde_json::to_string(new)
            .map_err(|e| NameServiceError::storage(format!("reasoning-indexes document: {e}")))?;
        let cmd = fenced_command(
            ledger_id,
            SmCommand::PushReasoningIndexes {
                ledger_id: format_ledger_id(&name, &branch),
                expected_v,
                new: crate::raft::state_machine::StoredReasoningIndexes { v: new.v, json },
            },
            fence,
        )?;
        let response = self.submit_lifecycle(cmd).await?;
        check_fence_response(&response, ledger_id)?;
        match response {
            SmResponse::ReasoningIndexesUpdated => Ok(ReasoningIndexesCasResult::Updated),
            SmResponse::ReasoningIndexesConflict { actual } => {
                Ok(ReasoningIndexesCasResult::Conflict {
                    actual: match actual {
                        Some(stored) => Some(heads_from_stored(Some(&stored))?),
                        None => None,
                    },
                })
            }
            other => Err(NameServiceError::storage(format!(
                "unexpected Response variant for PushReasoningIndexes: {other:?}"
            ))),
        }
    }

    fn max_reasoning_indexes_bytes(&self) -> Option<usize> {
        None
    }
}

#[cfg(test)]
mod tests {
    //! Two test surfaces here:
    //!
    //! - **Pure helpers** ([`build_advance_index_command`],
    //!   [`map_advance_index_response`]) — synchronous, no Raft, no
    //!   state. Verify the command construction and outcome mapping
    //!   the publisher side of `IndexPublisher` translates through.
    //! - **`NameServiceLookup` impl** — drive `SharedState`
    //!   directly via the state-machine's `apply` function, then
    //!   exercise `lookup` / `get_ref` / `all_records`. Each test
    //!   needs a `RaftNameService`, which now requires an
    //!   `Arc<Raft<TypeConfig>>`. We bootstrap a stub Raft once
    //!   per test via [`stub_raft`]; the publish-time roundtrip
    //!   through a live Raft cluster lives in
    //!   `tests/single_node_round_trip.rs`.

    use super::*;
    use crate::raft::state_machine::{
        Command, NameServiceState, NewIndexHead, NewLedger, RefEntry, Response,
    };
    use crate::raft::{ClusterNode, NodeId};
    use fluree_db_api::{ContentId, ContentKind};
    use openraft::error::{InstallSnapshotError, RPCError, RaftError};
    use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
    use openraft::raft::{
        AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest,
        InstallSnapshotResponse, VoteRequest, VoteResponse,
    };
    use openraft::Config;
    use std::sync::Arc;
    use tokio::sync::RwLock;

    fn cid(seed: u8) -> ContentId {
        ContentId::new(ContentKind::Commit, &[seed])
    }

    /// A source is presented even at generation 0: the state machine
    /// checks only what is listed besides the written branch. A write from
    /// views no erasure has reached goes unwrapped.
    #[test]
    fn a_write_built_from_a_source_always_presents_it() {
        let command = || Command::ReleaseContent { id: cid(1) };
        let plain = at_basis(command(), "test/db:main", &WriteBasis::default()).unwrap();
        assert!(matches!(plain, Command::ReleaseContent { .. }), "{plain:?}");
        let basis = WriteBasis {
            source: Some(("test/db:dev".into(), 0)),
            ..WriteBasis::default()
        };
        match at_basis(command(), "test/db:main", &basis).unwrap() {
            Command::AtGeneration { generations, .. } => {
                assert_eq!(generations, [(RefKey::new("test/db", "dev"), 0)]);
            }
            other => panic!("expected AtGeneration, got {other:?}"),
        }
    }

    /// State a test owns and drives directly.
    ///
    /// Production state is written only by `apply`, so the code under
    /// test receives the read-only [`view`] of this rather than the
    /// handle itself — a scenario is set up by owning the other half,
    /// not by widening what consumers can do.
    fn fresh_state() -> Arc<RwLock<NameServiceState>> {
        Arc::new(RwLock::new(NameServiceState::default()))
    }

    /// The read-only view of a test's state, as a consumer sees it.
    fn view(state: &Arc<RwLock<NameServiceState>>) -> SharedState {
        SharedState::view_of(Arc::clone(state))
    }

    async fn apply_cmd(
        state: &Arc<RwLock<NameServiceState>>,
        cmd: Command,
        index: u64,
    ) -> Response {
        let mut guard = state.write().await;
        crate::raft::state_machine::apply(&mut guard, cmd, index)
    }

    /// Bind every branch `ledger_name` has registered, as the migration
    /// binds a ledger from before name bindings, so reads see them.
    async fn bind(state: &Arc<RwLock<NameServiceState>>, ledger_name: &str) {
        let branches = state
            .read()
            .await
            .ledgers
            .get(ledger_name)
            .map(|l| l.branches.clone())
            .unwrap_or_default();
        let mut listings = Vec::new();
        for (i, branch) in branches.iter().enumerate() {
            let fence = 100 + i as u64;
            apply_cmd(
                state,
                Command::AdoptBranch {
                    key: RefKey::new(ledger_name, branch),
                    fence,
                },
                900,
            )
            .await;
            listings.push(fluree_db_nameservice::BranchFence::new(
                branch,
                Fence::from_u64(fence),
            ));
        }
        let binding = NameBinding {
            extra: fluree_db_nameservice::ExtraFields::new(),
            instance: fluree_db_nameservice::lifecycle::legacy_instance(ledger_name),
            root: fluree_db_core::StorageRoot::legacy(
                &fluree_db_core::LedgerName::parse(ledger_name).unwrap(),
            ),
            root_branch: "main".into(),
            state: fluree_db_nameservice::BindingState::Active,
            branches: listings,
        };
        apply_cmd(
            state,
            Command::CasBinding {
                name: ledger_name.into(),
                expected: None,
                json: Some(serde_json::to_string(&binding).unwrap()),
            },
            901,
        )
        .await;
    }

    /// Slim init command: registers `(ledger_id, branch)` on the
    /// state machine. Leaves the branch unborn — the caller follows
    /// with `AdvanceRef(expected_prev=None, …)` to seed the head.
    fn init_cmd(ledger_id: &str, branch: &str) -> Command {
        Command::CreateLedger(NewLedger {
            ledger_id: ledger_id.into(),
            branch: branch.into(),
            created_at_millis: 1_000,
        })
    }

    /// Network-factory stub. `RaftNameService` tests in this module
    /// only exercise the read paths and the pure publisher helpers
    /// — the constructed `Raft` is never asked to make outbound RPC
    /// calls. If openraft ever does invoke one of these in a unit
    /// test, that's a real bug to investigate and a panic surfaces
    /// it louder than a quiet stub.
    struct StubFactory;
    struct StubNetwork;

    impl RaftNetworkFactory<crate::raft::TypeConfig> for StubFactory {
        type Network = StubNetwork;

        async fn new_client(&mut self, _target: NodeId, _node: &ClusterNode) -> Self::Network {
            StubNetwork
        }
    }

    impl RaftNetwork<crate::raft::TypeConfig> for StubNetwork {
        async fn append_entries(
            &mut self,
            _rpc: AppendEntriesRequest<crate::raft::TypeConfig>,
            _option: RPCOption,
        ) -> std::result::Result<
            AppendEntriesResponse<NodeId>,
            RPCError<NodeId, ClusterNode, RaftError<NodeId>>,
        > {
            panic!("unit-test Raft should not invoke append_entries");
        }

        async fn install_snapshot(
            &mut self,
            _rpc: InstallSnapshotRequest<crate::raft::TypeConfig>,
            _option: RPCOption,
        ) -> std::result::Result<
            InstallSnapshotResponse<NodeId>,
            RPCError<NodeId, ClusterNode, RaftError<NodeId, InstallSnapshotError>>,
        > {
            panic!("unit-test Raft should not invoke install_snapshot");
        }

        async fn vote(
            &mut self,
            _rpc: VoteRequest<NodeId>,
            _option: RPCOption,
        ) -> std::result::Result<
            VoteResponse<NodeId>,
            RPCError<NodeId, ClusterNode, RaftError<NodeId>>,
        > {
            panic!("unit-test Raft should not invoke vote");
        }
    }

    /// Build an idle `Raft` handle for read-side tests. The
    /// returned handle is never initialized into a cluster — the
    /// tests only exercise the data path that reads `SharedState`,
    /// not the openraft consensus loop.
    async fn stub_raft() -> Arc<Raft<crate::raft::TypeConfig>> {
        use crate::raft::log_adapter::LogAdapter;
        use crate::raft::state_machine_adapter::{NameServiceObserver, StateMachineAdapter};
        use crate::raft::storage::memory::MemoryRaftStorage;

        let storage = Arc::new(MemoryRaftStorage::new());
        let log = LogAdapter::new(Arc::clone(&storage));
        let sm = StateMachineAdapter::new(Arc::clone(&storage), NameServiceObserver::new());
        let config = Arc::new(Config::default().validate().expect("config validates"));
        Arc::new(
            Raft::new(1, config, StubFactory, log, sm)
                .await
                .expect("stub raft constructs"),
        )
    }

    // ----------------------------------------------------------------
    // Pure publish-helper tests
    // ----------------------------------------------------------------

    /// Before the cluster collects, no write is wrapped, scoped or not: a
    /// member a release behind could not decode the wrapper. Once it does,
    /// a scoped write is, and one in no scope is refused.
    #[test]
    fn writes_carry_their_fence_only_once_the_cluster_collects() {
        let release = || SmCommand::ReleaseContent {
            id: ContentId::new(ContentKind::Commit, b"c"),
        };
        for seen in [None, Some(3)] {
            assert!(matches!(
                by_writer(false, release(), seen),
                Some(SmCommand::ReleaseContent { .. })
            ));
        }
        assert!(matches!(
            by_writer(true, release(), Some(3)),
            Some(SmCommand::Seen { seen: 3, .. })
        ));
        assert!(by_writer(true, release(), None).is_none());
    }

    #[test]
    fn build_advance_index_command_splits_ledger_id_into_name_and_branch() {
        let cmd = build_advance_index_command("test/db:main", 7, &cid(42)).expect("build");
        let SmCommand::AdvanceIndexHead(args) = cmd else {
            panic!("expected AdvanceIndexHead");
        };
        assert_eq!(args.ledger_id, "test/db");
        assert_eq!(args.branch, "main");
        assert_eq!(args.new_index_head, cid(42));
        assert_eq!(args.t, 7);
        assert!(args.applied_at_millis > 0);
    }

    #[test]
    fn build_advance_index_command_defaults_branch_when_omitted() {
        let cmd = build_advance_index_command("test/db", 7, &cid(42)).expect("build");
        let SmCommand::AdvanceIndexHead(args) = cmd else {
            panic!("expected AdvanceIndexHead");
        };
        assert_eq!(args.ledger_id, "test/db");
        assert_eq!(args.branch, "main");
    }

    #[test]
    fn build_advance_index_command_rejects_empty_ledger_id() {
        assert!(build_advance_index_command("", 7, &cid(42)).is_err());
    }

    #[test]
    fn map_advance_index_response_advanced_is_ok() {
        let r = map_advance_index_response(SmResponse::IndexAdvanced {
            index_t: 5,
            index_head: cid(1),
        });
        assert!(r.is_ok());
    }

    #[test]
    fn map_advance_index_response_stale_is_ok() {
        let r = map_advance_index_response(SmResponse::IndexStale { current_t: 9 });
        assert!(r.is_ok());
    }

    #[test]
    fn map_advance_index_response_ahead_is_err_with_both_t_values_in_message() {
        let r = map_advance_index_response(SmResponse::IndexAhead {
            commit_t: 3,
            proposed_t: 9,
        });
        let msg = r.expect_err("ahead is error").to_string();
        assert!(msg.contains("commit_t=3"), "got: {msg}");
        assert!(msg.contains("index_t=9"), "got: {msg}");
    }

    #[test]
    fn map_advance_index_response_ledger_not_found_is_err() {
        let r = map_advance_index_response(SmResponse::LedgerNotFound {
            ledger_id: "gone/db".into(),
        });
        let msg = r.expect_err("ledger not found is error").to_string();
        assert!(msg.contains("gone/db"), "got: {msg}");
    }

    #[test]
    fn map_advance_index_response_unexpected_variant_is_err() {
        // `NoOp` can't be the state-machine reply to AdvanceIndexHead,
        // but if it ever were, the publisher should surface rather
        // than swallow.
        assert!(map_advance_index_response(SmResponse::NoOp).is_err());
    }

    // ----------------------------------------------------------------
    // build_apply_head_command + map_apply_head_response
    // ----------------------------------------------------------------

    fn install_queue_front(state: &mut NameServiceState, ledger_id: &str, queue_id: u64) {
        use crate::raft::state_machine::{BodyKind, QueueEntry};
        use std::collections::VecDeque;
        let (ledger_name, branch) = split_ledger_id(ledger_id).expect("test ledger_id parses");
        let mut queue = VecDeque::new();
        queue.push_back(QueueEntry {
            queue_id,
            enqueued_index: 1,
            enqueued_at_millis: 1_000,
            idempotency: None,
            request_cid: cid(0),
            body_cid: cid(0),
            body_kind: BodyKind::JsonLdInsert,
        });
        state
            .queues
            .insert(RefKey::new(&ledger_name, &branch), queue);
    }

    #[test]
    fn build_apply_head_command_samples_queue_front_queue_id() {
        let mut state = NameServiceState::default();
        install_queue_front(&mut state, "test/db:main", 42);

        let cmd =
            build_apply_head_command(&state, "test/db:main", 7, &cid(99), None).expect("build");
        let SmCommand::ApplyHead(args) = cmd else {
            panic!("expected ApplyHead");
        };
        assert_eq!(args.ledger_id, "test/db");
        assert_eq!(args.branch, "main");
        assert_eq!(args.queue_id, 42);
        assert_eq!(args.commit_id, cid(99));
        assert_eq!(args.commit_t, 7);
        assert!(args.applied_at_millis > 0);
    }

    #[test]
    fn build_apply_head_command_uses_stash_queue_id_when_it_disagrees_with_queue_front() {
        // The worker stashed under queue_id=42, then between stash
        // and publish the local queue front shifted (admin clear +
        // new enqueue from a fast transactor, leader-failover race,
        // etc.) so the local front now reports queue_id=99. Without
        // the stash-driven lookup, the publish would build an
        // ApplyHead carrying (queue_id=99, commit_id=<body of 42>)
        // — a silent attribution corruption. With the lookup, the
        // queue_id is sourced from the worker's stash and matches
        // the commit_id the worker produced.
        use crate::raft::staged_receipt::{AppliedReceipt, StagedReceiptMap, TransactApplied};
        let stash = StagedReceiptMap::new();
        stash.stash(
            42,
            RefKey::new("test/db", "main"),
            AppliedReceipt::Transact(TransactApplied {
                commit_id: cid(99),
                commit_t: 7,
                flake_count: 0,
                tally: None,
            }),
        );

        let mut state = NameServiceState::default();
        install_queue_front(&mut state, "test/db:main", 99);

        let cmd = build_apply_head_command(&state, "test/db:main", 7, &cid(99), Some(&stash))
            .expect("build");
        let SmCommand::ApplyHead(args) = cmd else {
            panic!("expected ApplyHead");
        };
        assert_eq!(
            args.queue_id, 42,
            "queue_id must come from the worker's stash entry, not the (possibly shifted) local queue front"
        );
        assert_eq!(args.commit_id, cid(99));
    }

    #[test]
    fn build_apply_head_command_falls_back_to_queue_front_when_stash_empty() {
        // Stash is empty (no stash provided, or admin-drained). The
        // pre-fix peek path stays in place as a degraded fallback —
        // the state machine still validates queue_id against the
        // actual front and returns QueueDesync if it doesn't match.
        use crate::raft::staged_receipt::StagedReceiptMap;
        let stash = StagedReceiptMap::new();
        let mut state = NameServiceState::default();
        install_queue_front(&mut state, "test/db:main", 42);

        let cmd = build_apply_head_command(&state, "test/db:main", 7, &cid(99), Some(&stash))
            .expect("build");
        let SmCommand::ApplyHead(args) = cmd else {
            panic!("expected ApplyHead");
        };
        assert_eq!(args.queue_id, 42);
    }

    #[test]
    fn build_apply_head_command_errors_when_queue_empty() {
        // The state machine guarantees that worker calls to
        // publish_commit happen only when a queue entry exists; an
        // empty queue means somebody routed a stage through here
        // without enqueueing first, which is a bug worth surfacing.
        let state = NameServiceState::default();
        let err = build_apply_head_command(&state, "test/db:main", 7, &cid(99), None)
            .expect_err("expected empty-queue error");
        assert!(err.to_string().contains("queue is empty"), "got: {err}");
    }

    #[test]
    fn build_apply_head_command_rejects_invalid_ledger_id() {
        let state = NameServiceState::default();
        assert!(build_apply_head_command(&state, "", 7, &cid(99), None).is_err());
    }

    #[test]
    fn map_apply_head_response_head_applied_is_ok() {
        let r = map_apply_head_response(SmResponse::HeadApplied {
            ledger_id: "test/db:main".into(),
            commit_id: cid(1),
            commit_t: 1,
            released_envelope: None,
        });
        assert!(r.is_ok());
    }

    #[test]
    fn map_apply_head_response_wrong_front_surfaces_actual_queue_id() {
        let r = map_apply_head_response(SmResponse::QueueDesync {
            ledger_id: "test/db:main".into(),
            requested_queue_id: 7,
            reason: DesyncReason::WrongFront {
                actual_queue_id: 12,
            },
        });
        let msg = r.expect_err("desync is error").to_string();
        assert!(msg.contains("queue_id=7"), "got: {msg}");
        assert!(msg.contains("12"), "got: {msg}");
    }

    #[test]
    fn map_apply_head_response_queue_desync_is_apply_stale_not_storage() {
        // The follower-forward path classifies QueueDesync as
        // ApplyStale, which the worker maps to WorkerError::Stale
        // (drop install, advance). Before this fix the leader-local
        // path mapped the same SM signal to Storage, which the
        // worker treated as a transport hiccup (WorkerError::Raft,
        // backoff+retry). Leader-owned workers hitting a clear- or
        // race-induced QueueDesync would loop on a condition that
        // can't recover from re-proposing the same commit.
        let r = map_apply_head_response(SmResponse::QueueDesync {
            ledger_id: "test/db:main".into(),
            requested_queue_id: 7,
            reason: DesyncReason::WrongFront {
                actual_queue_id: 12,
            },
        });
        let err = r.expect_err("desync is error");
        assert!(
            matches!(err, NameServiceError::ApplyStale(_)),
            "expected ApplyStale (drop-and-advance), got {err:?}"
        );
    }

    #[test]
    fn map_apply_head_response_head_not_monotonic_is_apply_lagged() {
        // HeadNotMonotonic leaves the entry at the queue front —
        // the worker must refresh and re-stage, not drop the work.
        // Flattening it into ApplyStale (drop-and-advance) made the
        // worker mark the entry committed and skip it forever,
        // permanently stalling the branch queue.
        let r = map_apply_head_response(SmResponse::QueueDesync {
            ledger_id: "test/db:main".into(),
            requested_queue_id: 7,
            reason: DesyncReason::HeadNotMonotonic {
                current_t: 5,
                proposed_t: 3,
            },
        });
        let err = r.expect_err("desync is error");
        assert!(
            matches!(err, NameServiceError::ApplyLagged(_)),
            "expected ApplyLagged (refresh-and-re-stage), got {err:?}"
        );
    }

    #[test]
    fn map_apply_head_response_queue_cleared_surfaces_clear_reason() {
        use crate::raft::state_machine::ClearReason;
        let r = map_apply_head_response(SmResponse::QueueDesync {
            ledger_id: "test/db:main".into(),
            requested_queue_id: 7,
            reason: DesyncReason::QueueCleared {
                reason: ClearReason::BranchDropped,
            },
        });
        let msg = r.expect_err("desync is error").to_string();
        assert!(msg.contains("BranchDropped"), "got: {msg}");
    }

    #[test]
    fn map_apply_head_response_invariant_violated_surfaces_description() {
        let r = map_apply_head_response(SmResponse::QueueDesync {
            ledger_id: "test/db:main".into(),
            requested_queue_id: 0,
            reason: DesyncReason::InvariantViolated {
                description: "queue missing".into(),
            },
        });
        let msg = r.expect_err("desync is error").to_string();
        assert!(msg.contains("queue missing"), "got: {msg}");
    }

    #[test]
    fn map_apply_head_response_ledger_not_found_is_err() {
        let r = map_apply_head_response(SmResponse::LedgerNotFound {
            ledger_id: "gone/db".into(),
        });
        let msg = r.expect_err("not-found is error").to_string();
        assert!(msg.contains("gone/db"), "got: {msg}");
    }

    #[test]
    fn map_apply_head_response_ledger_retracted_is_retracted_err() {
        // The leader-local apply path returns `LedgerRetracted`
        // as a defense-in-depth catch for a retracted-but-not-
        // drained branch. The mapping has to surface it as a
        // distinct error so the worker can drop the install
        // instead of treating it as a generic storage/raft error
        // and looping forever.
        let r = map_apply_head_response(SmResponse::LedgerRetracted {
            ledger_id: "tombstone/db".into(),
        });
        let err = r.expect_err("retracted is error");
        match err {
            NameServiceError::Retracted(id) => assert_eq!(id, "tombstone/db"),
            other => panic!("expected Retracted, got {other:?}"),
        }
    }

    #[test]
    fn map_apply_head_response_unexpected_variant_is_err() {
        assert!(map_apply_head_response(SmResponse::NoOp).is_err());
    }

    // ----------------------------------------------------------------
    // StagedCommit postcard round-trip
    // ----------------------------------------------------------------

    use crate::raft::staged_receipt::{AppliedReceipt, TransactApplied};
    use fluree_db_api::{PolicyStats, TrackingTally};

    /// Build a [`TrackingTally`] populated with values in every field
    /// of every nested struct. Any `skip_serializing_if` field that
    /// leaks into the wire format will surface as a decode mismatch.
    fn fully_populated_tracking_tally() -> TrackingTally {
        use fluree_db_core::tracking::ReasoningTally;
        use std::collections::HashMap;
        let mut policy = HashMap::new();
        policy.insert(
            "policy:a".to_string(),
            PolicyStats {
                executed: 7,
                allowed: 5,
            },
        );
        TrackingTally {
            time: Some("12.34ms".to_string()),
            fuel: Some(1.5),
            policy: Some(policy),
            // Read-path-only: never set on a transaction tally and deliberately
            // absent from the recorded wire mirror (see `RecordedTally`).
            policy_enforcement: None,
            reasoning: Some(Box::new(ReasoningTally {
                capped: true,
                capped_reason: Some("budget".to_string()),
                derived_facts: Some(42),
                iterations: Some(3),
                duration_ms: 17,
                capped_rules: Vec::new(),
                pending_rules: Vec::new(),
                evaluation_time: None,
                rules_fired: std::collections::BTreeMap::new(),
                rule_set: None,
                rules: Vec::new(),
                rules_source: None,
                data: None,
                index: None,
            })),
            sql: None,
            sql_elided: None,
        }
    }

    fn args_for_round_trip(receipt: AppliedReceipt) -> StagedCommit {
        StagedCommit {
            ref_key: RefKey::new("test/db", "main"),
            queue_id: 9,
            commit_id: cid(1),
            commit_t: 17,
            receipt,
            erasure_generation: 3,
            erasure_source: Some((RefKey::new("test/db", "dev"), 2)),
            seen: Some(5),
        }
    }

    fn assert_args_round_trip(args: StagedCommit) {
        let encoded = wire::StagedCommit::from(args.clone());
        let bytes = postcard::to_allocvec(&encoded).expect("encode");
        let decoded: wire::StagedCommit = postcard::from_bytes(&bytes).expect("decode");
        let round_tripped: StagedCommit = decoded.into();
        assert_eq!(round_tripped.ref_key, args.ref_key);
        assert_eq!(round_tripped.queue_id, args.queue_id);
        assert_eq!(round_tripped.commit_id, args.commit_id);
        assert_eq!(round_tripped.commit_t, args.commit_t);
        // `AppliedReceipt` doesn't derive `PartialEq`, so compare via
        // the wire form (which has all the same fields, by construction).
        let want = wire::AppliedReceipt::from(args.receipt);
        let got = wire::AppliedReceipt::from(round_tripped.receipt);
        // The wire enum doesn't impl `PartialEq` either; round-trip
        // through postcard a second time and compare the bytes.
        let want_bytes = postcard::to_allocvec(&want).expect("encode want");
        let got_bytes = postcard::to_allocvec(&got).expect("encode got");
        assert_eq!(want_bytes, got_bytes);
    }

    #[test]
    fn apply_staged_commit_args_round_trips_transact_with_fully_populated_tally() {
        let receipt = AppliedReceipt::Transact(TransactApplied {
            commit_id: cid(2),
            commit_t: 17,
            flake_count: 99,
            tally: Some(fully_populated_tracking_tally()),
        });
        assert_args_round_trip(args_for_round_trip(receipt));
    }

    #[test]
    fn apply_staged_commit_args_round_trips_transact_with_none_tally() {
        // The previous case proves all-fields-populated survives.
        // This one proves the None-everywhere case survives too — i.e.
        // the wire codec also handles the all-skips-fire branch that
        // exposes the bug most directly.
        let receipt = AppliedReceipt::Transact(TransactApplied {
            commit_id: cid(2),
            commit_t: 17,
            flake_count: 99,
            tally: None,
        });
        assert_args_round_trip(args_for_round_trip(receipt));
    }

    #[test]
    fn apply_staged_commit_args_round_trips_transact_with_partial_tally() {
        // Mixed-presence ReasoningTally is the canonical
        // `skip_serializing_if` shape — every other field present,
        // `capped_reason` None — that quietly corrupted the wire on
        // the old codec.
        use fluree_db_core::tracking::ReasoningTally;
        let tally = TrackingTally {
            time: None,
            fuel: Some(1.0),
            policy: None,
            policy_enforcement: None,
            reasoning: Some(Box::new(ReasoningTally {
                capped: false,
                capped_reason: None,
                derived_facts: Some(10),
                iterations: Some(1),
                duration_ms: 5,
                capped_rules: Vec::new(),
                pending_rules: Vec::new(),
                evaluation_time: None,
                rules_fired: std::collections::BTreeMap::new(),
                rule_set: None,
                rules: Vec::new(),
                rules_source: None,
                data: None,
                index: None,
            })),
            sql: None,
            sql_elided: None,
        };
        let receipt = AppliedReceipt::Transact(TransactApplied {
            commit_id: cid(2),
            commit_t: 17,
            flake_count: 1,
            tally: Some(tally),
        });
        assert_args_round_trip(args_for_round_trip(receipt));
    }

    #[test]
    fn apply_staged_commit_args_round_trips_minimal_receipt() {
        // The fallback variant the adapter resolves with when no
        // typed receipt is stashed. Plain `commit_id` + `commit_t`,
        // no nested skip-fielded types — establishes the baseline.
        let receipt = AppliedReceipt::Minimal {
            commit_id: cid(2),
            commit_t: 17,
        };
        assert_args_round_trip(args_for_round_trip(receipt));
    }

    // ----------------------------------------------------------------
    // classify_apply_staged_commit_outcome
    // ----------------------------------------------------------------
    //
    // The leader-forwarded apply_staged_commit response used to
    // flatten every error variant into `NameServiceError::Storage`,
    // which the worker's outer loop treats as transient. Terminal
    // failures (a vanished ledger, a state-machine invariant
    // violation) would then loop forever, head-of-line-blocking the
    // branch's queue. Each test below pins one variant to the
    // specific `NameServiceError` shape the worker pattern-matches
    // on to decide retry vs poison.

    #[test]
    fn classify_outcome_applied_is_ok() {
        let r = classify_apply_staged_commit_outcome(
            Ok(ApplyStagedCommitResponse::Applied { commit_t: 9 }),
            7,
        );
        assert!(r.is_ok());
    }

    #[test]
    fn classify_outcome_stale_with_advanced_front_is_apply_stale() {
        // The `Stale` shape means our queue_id is no longer at the
        // front and never will be — a racing worker popped it, or
        // an admin clear wiped the queue. Map to `ApplyStale` so
        // the worker drops the local install and lets the run loop
        // pick up the new front, instead of retrying forever
        // against a queue front that won't match.
        let r = classify_apply_staged_commit_outcome(
            Ok(ApplyStagedCommitResponse::Stale {
                current_front_queue_id: Some(8),
            }),
            7,
        );
        let err = r.expect_err("stale must be Err");
        assert!(
            matches!(err, NameServiceError::ApplyStale(_)),
            "expected ApplyStale, got {err:?}"
        );
        assert!(err.to_string().contains("queue_id 7"));
        assert!(err.to_string().contains("Some(8)"));
    }

    #[test]
    fn classify_outcome_lagged_is_apply_lagged() {
        // The `Lagged` shape means our queue_id is STILL at the
        // front — the leader's state machine pushed the entry back
        // because our staged commit_t didn't advance the replicated
        // head. Map to `ApplyLagged` so the worker refreshes its
        // local view and re-stages the same entry, instead of the
        // drop-and-advance recovery `ApplyStale` triggers (which
        // would skip the still-queued entry forever).
        let r = classify_apply_staged_commit_outcome(
            Ok(ApplyStagedCommitResponse::Lagged {
                current_t: 5,
                proposed_t: 3,
            }),
            7,
        );
        let err = r.expect_err("lagged must be Err");
        assert!(
            matches!(err, NameServiceError::ApplyLagged(_)),
            "expected ApplyLagged, got {err:?}"
        );
        assert!(err.to_string().contains("queue_id 7"));
        assert!(err.to_string().contains("commit_t 3"));
    }

    #[test]
    fn classify_outcome_stale_with_empty_queue_is_apply_stale() {
        // Admin-clear case: the queue was wiped between our stage
        // and propose; `current_front_queue_id` is `None`. Same
        // `ApplyStale` classification — the worker drops the
        // install and moves on.
        let r = classify_apply_staged_commit_outcome(
            Ok(ApplyStagedCommitResponse::Stale {
                current_front_queue_id: None,
            }),
            7,
        );
        let err = r.expect_err("stale must be Err");
        assert!(
            matches!(err, NameServiceError::ApplyStale(_)),
            "expected ApplyStale, got {err:?}"
        );
        assert!(err.to_string().contains("None"));
    }

    #[test]
    fn classify_outcome_ledger_not_found_is_terminal_not_found() {
        // `LedgerNotFound` is terminal — the named ledger is gone
        // and no amount of retrying will bring it back. The worker
        // recognizes `NotFound` and routes to a
        // `PoisonReason::LedgerNotFound` instead of looping.
        let r = classify_apply_staged_commit_outcome(
            Err(ApplyStagedCommitError::LedgerNotFound(
                "test/db:main".into(),
            )),
            7,
        );
        let err = r.expect_err("ledger_not_found must be Err");
        match err {
            NameServiceError::NotFound(id) => assert_eq!(id, "test/db:main"),
            other => panic!("expected NotFound, got {other:?}"),
        }
    }

    #[test]
    fn classify_outcome_ledger_retracted_is_terminal_retracted() {
        // The branch was administratively retracted between stage
        // and propose. Map to `Retracted` so the worker poisons
        // with `PoisonReason::BranchRetracted` — without the
        // dedicated arm this previously fell through to
        // `InvariantViolated` and surfaced a benign operator
        // action as a worker-panic poison record.
        let r = classify_apply_staged_commit_outcome(
            Err(ApplyStagedCommitError::LedgerRetracted(
                "test/db:main".into(),
            )),
            7,
        );
        let err = r.expect_err("ledger_retracted must be Err");
        match err {
            NameServiceError::Retracted(id) => assert_eq!(id, "test/db:main"),
            other => panic!("expected Retracted, got {other:?}"),
        }
    }

    #[test]
    fn classify_outcome_already_stashed_is_apply_lagged() {
        // Duplicate ferry under an ownership flap. The in-flight
        // first ferry is NOT guaranteed to land — its leader-side
        // handler can die between stash and propose (TCP reset),
        // leaving the entry undecided. Mapping to ApplyStale
        // (drop-and-advance) made the surviving owner mark the
        // still-queued entry committed and skip it forever;
        // ApplyLagged retries instead, and a landed first ferry
        // simply surfaces as a queue-front race on the retry.
        let r = classify_apply_staged_commit_outcome(
            Err(ApplyStagedCommitError::AlreadyStashed { queue_id: 7 }),
            7,
        );
        let err = r.expect_err("already_stashed must be Err");
        assert!(
            matches!(err, NameServiceError::ApplyLagged(_)),
            "expected ApplyLagged, got {err:?}"
        );
        assert!(err.to_string().contains("queue_id 7"));
    }

    #[test]
    fn classify_outcome_invariant_violated_is_terminal_apply_rejected() {
        // The crux of this comment's fix: an `InvariantViolated`
        // surfacing from the leader's state machine is a deeper
        // bug, not a hiccup. Map it to `ApplyRejected` so the
        // worker poisons the entry instead of spinning forever on
        // a propose that can never succeed.
        let r = classify_apply_staged_commit_outcome(
            Err(ApplyStagedCommitError::InvariantViolated(
                "unexpected Response variant for ApplyHead: NoOp".into(),
            )),
            7,
        );
        let err = r.expect_err("invariant_violated must be Err");
        assert!(
            matches!(err, NameServiceError::ApplyRejected(_)),
            "expected ApplyRejected, got {err:?}"
        );
        assert!(err.to_string().contains("unexpected Response variant"));
    }

    #[test]
    fn classify_outcome_not_leader_is_propose_unresolved() {
        // Mid-flight leader change. The propose may have been
        // accepted before the step-down and can still commit under
        // the new leader — the worker keeps its staged blob and
        // retries once the next round discovers the new leader.
        let r = classify_apply_staged_commit_outcome(
            Err(ApplyStagedCommitError::NotLeader { leader: Some(2) }),
            7,
        );
        let err = r.expect_err("not_leader must be Err");
        assert!(
            matches!(err, NameServiceError::ProposeUnresolved(_)),
            "expected ProposeUnresolved, got {err:?}"
        );
    }

    #[test]
    fn classify_outcome_raft_propose_is_propose_unresolved() {
        // Raft fatal (membership-change error, log fsync stuck,
        // etc.) can strike after the entry was appended, so the
        // outcome is unresolved rather than failed; the worker
        // keeps its staged blob while openraft's retry machinery
        // and the worker's backoff handle recovery.
        let r = classify_apply_staged_commit_outcome(
            Err(ApplyStagedCommitError::RaftPropose(
                "log fsync failed".into(),
            )),
            7,
        );
        let err = r.expect_err("raft_propose must be Err");
        assert!(
            matches!(err, NameServiceError::ProposeUnresolved(_)),
            "expected ProposeUnresolved, got {err:?}"
        );
    }

    #[test]
    fn wire_mirror_stays_in_lockstep_with_in_memory_receipt_graph() {
        // Structural drift sentinel: pins the wire mirror's field set
        // against the in-memory receipt graph and surfaces any silent
        // skew the next time someone touches either side.
        //
        // The construction below uses struct literals with no `..`
        // rest pattern at every level: `TransactApplied`,
        // `TrackingTally`, and `ReasoningTally`. Adding a field to
        // any of these types stops the test from compiling here
        // until the contributor either threads the new field through
        // the wire form or explicitly opts out — and the
        // destructures after the round-trip have the same property
        // for the decoded side, so a field added to the wire mirror
        // alone (e.g. through a `..Default::default()` refactor of
        // the `From` impls that silently drops fields) surfaces as a
        // missing-field destructure error.
        //
        // We also assert each destructured field round-trips by
        // value, so a refactor that compiles but loses data on the
        // wire fails the assertion rather than silently passing.
        use fluree_db_core::tracking::ReasoningTally;
        let original_reasoning = ReasoningTally {
            capped: true,
            capped_reason: Some("budget".to_string()),
            derived_facts: Some(42),
            iterations: Some(3),
            duration_ms: 17,
            capped_rules: vec!["ex:rule".to_string()],
            pending_rules: vec!["ex:later".to_string()],
            evaluation_time: Some("2026-01-01T00:00:00Z".to_string()),
            rules_fired: std::collections::BTreeMap::from([("ex:rule".to_string(), 3)]),
            rule_set: Some("00000000000000ab".to_string()),
            rules: vec![fluree_db_core::tracking::RuleTally {
                id: "ex:rule".to_string(),
                hash: "00000000000000cd".to_string(),
            }],
            rules_source: Some(fluree_db_core::tracking::RulesSourceTally {
                ledger: "rules:main".to_string(),
                graph: "http://example.org/rules".to_string(),
                t: 7,
                commit_id: Some("bafy-test".to_string()),
            }),
            data: Some(fluree_db_core::tracking::ReasoningDataTally {
                ledger: "data:main".to_string(),
                t: 3,
                commit_id: Some("bafy-data".to_string()),
            }),
            index: None,
        };
        let original_tally = TrackingTally {
            time: Some("12.34ms".to_string()),
            fuel: Some(1.5),
            policy: Some({
                let mut m = std::collections::HashMap::new();
                m.insert(
                    "policy:a".to_string(),
                    PolicyStats {
                        executed: 7,
                        allowed: 5,
                    },
                );
                m
            }),
            policy_enforcement: None,
            reasoning: Some(Box::new(original_reasoning)),
            sql: None,
            sql_elided: None,
        };
        let original_transact = TransactApplied {
            commit_id: cid(2),
            commit_t: 17,
            flake_count: 99,
            tally: Some(original_tally.clone()),
        };
        let args = args_for_round_trip(AppliedReceipt::Transact(original_transact.clone()));

        let encoded = wire::StagedCommit::from(args.clone());
        let bytes = postcard::to_allocvec(&encoded).expect("encode");
        let decoded: wire::StagedCommit = postcard::from_bytes(&bytes).expect("decode");
        let round_tripped: StagedCommit = decoded.into();

        let StagedCommit {
            ref_key,
            queue_id,
            commit_id,
            commit_t,
            receipt,
            erasure_generation,
            erasure_source,
            seen,
        } = round_tripped;
        assert_eq!(ref_key, args.ref_key);
        assert_eq!(erasure_generation, args.erasure_generation);
        assert_eq!(erasure_source, args.erasure_source);
        assert_eq!(seen, args.seen);
        assert_eq!(queue_id, args.queue_id);
        assert_eq!(commit_id, args.commit_id);
        assert_eq!(commit_t, args.commit_t);

        let rt_transact = match receipt {
            AppliedReceipt::Transact(t) => t,
            other => panic!("expected Transact, got {other:?}"),
        };
        let TransactApplied {
            commit_id: rt_commit_id,
            commit_t: rt_commit_t,
            flake_count: rt_flake_count,
            tally: rt_tally,
        } = rt_transact;
        assert_eq!(rt_commit_id, original_transact.commit_id);
        assert_eq!(rt_commit_t, original_transact.commit_t);
        assert_eq!(rt_flake_count, original_transact.flake_count);

        let TrackingTally {
            time: rt_time,
            fuel: rt_fuel,
            policy: rt_policy,
            policy_enforcement: rt_policy_enforcement,
            reasoning: rt_reasoning,
            sql: rt_sql,
            sql_elided: rt_sql_elided,
        } = rt_tally.expect("tally Some on round-trip");
        assert_eq!(rt_sql, None);
        assert_eq!(rt_sql_elided, None);
        assert_eq!(rt_time, original_tally.time);
        assert_eq!(rt_fuel, original_tally.fuel);
        assert_eq!(rt_policy, original_tally.policy);
        // Not carried by the recorded mirror: a replicated transaction never
        // has a read-path enforcement record to carry.
        assert_eq!(rt_policy_enforcement, None);

        let ReasoningTally {
            capped: rt_capped,
            capped_reason: rt_capped_reason,
            derived_facts: rt_derived_facts,
            iterations: rt_iterations,
            duration_ms: rt_duration_ms,
            capped_rules: rt_capped_rules,
            pending_rules: rt_pending_rules,
            evaluation_time: rt_evaluation_time,
            rules_fired: rt_rules_fired,
            rule_set: rt_rule_set,
            rules: rt_rules,
            rules_source: rt_rules_source,
            data: rt_data,
            index: rt_index,
        } = *rt_reasoning.expect("reasoning Some on round-trip");
        assert_eq!(rt_index, None);
        // Not carried by the recorded mirror: adding them would change the
        // wire form of records already in the log.
        assert!(rt_capped_rules.is_empty() && rt_pending_rules.is_empty());
        assert_eq!(rt_evaluation_time, None);
        assert!(rt_rules_fired.is_empty());
        assert_eq!(rt_rule_set, None);
        assert!(rt_rules.is_empty());
        assert_eq!(rt_rules_source, None);
        assert_eq!(rt_data, None);
        let original_reasoning = original_tally.reasoning.expect("reasoning populated above");
        assert_eq!(rt_capped, original_reasoning.capped);
        assert_eq!(rt_capped_reason, original_reasoning.capped_reason);
        assert_eq!(rt_derived_facts, original_reasoning.derived_facts);
        assert_eq!(rt_iterations, original_reasoning.iterations);
        assert_eq!(rt_duration_ms, original_reasoning.duration_ms);
    }

    // ----------------------------------------------------------------
    // QueuePoison postcard round-trip
    // ----------------------------------------------------------------

    fn assert_queue_poison_args_round_trip(args: QueuePoison) {
        let bytes = postcard::to_allocvec(&args).expect("encode");
        let decoded: QueuePoison = postcard::from_bytes(&bytes).expect("decode");
        assert_eq!(decoded.ref_key, args.ref_key);
        assert_eq!(decoded.queue_id, args.queue_id);
        assert_eq!(decoded.reason, args.reason);
    }

    #[test]
    fn apply_queue_poison_args_round_trips_staging_failed_variant() {
        // `StagingFailed` is the variant emitted when the worker
        // exhausts its retry budget on a transient hiccup. Carries
        // a payload (error message + final attempt count) that has
        // to survive the wire.
        assert_queue_poison_args_round_trip(QueuePoison {
            ref_key: RefKey::new("test/db", "main"),
            queue_id: 17,
            reason: PoisonReason::StagingFailed {
                error: "CAS read timeout".to_string(),
                attempts: 3,
            },
        });
    }

    #[test]
    fn apply_queue_poison_args_round_trips_body_malformed_variant() {
        // Canonical deterministic poison — the one the original
        // local-`client_write` path would have bounced forever on a
        // follower, the very symptom the leader-forward exists to
        // close.
        assert_queue_poison_args_round_trip(QueuePoison {
            ref_key: RefKey::new("test/db", "main"),
            queue_id: 0,
            reason: PoisonReason::BodyMalformed {
                error: "invalid JSON-LD".to_string(),
            },
        });
    }

    #[test]
    fn apply_queue_poison_args_round_trips_push_cas_failed_variant() {
        // The widest variant payload-wise — two `Option<ContentId>`s
        // wrapped in the struct. Postcard handles `Option<ContentId>`
        // positionally and these fields aren't skip-attribute'd, so
        // the round-trip should preserve all four (Some, Some) /
        // (Some, None) / (None, Some) / (None, None) combinations
        // unchanged. We pick the most representative.
        assert_queue_poison_args_round_trip(QueuePoison {
            ref_key: RefKey::new("test/db", "feature"),
            queue_id: 42,
            reason: PoisonReason::PushCasFailed {
                head_at_worker: Some(cid(2)),
                expected_by_chain: Some(cid(3)),
            },
        });
    }

    #[test]
    fn apply_queue_poison_args_round_trips_worker_panic_variant() {
        // The last-resort variant. Carries an arbitrary string
        // payload; round-trip preserves it byte-for-byte.
        assert_queue_poison_args_round_trip(QueuePoison {
            ref_key: RefKey::new("test/db", "main"),
            queue_id: 5,
            reason: PoisonReason::WorkerPanic {
                message: "future-proofed invariant slip in third-party crate".to_string(),
            },
        });
    }

    // ----------------------------------------------------------------
    // CommitPublisher::publishing_ledger_id
    // ----------------------------------------------------------------

    #[tokio::test]
    async fn publishing_ledger_id_echoes_input() {
        let ns = RaftNameService::new(view(&fresh_state()), stub_raft().await);
        assert_eq!(
            ns.publishing_ledger_id("test/db:main"),
            Some("test/db:main".to_string())
        );
    }

    // ----------------------------------------------------------------
    // NameServiceLookup tests
    // ----------------------------------------------------------------

    /// Direct state mutation that seeds a branch head without going
    /// through the queue. Used by lookup-side tests that need a
    /// populated head but aren't exercising the apply pipeline.
    async fn seed_head(
        state: &Arc<RwLock<NameServiceState>>,
        ledger_id: &str,
        branch: &str,
        head: ContentId,
        t: i64,
    ) {
        let mut guard = state.write().await;
        if let Some(ledger) = guard.ledgers.get_mut(ledger_id) {
            if !ledger.branches.iter().any(|b| b == branch) {
                ledger.branches.push(branch.to_string());
            }
        }
        let ref_key = RefKey::new(ledger_id, branch);
        let (prior_index, prior_source, prior_branches) = guard
            .refs
            .get(&ref_key)
            .map(|r| (r.index.clone(), r.source_branch.clone(), r.branches))
            .unwrap_or_default();
        guard.refs.insert(
            ref_key,
            RefEntry {
                head,
                t,
                last_advanced_at_millis: 2_000,
                last_advanced_index: 1,
                index: prior_index,
                source_branch: prior_source,
                branches: prior_branches,
            },
        );
    }

    /// The stub raft is never initialized, so it has no leader and
    /// `client_write` returns `ForwardToLeader`. With nowhere to send
    /// the head, neither publisher reports success: the background
    /// indexer's waiters would be told an index landed that no record
    /// names, and import and the CLI would report one published.
    #[tokio::test]
    async fn an_index_publish_without_a_leader_is_unresolved() {
        let ns = RaftNameService::new(view(&fresh_state()), stub_raft().await);
        let basis = WriteBasis::fenced(Some(fluree_db_nameservice::Fence::generate()));
        for err in [
            ns.publish_index_fenced("test/db:main", basis.clone(), 1, &cid(1))
                .await,
            ns.publish_index_allow_equal_fenced("test/db:main", basis.clone(), 1, &cid(1))
                .await,
        ]
        .map(|outcome| outcome.expect_err("a not-leader publish must not report success"))
        {
            assert!(
                matches!(err, NameServiceError::ProposeUnresolved(_)),
                "expected ProposeUnresolved, got {err:?}"
            );
        }
    }

    #[test]
    fn index_head_outcomes_keep_their_nameservice_meaning() {
        assert!(index_head_outcome(Ok(())).is_ok());
        let cases = [
            (
                ApplyIndexHeadError::LedgerNotFound("gone/db".into()),
                "NotFound",
            ),
            (
                ApplyIndexHeadError::LedgerRetracted("gone/db:main".into()),
                "Retracted",
            ),
            (
                ApplyIndexHeadError::Rejected("index_t=9 > commit_t=3".into()),
                "Storage",
            ),
            (
                ApplyIndexHeadError::NotLeader { leader: Some(2) },
                "ProposeUnresolved",
            ),
            (
                ApplyIndexHeadError::RaftPropose("fatal".into()),
                "ProposeUnresolved",
            ),
        ];
        for (wire, expected) in cases {
            let err = index_head_outcome(Err(wire)).expect_err("an error stays an error");
            assert!(
                format!("{err:?}").starts_with(expected),
                "expected {expected}, got {err:?}"
            );
        }
    }

    #[test]
    fn an_index_head_publish_round_trips_postcard() {
        let publish = IndexHeadPublish {
            ledger_id: "test/db:main".into(),
            index_t: 7,
            index_id: cid(7),
            rewrite: true,
            ticket: None,
            fence: Some(3),
            erasure_generation: 2,
            source: Some(("test/db:dev".into(), 1)),
        };
        let bytes = postcard::to_allocvec(&publish).unwrap();
        assert_eq!(
            postcard::from_bytes::<IndexHeadPublish>(&bytes).unwrap(),
            publish
        );
        let refused: std::result::Result<(), ApplyIndexHeadError> =
            Err(ApplyIndexHeadError::NotLeader { leader: Some(3) });
        let bytes = postcard::to_allocvec(&refused).unwrap();
        let decoded: std::result::Result<(), ApplyIndexHeadError> =
            postcard::from_bytes(&bytes).unwrap();
        assert!(matches!(
            decoded,
            Err(ApplyIndexHeadError::NotLeader { leader: Some(3) })
        ));
    }

    #[tokio::test]
    async fn lookup_returns_none_when_ledger_missing() {
        let ns = RaftNameService::new(view(&fresh_state()), stub_raft().await);
        assert!(ns.lookup("test/db:main").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn lookup_returns_record_with_head() {
        let state = fresh_state();
        let _ = apply_cmd(&state, init_cmd("test/db", "main"), 1).await;
        seed_head(&state, "test/db", "main", cid(5), 7).await;

        bind(&state, "test/db").await;
        let ns = RaftNameService::new(view(&state), stub_raft().await);
        let record = ns.lookup("test/db:main").await.unwrap().expect("record");
        assert_eq!(record.ledger_id, "test/db:main");
        assert_eq!(record.commit_head_id, Some(cid(5)));
        assert_eq!(record.commit_t, 7);
        assert_eq!(record.index_head_id, None);
    }

    /// Graph sources are stored under canonical `name:branch`; a branchless
    /// lookup must resolve like every other backend's, not miss on raft only.
    #[tokio::test]
    async fn graph_source_lookups_accept_the_branchless_spelling() {
        let state = fresh_state();
        apply_cmd(
            &state,
            Command::PublishGraphSource {
                name: "search".into(),
                branch: "main".into(),
                source_type: GraphSourceType::Bm25,
                config: "{}".into(),
                dependencies: vec![],
            },
            1,
        )
        .await;
        let ns = RaftNameService::new(view(&state), stub_raft().await);
        let record = ns.lookup_graph_source("search").await.unwrap();
        assert_eq!(record.expect("found").graph_source_id, "search:main");
        assert!(matches!(
            ns.lookup_any("search").await.unwrap(),
            NsLookupResult::GraphSource(_)
        ));
    }

    #[tokio::test]
    async fn status_and_config_reads_normalize_ledger_id() {
        // Entries land under the canonical `name:branch` form (what
        // `push_status` / `push_config` propose after
        // canonicalizing); reads with either form must find them.
        // The full push round trip is pinned (currently ignored) in
        // `tests/single_node_round_trip.rs` — the commands aren't
        // postcard-serializable yet.
        let state = fresh_state();
        apply_cmd(&state, init_cmd("test/db", "main"), 1).await;

        let pushed_status = StatusValue::new(2, Default::default());
        let resp = apply_cmd(
            &state,
            Command::PushStatus {
                ledger_id: "test/db:main".into(),
                expected: Some(StoredStatus::initial()),
                new: StoredStatus::from(&pushed_status),
            },
            2,
        )
        .await;
        assert_eq!(resp, Response::StatusUpdated);

        let pushed_config = ConfigValue::new(1, None);
        let resp = apply_cmd(
            &state,
            Command::PushConfig(Box::new(ConfigUpdate {
                ledger_id: "test/db:main".into(),
                expected: Some(StoredConfig::unborn()),
                new: StoredConfig::from(&pushed_config),
            })),
            3,
        )
        .await;
        assert_eq!(resp, Response::ConfigUpdated);

        let ns = RaftNameService::new(view(&state), stub_raft().await);
        assert_eq!(
            ns.get_status("test/db").await.unwrap(),
            Some(pushed_status.clone())
        );
        assert_eq!(
            ns.get_status("test/db:main").await.unwrap(),
            Some(pushed_status)
        );
        assert_eq!(
            ns.get_config("test/db").await.unwrap(),
            Some(pushed_config.clone())
        );
        assert_eq!(
            ns.get_config("test/db:main").await.unwrap(),
            Some(pushed_config)
        );
    }

    #[tokio::test]
    async fn get_ref_returns_head_for_commit_kind() {
        let state = fresh_state();
        apply_cmd(&state, init_cmd("test/db", "main"), 1).await;
        seed_head(&state, "test/db", "main", cid(9), 3).await;

        let ns = RaftNameService::new(view(&state), stub_raft().await);
        let ref_value = ns
            .get_ref("test/db:main", RefKind::CommitHead)
            .await
            .unwrap()
            .expect("ref value");
        assert_eq!(ref_value.id, Some(cid(9)));
        assert_eq!(ref_value.t, 3);

        let index_ref = ns
            .get_ref("test/db:main", RefKind::IndexHead)
            .await
            .unwrap()
            .expect("index ref");
        assert!(index_ref.id.is_none());
        assert_eq!(index_ref.t, 0);
    }

    #[tokio::test]
    async fn heads_matches_get_ref_and_tombstones_unknown() {
        let state = fresh_state();
        apply_cmd(&state, init_cmd("test/db", "main"), 1).await;
        seed_head(&state, "test/db", "main", cid(9), 3).await;

        let ns = RaftNameService::new(view(&state), stub_raft().await);
        let heads = ns.heads("test/db:main").await.unwrap().expect("heads");
        assert_eq!(
            heads.commit,
            RefValue {
                id: Some(cid(9)),
                t: 3
            }
        );
        assert_eq!(heads.index, RefValue { id: None, t: 0 });
        assert!(ns.heads("test/other:main").await.unwrap().is_none());
    }

    /// Convenience for the index-head tests: create a ledger and
    /// seed its commit head + t. Returns the shared state.
    async fn ledger_at_commit(commit_head: u8, commit_t: i64) -> Arc<RwLock<NameServiceState>> {
        let state = fresh_state();
        let _ = apply_cmd(&state, init_cmd("test/db", "main"), 1).await;
        seed_head(&state, "test/db", "main", cid(commit_head), commit_t).await;
        state
    }

    #[tokio::test]
    async fn lookup_returns_index_after_advance_index_head() {
        let state = ledger_at_commit(7, 10).await;
        let _ = apply_cmd(
            &state,
            Command::AdvanceIndexHead(NewIndexHead {
                ledger_id: "test/db".into(),
                branch: "main".into(),
                new_index_head: cid(42),
                t: 10,
                applied_at_millis: 3_000,
            }),
            3,
        )
        .await;

        bind(&state, "test/db").await;
        let ns = RaftNameService::new(view(&state), stub_raft().await);
        let record = ns.lookup("test/db:main").await.unwrap().expect("record");
        assert_eq!(record.commit_head_id, Some(cid(7)));
        assert_eq!(record.commit_t, 10);
        assert_eq!(record.index_head_id, Some(cid(42)));
        assert_eq!(record.index_t, 10);
    }

    #[tokio::test]
    async fn get_ref_returns_index_head_after_advance() {
        let state = ledger_at_commit(7, 10).await;
        let _ = apply_cmd(
            &state,
            Command::AdvanceIndexHead(NewIndexHead {
                ledger_id: "test/db".into(),
                branch: "main".into(),
                new_index_head: cid(42),
                t: 10,
                applied_at_millis: 3_000,
            }),
            3,
        )
        .await;

        let ns = RaftNameService::new(view(&state), stub_raft().await);
        let ref_value = ns
            .get_ref("test/db:main", RefKind::IndexHead)
            .await
            .unwrap()
            .expect("ref value");
        assert_eq!(ref_value.id, Some(cid(42)));
        assert_eq!(ref_value.t, 10);
    }

    #[tokio::test]
    async fn lookup_carries_index_forward_when_commit_advances_again() {
        // Index at t=10, then advance the commit to t=20. The lookup
        // should still report the t=10 index head — the next commit
        // didn't re-index itself, but it also shouldn't drop the
        // pointer to the latest available index.
        let state = ledger_at_commit(7, 10).await;
        let _ = apply_cmd(
            &state,
            Command::AdvanceIndexHead(NewIndexHead {
                ledger_id: "test/db".into(),
                branch: "main".into(),
                new_index_head: cid(42),
                t: 10,
                applied_at_millis: 3_000,
            }),
            3,
        )
        .await;
        seed_head(&state, "test/db", "main", cid(8), 20).await;

        bind(&state, "test/db").await;
        let ns = RaftNameService::new(view(&state), stub_raft().await);
        let record = ns.lookup("test/db:main").await.unwrap().expect("record");
        assert_eq!(record.commit_head_id, Some(cid(8)));
        assert_eq!(record.commit_t, 20);
        // Index pointer unchanged.
        assert_eq!(record.index_head_id, Some(cid(42)));
        assert_eq!(record.index_t, 10);
    }

    #[tokio::test]
    async fn all_records_enumerates_every_branch() {
        let state = fresh_state();
        apply_cmd(&state, init_cmd("a/db", "main"), 1).await;
        seed_head(&state, "a/db", "feat", cid(1), 1).await;

        bind(&state, "a/db").await;
        let ns = RaftNameService::new(view(&state), stub_raft().await);
        let mut ids: Vec<_> = ns
            .all_records()
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.ledger_id)
            .collect();
        ids.sort();
        assert_eq!(ids, vec!["a/db:feat".to_string(), "a/db:main".to_string()]);
    }

    /// A node reports a branch an erasure reached at the generation it has
    /// installed, and holds its history reads until it installs, so a
    /// write from its views is refused and nothing reads with the erasure
    /// missing.
    #[tokio::test]
    async fn records_report_the_generation_this_node_installed() {
        use crate::raft::erasure::ErasureNode;
        use crate::raft::state_machine::{holder_state, ActivateErasure, ErasureCommand};
        use fluree_db_nameservice::BranchRecordStore;

        let state = fresh_state();
        apply_cmd(&state, Command::Erasure(ErasureCommand::Track), 1).await;
        apply_cmd(
            &state,
            Command::CreateLedger(NewLedger {
                ledger_id: "test/db".into(),
                branch: "main".into(),
                created_at_millis: 0,
            }),
            2,
        )
        .await;
        let key = RefKey::new("test/db", "main");
        let (holder, holder_set) = {
            let s = state.read().await;
            (holder_state(&s, &key), s.erasure.holder_set)
        };
        apply_cmd(
            &state,
            Command::Erasure(ErasureCommand::Activate(ActivateErasure {
                manifest: "m".into(),
                holder_set,
                holders: vec![holder],
                applied_at_millis: 0,
            })),
            3,
        )
        .await;

        let node = Arc::new(ErasureNode::new(1, 7));
        let ns = RaftNameService::new(view(&state), stub_raft().await)
            .with_erasure_node(Arc::clone(&node));
        // An unbound record, so read it raw rather than resolved.
        let record = ns.raw_record("test/db:main").await.unwrap().unwrap();
        assert_eq!(record.erasure_generation, 0, "not installed here yet");
        let refused = ns
            .wait_erasures_installed("test/db:main", std::time::Duration::from_millis(50))
            .await;
        assert!(refused.is_err(), "{refused:?}");
        assert!(ns
            .wait_erasures_installed("other/db:main", std::time::Duration::from_millis(50))
            .await
            .is_ok());

        node.mark_installed(1);
        let record = ns.raw_record("test/db:main").await.unwrap().unwrap();
        assert_eq!(record.erasure_generation, 1);
        assert!(ns
            .wait_erasures_installed("test/db:main", std::time::Duration::from_millis(50))
            .await
            .is_ok());
    }

    /// The leader prepares an erasure only once it has installed every
    /// activation it applied; an applied manifest is found by its hash; an
    /// activation is installed everywhere once every voter reported it.
    #[tokio::test]
    async fn the_activator_reads_what_members_installed() {
        use crate::raft::erasure::ErasureNode;
        use crate::raft::state_machine::{
            holder_state, ActivateErasure, ErasureCommand, Incarnation,
        };
        use fluree_db_api::retention::erasure::ErasureActivator;

        let state = fresh_state();
        apply_cmd(&state, Command::Erasure(ErasureCommand::Track), 1).await;
        apply_cmd(
            &state,
            Command::CreateLedger(NewLedger {
                ledger_id: "test/db".into(),
                branch: "main".into(),
                created_at_millis: 0,
            }),
            2,
        )
        .await;
        let (holder, holder_set) = {
            let s = state.read().await;
            (
                holder_state(&s, &RefKey::new("test/db", "main")),
                s.erasure.holder_set,
            )
        };
        apply_cmd(
            &state,
            Command::Erasure(ErasureCommand::Activate(ActivateErasure {
                manifest: "m".into(),
                holder_set,
                holders: vec![holder],
                applied_at_millis: 0,
            })),
            3,
        )
        .await;
        let node = Arc::new(ErasureNode::new(1, 7));
        let ns = RaftNameService::new(view(&state), stub_raft().await)
            .with_erasure_node(Arc::clone(&node));

        assert_eq!(ns.holder_set().await.unwrap(), None, "not installed here");
        node.mark_installed(1);
        assert_eq!(ns.holder_set().await.unwrap(), Some(holder_set));
        assert_eq!(ns.applied("m").await, Some(0));
        assert_eq!(ns.applied("other").await, None);

        state.write().await.configured_voters = [1, 2].into();
        let ready = |node| {
            Command::Erasure(ErasureCommand::Ready {
                through: 1,
                node,
                incarnation: Incarnation {
                    process: node,
                    storage: node,
                },
            })
        };
        apply_cmd(&state, ready(1), 4).await;
        assert!(!ns.installed_everywhere(0).await);
        apply_cmd(&state, ready(2), 5).await;
        assert!(ns.installed_everywhere(0).await);
        assert!(!ns.installed_everywhere(1).await);
    }
}
