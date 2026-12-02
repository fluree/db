//! Per-branch staging tasks that drain [`NameServiceState`] queues
//! into head advances.
//!
//! The state machine appends `QueueEntry` rows to per-branch FIFOs as
//! [`Command::EnqueueCommand`](crate::raft::state_machine::Command::EnqueueCommand)
//! applies. One [`Worker`] runs per active branch on whichever node
//! the rendezvous-hash owner resolves to; each polls its branch's
//! queue front, restages the commit locally, writes the commit blob
//! to shared CAS, and publishes the head advance through
//! [`CommitPublisher::publish_commit_fenced`] — which proposes
//! [`Command::ApplyHead`](crate::raft::state_machine::Command::ApplyHead).
//! The entry pops and the head advances on that apply.
//!
//! [`WorkerSupervisor`] runs at node lifetime on every node. Each
//! tick it computes the desired set (branches in
//! [`NameServiceState::queues`] whose rendezvous owner is this node)
//! and reconciles its running workers to match — spawning new ones,
//! aborting reassigned ones. A cancellation token drives graceful
//! shutdown; the supervisor exits its loop, aborts every per-branch
//! worker, then returns.
//!
//! Scope cuts for v1 (tracked in `docs/design/raft-command-queue.md`):
//! - No retry budget. Any staging failure poisons the entry.
//! - [`BodyKind::Pushed`] handling is deferred; the worker poisons
//!   any pushed entry until that path lands.
//! - Idle branches are not reaped; workers run until ownership
//!   moves or the supervisor shuts down.
//! - Token-bearing fields in [`crate::QueuedRequest::governance`]
//!   travel verbatim; redaction is future work.

use async_trait::async_trait;
use fluree_db_nameservice::WriteBasis;

use crate::local::build_policy_context;
use crate::raft::ownership::owner;
use crate::raft::staged_receipt::{
    AppliedReceipt, MergeApplied, PushApplied, RebaseApplied, RevertApplied, StagedReceiptMap,
    StashGuard, TransactApplied,
};
use crate::raft::state_machine::{BodyKind, PoisonReason, QueueEntry, RefKey};
use crate::raft::state_machine_adapter::SharedState;
use crate::raft::{NodeId, TypeConfig};
use crate::{
    QueuedMerge, QueuedPush, QueuedPushWithMerges, QueuedRebase, QueuedRequest, QueuedRevert,
    QueuedTransact, SubmissionError, TransactionBody,
};
use fluree_db_api::{
    ApiError, Base64Bytes, Fluree, PushCommitsRequest, RefreshOpts, StagedMerge, StagedPush,
    StagedRebase, StagedRevert,
};
use fluree_db_core::task::panic_message;
use fluree_db_core::{ContentId, StorageNamespace};
use fluree_db_ledger::IndexConfig;
use fluree_db_nameservice::{CommitPublisher, NameServiceError};
use futures::FutureExt;
use openraft::Raft;
use std::collections::{HashMap, HashSet};
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, warn};

/// [`Worker`] poll interval while its local state has yet to apply the
/// pop of the entry it just published.
const POLL_INTERVAL: Duration = Duration::from_millis(50);

/// [`WorkerSupervisor`] scan interval for branches in
/// [`NameServiceState::queues`] without a running worker. Bounds
/// the time-to-spawn for a freshly-seen branch.
const SUPERVISOR_POLL_INTERVAL: Duration = Duration::from_millis(250);

/// [`Worker`] backoff after a Raft propose failure before the next
/// retry.
const RAFT_BACKOFF: Duration = Duration::from_millis(250);

/// How long a [`Worker`] runs with no queue for its branch before it
/// returns. It returns between entries, never mid-publish; the
/// supervisor spawns another once the branch queues again.
const IDLE_EXIT: Duration = Duration::from_secs(30);
/// How long [`Worker::index_once_applied`] waits for this member to apply
/// a commit at the staged `t`.
const APPLY_WAIT_BEFORE_INDEXING: Duration = Duration::from_secs(5);

/// Max staging attempts before [`process_entry`] gives up and
/// proposes a poison. Transient failures and policy denials are retried
/// after refresh; other staging failures are poisoned immediately.
const MAX_STAGE_ATTEMPTS: u32 = 3;

/// First-attempt backoff between staging retries; doubles per
/// subsequent attempt. With [`MAX_STAGE_ATTEMPTS`] = 3, the worst-
/// case wait before poisoning is `100 + 200 = 300ms`.
const STAGE_RETRY_BASE_BACKOFF: Duration = Duration::from_millis(100);

/// How often an entry waiting at the queue front
/// ([`WorkerError::NoveltyFull`], [`WorkerError::AwaitingBinding`]) reads
/// the replicated state for a change that could let it stage.
const WAIT_POLL_INTERVAL: Duration = Duration::from_millis(100);

/// Longest such an entry goes without being staged again. Its change may
/// have landed before it was staged, while this node's view still lagged.
const WAIT_RESTAGE_INTERVAL: Duration = Duration::from_secs(10);

/// Cross-node propose path for [`SmCommand::PoisonQueueEntry`].
///
/// `Worker`s running on a follower can't propose to raft directly —
/// `client_write` returns `ForwardToLeader` for non-leader proposes
/// — so a deterministic poison (e.g. [`PoisonReason::BodyMalformed`])
/// would otherwise bounce forever and head-of-line-block the
/// branch. Implementations dispatch by local-leader status, mirroring
/// how [`CommitPublisher::publish_commit_fenced`] routes `ApplyHead` via
/// `RaftNameService::publish_commit_via_leader` on a follower.
#[async_trait]
pub trait QueueOutcomePublisher: Send + Sync {
    /// Propose `PoisonQueueEntry` for the given queue entry. On a
    /// follower, ferries the args to the current leader's
    /// `apply_queue_poison` endpoint; on the leader, calls
    /// `client_write` directly. Either way returns `Ok(())` once
    /// the poison is durably proposed.
    async fn poison_queue_entry(
        &self,
        ref_key: &RefKey,
        queue_id: u64,
        reason: PoisonReason,
    ) -> Result<(), QueuePoisonError>;

    /// Propose [`SmCommand::CompleteNoOp`] for an entry that changed
    /// nothing on a branch with no head, once its receipt is stashed,
    /// dispatched as [`Self::poison_queue_entry`] is (through the
    /// `apply_queue_no_op` endpoint on a follower). Fails as
    /// [`CommitPublisher::publish_commit_fenced`] does for the same
    /// outcomes.
    async fn complete_no_op(&self, ref_key: &RefKey, queue_id: u64)
        -> Result<(), NameServiceError>;
}

/// Failure modes for [`QueuePoisonPublisher::poison_queue_entry`].
///
/// All variants are surfaced to the worker's outer `WorkerError::Raft`
/// path, which logs and backs off. Distinguishing them at this layer
/// keeps the cause explicit in logs without forcing the worker to
/// switch on opaque strings.
#[derive(Debug, Error)]
pub enum QueuePoisonError {
    /// Local `client_write` rejected the propose (leader-side path),
    /// or the leader's `client_write` rejected it after the
    /// follower forwarded.
    #[error("raft propose failed: {0}")]
    RaftPropose(String),
    /// HTTP-level failure ferrying the poison to the leader: connect
    /// refused, timeout, leader address missing from membership, etc.
    #[error("apply_queue_poison transport: {0}")]
    Transport(String),
    /// Leader returned a non-success HTTP status (transport-layer
    /// failure on the leader side — distinct from a structured
    /// `Result::Err` body returned with 200).
    #[error("apply_queue_poison returned HTTP {0}")]
    HttpStatus(reqwest::StatusCode),
    /// Postcard encode/decode of the request or response failed.
    #[error("apply_queue_poison codec: {0}")]
    Codec(String),
    /// No leader currently elected — `current_leader()` returned
    /// `None`. The worker backs off and retries on the next loop tick.
    #[error("no leader currently elected; poison deferred")]
    NoLeader,
}

/// Handles a [`Worker`] uses to commit its staged work.
///
/// - [`commits`](Self::commits) proposes `ApplyHead` after a
///   successful stage. Dispatches via `client_write` on the leader
///   and via the `apply_staged_commit` HTTP endpoint on a follower.
/// - [`outcomes`](Self::outcomes) proposes `PoisonQueueEntry` for
///   deterministic failures, and `CompleteNoOp` for a no-op on a branch
///   with no head, with the same dispatch via the `apply_queue_poison`
///   and `apply_queue_no_op` endpoints.
/// - [`staged_receipts`](Self::staged_receipts) is the per-leader
///   stash the `apply_staged_commit` path reads typed receipt detail
///   from. The worker writes to it before proposing through
///   [`commits`](Self::commits); on propose failure the worker takes
///   the entry back out; on success the state-machine adapter takes
///   during waiter resolution.
#[derive(Clone)]
pub struct PublishingChannel {
    pub commits: Arc<dyn CommitPublisher>,
    pub outcomes: Arc<dyn QueueOutcomePublisher>,
    pub staged_receipts: Arc<StagedReceiptMap>,
}

/// Handles a [`Worker`] uses to stage a commit locally.
///
/// - [`fluree`](Self::fluree) owns content storage, the per-branch
///   write guards, and the staging machinery (`stage`, `prepare_*`,
///   `content_store`).
/// - [`index_config`](Self::index_config) shapes what staging
///   produces. Consumed by `fluree`'s commit path.
#[derive(Clone)]
pub struct StagingContext {
    pub fluree: Arc<Fluree>,
    pub index_config: IndexConfig,
}

/// Per-branch staging task.
///
/// Drains a single branch's queue: peeks the front, stages the
/// commit, writes the commit blob, publishes the head advance through
/// [`CommitPublisher::publish_commit_fenced`], and retires the entry. One
/// worker runs per active [`RefKey`] on whichever node the rendezvous
/// owner resolves to; cross-branch concurrency is the supervisor's
/// responsibility.
///
/// Head advances flow through [`PublishingChannel::commits`] — a
/// Raft deployment supplies a
/// [`RaftNameService`](crate::raft::nameservice::RaftNameService)
/// here, which proposes `ApplyHead` against the current per-branch
/// queue front (forwarding to the leader when this worker runs on a
/// follower). Deterministic failures route through
/// [`PublishingChannel::poison`] with the same dispatch.
#[derive(Clone)]
pub struct Worker {
    ref_key: RefKey,
    shared_state: SharedState,
    publishing: PublishingChannel,
    staging: StagingContext,
    /// Signalled by the supervisor when the branch has a queue, so an
    /// idle worker takes a new entry without waiting out its poll.
    wake: Arc<tokio::sync::Notify>,
    unresolved: Arc<std::sync::Mutex<UnresolvedCommits>>,
}

/// Commit blobs this worker wrote for one queue entry whose publish
/// outcome it could not learn: the leader timed out, stepped down
/// mid-propose, or was unreachable. Each is kept in case it became the
/// head. Only one commit can take an entry, so once a later commit of
/// this worker takes it they are orphans and are released. Held in
/// memory only: a worker that stops first leaves them in storage.
#[derive(Default)]
struct UnresolvedCommits {
    queue_id: Option<u64>,
    commits: Vec<ContentId>,
}

impl Worker {
    /// Where this branch's artifacts live, from its ledger's binding in
    /// the replicated state.
    async fn storage_namespace(&self) -> Result<StorageNamespace, WorkerError> {
        let state = self.shared_state.read().await;
        crate::raft::nameservice::storage_namespace_in(&state, &self.ref_key)
            .map_err(|e| WorkerError::Transient(format!("no storage root for the branch: {e}")))
    }

    /// The fence this branch's writes present, from the replicated state.
    /// The branch's current fence, and whether its record is frozen.
    async fn branch_fence(&self) -> Option<(fluree_db_nameservice::Fence, bool)> {
        let state = self.shared_state.read().await;
        state
            .fences
            .get(&self.ref_key)
            .map(|f| (fluree_db_nameservice::Fence::from_u64(f.fence), f.frozen))
    }

    /// Whether the branch is a ledger from before name bindings that a
    /// leader of this release will bind: the replicated state lists it, not
    /// dropped, with no binding for its name and no fence, under a name the
    /// binding accepts. Until then this release cannot resolve it, and only
    /// a leader can bind it. One that refuses the name never will, and a
    /// ledger whose branches were all dropped goes to the dropped-ledger
    /// registry instead.
    async fn awaits_binding(&self) -> bool {
        let state = self.shared_state.read().await;
        let (name, branch) = (&self.ref_key.ledger_name, &self.ref_key.branch);
        !state.bindings.contains_key(name)
            && !state.fences.contains_key(&self.ref_key)
            && !state.retracted.contains(&self.ref_key)
            && state
                .ledgers
                .get(name)
                .is_some_and(|l| l.branches.contains(branch))
            && fluree_db_nameservice::lifecycle::migratable(name, branch)
    }

    /// A revert, push, merge or rebase that failed to stage. Novelty and a
    /// ledger awaiting its binding wait as they do for a transaction;
    /// anything else is retried and then poisoned.
    async fn staging_error(&self, what: &str, err: ApiError) -> WorkerError {
        if let Some(failure) = novelty_failure(&err) {
            return failure;
        }
        let message = format!("{what} failed: {err}");
        if self.awaits_binding().await {
            return WorkerError::AwaitingBinding(message);
        }
        stage_failure(&message)
    }

    /// Whether an erasure activation being prepared holds the branch's
    /// head, so that a stage now would only be refused.
    async fn held(&self) -> bool {
        held_in(&*self.shared_state.read().await, &self.ref_key)
    }

    async fn wait_out_hold(&self) {
        while self.held().await {
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    }

    fn new(
        ref_key: RefKey,
        shared_state: SharedState,
        publishing: PublishingChannel,
        staging: StagingContext,
    ) -> Self {
        Self {
            ref_key,
            shared_state,
            publishing,
            staging,
            wake: Arc::default(),
            unresolved: Arc::default(),
        }
    }

    /// Process a single queue entry end-to-end.
    ///
    /// Reads the [`QueuedRequest`] envelope from CAS, stages the
    /// commit, writes the commit blob, and publishes the head
    /// advance through the [`CommitPublisher`]. Transient staging
    /// failures and policy denials retry with exponential backoff up
    /// to [`MAX_STAGE_ATTEMPTS`] times before poisoning. Other stage
    /// failures are deterministic, so retrying them just burns a worker
    /// round. Between retries
    /// the local Fluree cache is `refresh()`ed against the durable
    /// nameservice head so a conflict rooted in stale state (e.g.
    /// a namespace allocation this node missed because it took
    /// leadership mid-write) heals instead of producing the same
    /// failure forever. A `Lagged` rejection (staged on a view
    /// behind the replicated head) re-stages indefinitely with a
    /// refresh between attempts — the entry is still at the queue
    /// front and becomes stageable as soon as the local view
    /// catches up. Returns once the entry has reached a terminal
    /// state in the queue (advanced or poisoned).
    async fn process_entry(&self, entry: QueueEntry) -> Result<(), WorkerError> {
        let mut attempt: u32 = 0;
        let mut waits: u32 = 0;
        loop {
            attempt += 1;
            let staged_at = wait_signal(&*self.shared_state.read().await, &self.ref_key);
            match self.try_advance_head(&entry).await {
                Ok(()) => return Ok(()),
                Err(error @ (WorkerError::Transient(_) | WorkerError::PolicyDenied(_))) => {
                    let (error, policy_denied) = match error {
                        WorkerError::Transient(message) => (message, false),
                        WorkerError::PolicyDenied(message) => (message, true),
                        _ => unreachable!(),
                    };
                    if attempt < MAX_STAGE_ATTEMPTS {
                        let backoff = STAGE_RETRY_BASE_BACKOFF * (1u32 << (attempt - 1));
                        debug!(
                            queue_id = entry.queue_id,
                            attempt,
                            backoff_ms = backoff.as_millis() as u64,
                            %error,
                            "transient staging failure, retrying"
                        );
                        tokio::time::sleep(backoff).await;
                        // Without the refresh, conflicts rooted in
                        // stale local state (`NamespaceConflict`
                        // after a leader transition is the canonical
                        // case) reproduce on every attempt and the
                        // entry poisons.
                        self.refresh_before_restage(entry.queue_id).await;
                        continue;
                    }
                    warn!(
                        queue_id = entry.queue_id,
                        attempts = attempt,
                        %error,
                        "exhausted staging retries, poisoning entry"
                    );
                    let reason = if policy_denied {
                        PoisonReason::PolicyViolation { error }
                    } else {
                        PoisonReason::StagingFailed {
                            error,
                            attempts: attempt,
                        }
                    };
                    return self.propose_poison(entry.queue_id, reason).await;
                }
                Err(WorkerError::Lagged(msg)) => {
                    // The entry is still at the queue front: either
                    // this worker staged on a local view lagging
                    // the replicated head, or another ferry for the
                    // same entry was in flight on the leader.
                    // Refresh the local cache against the
                    // replicated head and re-stage the same entry.
                    // Unbounded — progress resumes as soon as the
                    // newer head arrives or the competing ferry
                    // resolves, and poisoning would fail a valid
                    // entry over a node-local condition. The
                    // staging-attempt budget resets: each lag retry
                    // starts a fresh stage against a newer view.
                    attempt = 0;
                    warn!(
                        queue_id = entry.queue_id,
                        %msg,
                        "staged on a lagging view; refreshing and re-staging"
                    );
                    tokio::time::sleep(RAFT_BACKOFF).await;
                    self.wait_out_hold().await;
                    self.refresh_before_restage(entry.queue_id).await;
                    continue;
                }
                Err(error @ (WorkerError::NoveltyFull(_) | WorkerError::AwaitingBinding(_))) => {
                    // The entry becomes stageable once something else
                    // happens: an index build drains novelty (the
                    // leader's indexer builds whatever this worker does),
                    // or a leader of this release binds the ledger. So it
                    // waits at the queue front, holding no write guard,
                    // and is staged again. Unbounded, as for a lagging
                    // view: poisoning would record a failure for the
                    // submission's key that no retry of it could clear.
                    attempt = 0;
                    waits += 1;
                    let waiting_for = match &error {
                        WorkerError::NoveltyFull(_) => {
                            "novelty has no room for the entry; waiting for an index build"
                        }
                        _ => {
                            "the ledger is not bound to its name yet; waiting for a leader \
                             of this release to bind it"
                        }
                    };
                    if waits == 1 {
                        warn!(queue_id = entry.queue_id, %error, "{waiting_for}");
                    } else {
                        debug!(queue_id = entry.queue_id, waits, %error, "still waiting");
                    }
                    if !self.wait_to_restage(entry.queue_id, staged_at).await {
                        // Cleared, or its branch dropped: nothing to stage.
                        return Ok(());
                    }
                    self.wait_out_hold().await;
                    self.refresh_before_restage(entry.queue_id).await;
                    continue;
                }
                Err(WorkerError::Stage(reason)) => {
                    return self.propose_poison(entry.queue_id, *reason).await;
                }
                Err(other) => return Err(other),
            }
        }
    }

    /// Wait until the replicated state has changed since `staged_at` in a way
    /// that could let entry `queue_id` stage, or [`WAIT_RESTAGE_INTERVAL`]
    /// passes. Staging a large transaction again on every poll would compete
    /// with the build it waits for. Returns false once the entry is no longer
    /// at the queue front.
    async fn wait_to_restage(&self, queue_id: u64, staged_at: WaitSignal) -> bool {
        let deadline = tokio::time::Instant::now() + WAIT_RESTAGE_INTERVAL;
        loop {
            tokio::time::sleep(WAIT_POLL_INTERVAL).await;
            let state = self.shared_state.read().await;
            let front = state
                .queues
                .get(&self.ref_key)
                .and_then(|queue| queue.front())
                .map(|entry| entry.queue_id);
            if front != Some(queue_id) {
                return false;
            }
            if wait_signal(&state, &self.ref_key) != staged_at
                || tokio::time::Instant::now() >= deadline
            {
                return true;
            }
        }
    }

    /// Reconcile the cached ledger state with the replicated head before
    /// re-staging an entry. A failure is logged and the re-stage goes
    /// ahead.
    async fn refresh_before_restage(&self, queue_id: u64) {
        let ledger_id = self.ref_key.ledger_id();
        if let Err(err) = self
            .staging
            .fluree
            .refresh(&ledger_id, RefreshOpts::default())
            .await
        {
            warn!(queue_id, error = %err, "refresh before re-staging failed; re-staging anyway");
        }
    }

    /// Stage `entry` and publish its head in a write scope: what staging
    /// stores is checked against what collection condemned, and the head
    /// presents the intents loaded when staging began.
    async fn try_advance_head(&self, entry: &QueueEntry) -> Result<(), WorkerError> {
        match self.staging.fluree.condemned() {
            Some(condemned) => {
                crate::raft::collect::catch_up(
                    &self.staging.fluree,
                    &condemned,
                    &self.shared_state,
                )
                .await;
                condemned.scoped(self.stage_and_advance(entry)).await
            }
            None => self.stage_and_advance(entry).await,
        }
    }

    async fn stage_and_advance(&self, entry: &QueueEntry) -> Result<(), WorkerError> {
        let envelope = self.load_envelope(entry).await?;
        // The state machine doesn't introspect the envelope at enqueue
        // time, so the inline discriminator could disagree with what
        // the leader actually wrote. Bail explicitly rather than
        // process under a kind the queue didn't declare.
        check_envelope_kind(entry.body_kind, &envelope)?;

        let staged = match envelope {
            QueuedRequest::Transact(transact) => self.stage_and_persist(*transact).await?,
            QueuedRequest::Push(push) => Staged::Commit(self.process_push(*push).await?),
            QueuedRequest::PushWithMerges(push) => {
                Staged::Commit(self.process_push_with_merges(*push).await?)
            }
            QueuedRequest::Revert(revert) => Staged::Commit(self.process_revert(revert).await?),
            QueuedRequest::Merge(merge) => Staged::Commit(self.process_merge(merge).await?),
            QueuedRequest::Rebase(rebase) => Staged::Commit(self.process_rebase(rebase).await?),
        };
        let StagedOutcome {
            receipt,
            install,
            basis,
        } = match staged {
            Staged::Commit(outcome) => outcome,
            Staged::NoOpWithoutHead(receipt) => {
                return self.complete_no_op(entry.queue_id, receipt).await;
            }
        };
        let commit_id = receipt.commit_id().clone();
        let commit_t = receipt.commit_t();
        let wrote_commit = wrote_own_commit(install.is_some(), &receipt);
        // Each member indexes the branches it owns: once novelty reaches
        // `reindex_min_bytes`, or after a fast-forward, which brings in
        // commits this worker did not weigh.
        let index_after = match (&install, &receipt) {
            (Some(install), _) => install.new_state.should_reindex(&self.staging.index_config),
            (None, AppliedReceipt::Merge(merge)) => merge.fast_forward,
            (None, _) => false,
        };
        if index_after {
            self.index_once_applied(commit_t);
        }

        // Stash the typed receipt through `StashGuard` so an abort
        // mid-publish (ownership flap during the propose await)
        // doesn't strand the receipt. The error path can't blindly
        // drop `install` — `publish_head_advance` may return `Err`
        // (lost response, stepped-down leader after local apply,
        // post-apply fatal) for an `ApplyHead` that actually
        // committed and was applied on this node. In that case the
        // replicated `state.refs` reflects our advance but dropping
        // the install leaves the local Fluree cache at the
        // pre-stage head → silent stale reads. So on error we
        // reconcile against the replicated head and finalize the
        // install only if our commit landed.
        let _stash = StashGuard::stash(
            &self.publishing.staged_receipts,
            entry.queue_id,
            self.ref_key.clone(),
            receipt,
        );
        match self
            .publish_head_advance(commit_id.clone(), commit_t, basis)
            .await
        {
            Ok(()) => {
                if let Some(install) = install {
                    self.finalize_after_publish(entry.queue_id, commit_t, install)
                        .await;
                }
                self.release_unresolved(entry.queue_id, &commit_id).await;
                Ok(())
            }
            Err(err) => {
                let landed = self.commit_replicated(&commit_id).await;
                if landed {
                    // Apply landed via another path (idempotency hit
                    // or a sibling worker's race). Finalize the local
                    // cache so this node catches up with the
                    // replicated head.
                    if let Some(install) = install {
                        self.finalize_after_publish(entry.queue_id, commit_t, install)
                            .await;
                    }
                    self.release_unresolved(entry.queue_id, &commit_id).await;
                    Ok(())
                } else if matches!(err, WorkerError::Stale(_)) {
                    // Queue front moved past our queue_id (admin
                    // clear or sibling worker race that landed a
                    // different commit). Our commit didn't land and
                    // never will — release the staged commit blob
                    // (no replicated head references it), drop the
                    // local install (write_guard releases without
                    // `replace`, the Fluree handle stays at its
                    // pre-stage head), and let the run loop pick up
                    // the new queue front.
                    self.release_orphaned_commit_blob(&commit_id).await;
                    // Whatever took the entry may be a commit this worker
                    // could not confirm, so those stay.
                    self.unresolved_commits().commits.clear();
                    Ok(())
                } else {
                    // Apply didn't land locally. Whether the blob
                    // can be released depends on what the failure
                    // proves. An authoritative state-machine
                    // rejection (`Stage`, `Lagged`) proves this
                    // commit will never land — any retry rebuilds
                    // with a fresh timestamp and a different
                    // `commit_id` — so the blob is orphaned. An
                    // ambiguous propose failure (`Raft`: ferry
                    // timeout, leader step-down mid-propose, lost
                    // response) may have committed the head advance
                    // anyway, with only the local applied state
                    // lagging behind it — releasing then would hard-
                    // delete the blob every node's replicated head
                    // points at in shared storage, so it is kept
                    // until a later commit of this worker takes the
                    // entry (see `UnresolvedCommits`). Either way drop `install`
                    // (write_guard releases without calling
                    // `replace`, so this node's Fluree handle stays
                    // at its pre-stage head) and propagate the error
                    // for the outer retry/poison logic.
                    if err.is_rejection() {
                        self.release_orphaned_commit_blob(&commit_id).await;
                    } else {
                        warn!(
                            queue_id = entry.queue_id,
                            commit_id = %commit_id,
                            error = %err,
                            "publish outcome unknown; keeping staged commit blob \
                             (it may be the replicated head)"
                        );
                        if wrote_commit {
                            self.note_unresolved(entry.queue_id, commit_id);
                        }
                    }
                    Err(err)
                }
            }
        }
        // `_stash`'s Drop fires on function return (or on abort
        // mid-await) — idempotent `take` cleans the slot regardless
        // of which path won.
    }

    /// Finalize the local cache after a confirmed publish, treating
    /// any failure as non-fatal. The commit is already replicated in
    /// the state machine — the replicated head advance is the source
    /// of truth — so a transient failure to install the staged state
    /// locally just leaves the cache momentarily stale; the per-node
    /// commit-event listener reconciles it on the next apply. Crucially,
    /// we do NOT return the error: re-running the staging loop after
    /// a successful publish would call `publish_commit` a second time,
    /// and the publisher samples the queue front at that moment — which
    /// has already advanced past our entry, so the second `ApplyHead`
    /// would consume the NEXT queue entry while carrying our commit
    /// body. That race produces a duplicate of our commit and silently
    /// drops the next entry.
    async fn finalize_after_publish(
        &self,
        queue_id: u64,
        commit_t: i64,
        install: StagedStateInstall,
    ) {
        if let Err(err) = self.finalize_local_state(install).await {
            warn!(
                queue_id,
                commit_t,
                error = %err,
                "finalize_local_state failed after publish; commit is replicated, \
                 local cache will catch up via event listener"
            );
        }
    }

    /// Read the replicated state to see whether `commit_id` is the
    /// current head for this worker's [`RefKey`]. Used by
    /// [`Self::try_advance_head`] to disambiguate a publish error
    /// that may have committed anyway (lost response, post-apply
    /// step-down) from one that genuinely failed.
    ///
    /// Only an exact head match is treated as "landed." A different
    /// head — even at a higher `t` — means something other than our
    /// install reached consensus, so dropping the install is the
    /// correct outcome (the next drain pass will re-derive state
    /// from the replicated head).
    async fn commit_replicated(&self, commit_id: &ContentId) -> bool {
        let state = self.shared_state.read().await;
        state
            .refs
            .get(&self.ref_key)
            .is_some_and(|entry| &entry.head == commit_id)
    }

    fn unresolved_commits(&self) -> std::sync::MutexGuard<'_, UnresolvedCommits> {
        self.unresolved
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Keep `commit_id`, written for `queue_id`, until the entry's
    /// outcome is known. Commits kept for an earlier entry are dropped
    /// from the list, and stay in storage: that entry left the queue
    /// some way this worker did not confirm.
    fn note_unresolved(&self, queue_id: u64, commit_id: ContentId) {
        let mut unresolved = self.unresolved_commits();
        if unresolved.queue_id != Some(queue_id) {
            *unresolved = UnresolvedCommits {
                queue_id: Some(queue_id),
                commits: Vec::new(),
            };
        }
        unresolved.commits.push(commit_id);
    }

    /// `landed` took `queue_id`, so every other commit this worker kept
    /// for that entry is an orphan.
    async fn release_unresolved(&self, queue_id: u64, landed: &ContentId) {
        let orphans: Vec<ContentId> = {
            let mut unresolved = self.unresolved_commits();
            if unresolved.queue_id != Some(queue_id) {
                return;
            }
            std::mem::take(&mut unresolved.commits)
        };
        let orphans: Vec<ContentId> = orphans.into_iter().filter(|c| c != landed).collect();
        if orphans.is_empty() {
            return;
        }
        debug!(
            queue_id,
            released = orphans.len(),
            "releasing commit blobs whose publish outcome was unknown"
        );
        for commit_id in &orphans {
            self.release_orphaned_commit_blob(commit_id).await;
        }
    }

    /// Release the staged commit blob from the content store.
    /// Called on the orphan paths in [`Self::try_advance_head`],
    /// and only when the publish outcome proves the commit can
    /// never become the replicated head (see
    /// [`WorkerError::is_rejection`]). Without this release,
    /// every sibling-worker race leaks one blob per failed attempt
    /// with no GC path: `release_envelopes` covers the request
    /// body, not the staged commit; the state machine doesn't
    /// track unreferenced commit blobs.
    ///
    /// Best effort — a failed release is logged but doesn't abort
    /// the worker's retry loop. `ContentStore::release` is
    /// idempotent on non-existent CIDs.
    async fn release_orphaned_commit_blob(&self, commit_id: &ContentId) {
        let Ok(namespace) = self.storage_namespace().await else {
            return;
        };
        match self
            .staging
            .fluree
            .leave_for_collection(&namespace, std::slice::from_ref(commit_id))
            .await
        {
            Ok(true) => return,
            Ok(false) => {}
            Err(err) => {
                warn!(commit_id = %commit_id, error = %err, "could not record an orphaned commit blob");
                return;
            }
        }
        let content_store = self.staging.fluree.content_store(&namespace);
        if let Err(err) = content_store.release(commit_id).await {
            warn!(
                commit_id = %commit_id,
                error = %err,
                "failed to release orphaned commit blob; CAS will accumulate one entry"
            );
        }
    }

    /// Persist a staged commit's blobs to `ledger_id`'s content
    /// store: referenced payloads first, then the commit blob, so a
    /// resolvable commit CID always implies its referenced payloads
    /// are durable. (`referenced_bytes` is empty today; the
    /// ordering matters the day it isn't.) `op` labels errors with
    /// the operation being staged.
    async fn persist_staged_blobs(
        &self,
        namespace: &StorageNamespace,
        commit_cid: &ContentId,
        staged: &fluree_db_transact::StagedCommit,
        op: &str,
    ) -> Result<(), WorkerError> {
        let content_store = self.staging.fluree.content_store(namespace);
        for (cid, bytes) in &staged.referenced_bytes {
            content_store
                .put_with_id(cid, bytes)
                .await
                .map_err(|e| stage_failure(&format!("{op} referenced blob write failed: {e}")))?;
        }
        content_store
            .put_with_id(commit_cid, &staged.commit_bytes)
            .await
            .map_err(|e| stage_failure(&format!("{op} commit blob write failed: {e}")))
    }

    /// Install staged ledger state through the held write guard
    /// after the head advance has been replicated. Called only on
    /// the publish-success path so the local cache never gets ahead
    /// of consensus.
    async fn finalize_local_state(&self, install: StagedStateInstall) -> Result<(), WorkerError> {
        let StagedStateInstall {
            write_guard,
            new_state,
            commit_t,
        } = install;
        // Indexing was armed before the publish (see `index_once_applied`).
        self.staging
            .fluree
            .finalize_commit(write_guard, new_state, commit_t, false)
            .await
            .map_err(api_error_to_stage)
    }

    /// Ask this member's indexer to build the branch through `commit_t`
    /// once this member has applied a commit at that `t`, or give up when
    /// none lands in time: a later commit or the leader's catch-up sweep
    /// indexes it then. The indexer reads the head from the replicated
    /// state, which on a member that does not lead trails the leader's
    /// answer, so a trigger sent at once would build the head before this
    /// commit.
    ///
    /// Spawned before the publish: applying the commit can empty the
    /// branch's queue, and the supervisor then stops this worker wherever
    /// it is, even before the publish's answer arrives.
    fn index_once_applied(&self, commit_t: i64) {
        let Some(indexer) = self.staging.fluree.indexer_handle().cloned() else {
            return;
        };
        let Ok(ledger_id) = self.ref_key.id() else {
            return;
        };
        let shared_state = self.shared_state.clone();
        let ref_key = self.ref_key.clone();
        tokio::spawn(async move {
            let deadline = tokio::time::Instant::now() + APPLY_WAIT_BEFORE_INDEXING;
            loop {
                let applied = shared_state
                    .read()
                    .await
                    .refs
                    .get(&ref_key)
                    .is_some_and(|entry| entry.t >= commit_t);
                if applied {
                    // The completion is left to the indexer.
                    drop(indexer.trigger(&ledger_id, commit_t).await);
                    return;
                }
                if tokio::time::Instant::now() >= deadline {
                    return;
                }
                tokio::time::sleep(POLL_INTERVAL).await;
            }
        });
    }

    async fn load_envelope(&self, entry: &QueueEntry) -> Result<QueuedRequest, WorkerError> {
        let bytes = self
            .staging
            .fluree
            .content_store(&self.storage_namespace().await?)
            .get(&entry.request_cid)
            .await
            .map_err(|e| WorkerError::Transient(format!("CAS read of request_cid failed: {e}")))?;
        QueuedRequest::from_bytes(&bytes).map_err(|e| {
            stage(PoisonReason::BodyMalformed {
                error: format!("QueuedRequest decode failed: {e}"),
            })
        })
    }

    /// Resolve the ledger handle, dispatch on body kind, stage the
    /// commit, and write the commit blob to CAS. Returns a
    /// [`StagedOutcome`] carrying the typed receipt plus the
    /// deferred local-state install — `try_advance_head` only
    /// finalizes the install after the publish succeeds.
    async fn stage_and_persist(&self, transact: QueuedTransact) -> Result<Staged, WorkerError> {
        let QueuedTransact {
            body,
            txn_opts,
            commit_opts,
            tracking,
            governance,
            submission: _,
        } = transact;

        let ledger_id = self.ref_key.ledger_id();
        let ledger_manager = self
            .staging
            .fluree
            .ledger_manager()
            .ok_or_else(|| stage_failure("LedgerManager is not configured on Fluree"))?;
        let typed_id = self
            .ref_key
            .id()
            .map_err(|e| stage_failure(&format!("invalid ledger id: {e}")))?;
        let ledger_handle = match ledger_manager.get_or_load(&typed_id).await {
            Ok(handle) => handle,
            Err(e) if self.awaits_binding().await => {
                return Err(WorkerError::AwaitingBinding(format!(
                    "ledger load failed: {e}"
                )));
            }
            Err(e) => return Err(stage_failure(&format!("ledger load failed: {e}"))),
        };

        if let TransactionBody::Retention { batch } = &body {
            return self
                .stage_retention(&ledger_id, batch)
                .await
                .map(Staged::Commit);
        }

        let policy_ctx = build_policy_context(&self.staging.fluree, &ledger_handle, &governance)
            .await
            .map_err(submission_to_stage)?;

        // Cypher lowers to a `Txn` here, against the just-loaded handle. The
        // commit worker is the single serialized writer for this ledger, so a
        // conditional `MERGE … ON MATCH/ON CREATE` chooses its branch against
        // the same state the staged commit lands on — no pre-lock TOCTOU. (The
        // local committer does the same inside its retry loop; both share
        // `resolve_cypher_under_lock`.)
        let cypher_txn = match &body {
            TransactionBody::Cypher { query, params } => Some(
                crate::local::resolve_cypher_under_lock(
                    &self.staging.fluree,
                    &ledger_handle,
                    &ledger_id,
                    query,
                    params.as_ref(),
                    &governance,
                    txn_opts.skolem_txn_id.clone(),
                )
                .await
                .map_err(|e| stage_failure(&format!("cypher lowering failed: {e}")))?,
            ),
            _ => None,
        };

        let staged = self.staging.fluree.stage(&ledger_handle);
        let staged = match &body {
            TransactionBody::JsonLdInsert(json) => staged.insert(json),
            TransactionBody::JsonLdUpsert(json) => staged.upsert(json),
            TransactionBody::JsonLdUpdate(json) => staged.update(json),
            TransactionBody::JsonLdGraphSync { graph_iri, body } => staged.sync_graph_payload(
                crate::graph_sel(graph_iri),
                fluree_db_api::GraphPayload::JsonLd(body),
                false,
            ),
            TransactionBody::RdfGraphSync {
                graph_iri,
                text,
                allow_empty,
            } => staged.sync_graph_payload(
                crate::graph_sel(graph_iri),
                fluree_db_api::GraphPayload::Rdf(text),
                *allow_empty,
            ),
            TransactionBody::GraphInsert { graph_iri, payload } => {
                let payload = match payload {
                    crate::GraphBody::JsonLd(json) => fluree_db_api::GraphPayload::JsonLd(json),
                    crate::GraphBody::Rdf(text) => fluree_db_api::GraphPayload::Rdf(text),
                };
                staged.insert_graph_payload(crate::graph_sel(graph_iri), payload)
            }
            TransactionBody::TurtleInsert(text) => staged.insert_turtle(text.as_str()),
            TransactionBody::TurtleUpsert(text) | TransactionBody::TrigUpsert(text) => {
                staged.upsert_turtle(text.as_str())
            }
            TransactionBody::Sparql(query) => staged.sparql_update(query.as_str()),
            TransactionBody::Retention { .. } => {
                unreachable!("a retention batch stages before the builder")
            }
            TransactionBody::Cypher { .. } => {
                match cypher_txn.expect("cypher_txn is Some for a Cypher body") {
                    crate::local::CypherWriteUnderLock::Resolved(resolved) => {
                        let staged = staged.txn(resolved.primary);
                        match resolved.followup {
                            Some(followup) => staged.txn_followup(followup),
                            None => staged,
                        }
                    }
                    // Multi-clause plan: the sequential driver stages it
                    // clause-by-clause inside the builder against the locked
                    // state (the worker is the single serialized writer, so
                    // the under-lock contract holds). A trailing RETURN was
                    // rejected at submission — the Raft receipt path has no
                    // channel for it.
                    crate::local::CypherWriteUnderLock::Sequential(input) => {
                        staged.cypher_sequential(*input)
                    }
                }
            }
        };

        let mut builder = staged
            .txn_opts(txn_opts)
            .commit_opts(commit_opts.into_commit_opts())
            .index_config(self.staging.index_config.clone());
        if let Some(tracking) = tracking {
            builder = builder.tracking(tracking);
        }
        if let Some(policy) = policy_ctx {
            builder = builder.policy(policy);
        }
        // The verified identity rides governance from the accepting node; the
        // SHACL override gate reads it from here, not from the policy.
        builder = builder.server_identity(governance.server_identity.clone());

        let Some((write_guard, staged_commit)) =
            builder.build_commit().await.map_err(build_commit_failure)?
        else {
            // No-change transaction (e.g. an update whose `where` matched
            // nothing): mirror the revert NoOp short-circuit — republish the
            // current head with `install: None` so the queue entry completes
            // without advancing and the local state is untouched. A ledger
            // created with no commit has no head to republish; its entry
            // completes with the no-op receipt a transaction outside a
            // cluster gets.
            let snap = ledger_handle.snapshot().await;
            let Some(head_id) = snap.head_commit_id.clone() else {
                return Ok(Staged::NoOpWithoutHead(AppliedReceipt::Transact(
                    TransactApplied {
                        commit_id: fluree_db_transact::CommitReceipt::no_op_commit_id(),
                        commit_t: 0,
                        flake_count: 0,
                        tally: None,
                    },
                )));
            };
            return Ok(Staged::Commit(StagedOutcome {
                receipt: AppliedReceipt::Transact(TransactApplied {
                    commit_id: head_id,
                    commit_t: snap.t,
                    flake_count: 0,
                    tally: None,
                }),
                install: None,
                basis: snap.write_basis(),
            }));
        };

        let commit_cid = staged_commit.commit.id.clone().ok_or_else(|| {
            stage(PoisonReason::WorkerPanic {
                message: "build_commit produced staged commit without commit.id".into(),
            })
        })?;
        let commit_t = staged_commit.commit.t;
        // Pull tally out before `finalize_state` consumes the staged
        // commit. The receipt the worker hands back through the side
        // channel carries it so clients that requested tracking get
        // the same fuel/time/policy snapshot the staging path
        // produced.
        let tally = staged_commit.tally.clone();

        self.persist_staged_blobs(
            &self.storage_namespace().await?,
            &commit_cid,
            &staged_commit,
            "transact",
        )
        .await?;

        // Derive post-commit state but do NOT call finalize_commit
        // here — local install runs after the publish confirms the
        // head landed in the cluster. If publish fails, the
        // write_guard drops without `replace`, leaving the local
        // Fluree handle at its pre-stage head.
        let (receipt, new_state) = staged_commit
            .finalize_state()
            .map_err(|e| stage_failure(&format!("finalize_state failed: {e}")))?;

        Ok(Staged::Commit(StagedOutcome {
            receipt: AppliedReceipt::Transact(TransactApplied {
                commit_id: commit_cid,
                commit_t,
                flake_count: receipt.flake_count,
                tally,
            }),
            basis: new_state.write_basis(),
            install: Some(StagedStateInstall {
                write_guard,
                new_state,
                commit_t,
            }),
        }))
    }

    /// Stage a retention batch: exact retractions committed only against the
    /// head they were verified at. A moved head, or novelty near its limit,
    /// poisons the entry at once with a reason the submitting worker reads
    /// as "recompute" or "defer" (see [`retention_failure`]).
    async fn stage_retention(
        &self,
        ledger_id: &str,
        batch: &str,
    ) -> Result<StagedOutcome, WorkerError> {
        let batch = crate::local::decode_retention_batch(batch).map_err(|e| {
            stage(PoisonReason::BodyMalformed {
                error: e.to_string(),
            })
        })?;
        let expected_t = batch.expected_t;
        let built = self
            .staging
            .fluree
            .build_retention_commit(ledger_id, batch)
            .await;
        let (write_guard, staged_commit) = match built {
            Ok(built) => built,
            Err(e) => return Err(retention_failure(e, expected_t)),
        };
        let write_guard = write_guard
            .ok_or_else(|| stage_failure("retention batch: the ledger manager holds no lock"))?;
        let commit_cid = staged_commit.commit.id.clone().ok_or_else(|| {
            stage(PoisonReason::WorkerPanic {
                message: "build_retention_commit produced a commit without commit.id".into(),
            })
        })?;
        let commit_t = staged_commit.commit.t;
        self.persist_staged_blobs(
            &self.storage_namespace().await?,
            &commit_cid,
            &staged_commit,
            "retention",
        )
        .await?;
        let (receipt, new_state) = staged_commit
            .finalize_state()
            .map_err(|e| stage_failure(&format!("finalize_state failed: {e}")))?;
        Ok(StagedOutcome {
            receipt: AppliedReceipt::Transact(TransactApplied {
                commit_id: commit_cid,
                commit_t,
                flake_count: receipt.flake_count,
                tally: None,
            }),
            basis: new_state.write_basis(),
            install: Some(StagedStateInstall {
                write_guard,
                new_state,
                commit_t,
            }),
        })
    }

    /// Re-stage the revert worker-side, write the inverse commit
    /// blob to CAS, finalize local state, and return the new head
    /// identity. NoOp short-circuits (the conflict strategy dropped
    /// every reverted flake) republish the existing head so the
    /// queue entry completes cleanly without advancing. `ApplyHead`
    /// recognizes that republish — equal `t` AND equal commit id —
    /// as the designed no-op completion: it consumes the queue entry
    /// and leaves the ref untouched. Equal `t` with a DIFFERENT
    /// commit id is still a stale writer and is still refused with
    /// `HeadNotMonotonic`.
    async fn process_revert(&self, revert: QueuedRevert) -> Result<StagedOutcome, WorkerError> {
        use fluree_db_api::GuardedStagedCommit;

        let QueuedRevert {
            selection,
            strategy,
            submission: _,
        } = revert;

        let ledger_name = self.ref_key.ledger_name.clone();
        let branch = self.ref_key.branch.clone();
        let StagedRevert {
            branch_namespace,
            reverted_commits,
            conflict_count,
            strategy: applied_strategy,
            rollback_snapshot: _,
            current_head_t,
            current_head_id,
            commit,
            branch_basis,
            ..
        } = match self
            .staging
            .fluree
            .prepare_revert(&ledger_name, &branch, selection, strategy)
            .await
        {
            Ok(staged) => staged,
            Err(e) => return Err(self.staging_error("prepare_revert", e).await),
        };

        let Some(GuardedStagedCommit {
            write_guard,
            staged: staged_commit,
        }) = commit
        else {
            // NoOp short-circuit: nothing changes. Return the current
            // head with `install: None` so we don't touch the local
            // Fluree state and don't trigger a re-finalize.
            return Ok(StagedOutcome {
                receipt: AppliedReceipt::Revert(RevertApplied {
                    commit_id: current_head_id,
                    commit_t: current_head_t,
                    reverted_commits,
                    conflict_count,
                    strategy: applied_strategy,
                }),
                install: None,
                basis: branch_basis,
            });
        };

        let commit_cid = staged_commit.commit.id.clone().ok_or_else(|| {
            stage(PoisonReason::WorkerPanic {
                message: "prepare_revert produced staged commit without commit.id".into(),
            })
        })?;
        let commit_t = staged_commit.commit.t;

        self.persist_staged_blobs(&branch_namespace, &commit_cid, &staged_commit, "revert")
            .await?;

        let (_receipt, new_state) = staged_commit
            .finalize_state()
            .map_err(|e| stage_failure(&format!("revert finalize_state failed: {e}")))?;

        Ok(StagedOutcome {
            receipt: AppliedReceipt::Revert(RevertApplied {
                commit_id: commit_cid,
                commit_t,
                reverted_commits,
                conflict_count,
                strategy: applied_strategy,
            }),
            install: write_guard.map(|guard| StagedStateInstall {
                write_guard: guard,
                new_state,
                commit_t,
            }),
            basis: branch_basis,
        })
    }

    /// Decode the queued push, hand it to `Fluree::prepare_push` for
    /// validation + CAS persistence + local state derivation, then
    /// finalize through the held write guard so this node's cache
    /// catches up with the head we're about to publish.
    async fn process_push(&self, push: QueuedPush) -> Result<StagedOutcome, WorkerError> {
        self.process_push_with_merges(QueuedPushWithMerges {
            push,
            merged_commit_cids: Vec::new(),
        })
        .await
    }

    /// [`Self::process_push`] for a push that also carries the commits its
    /// merges brought in.
    async fn process_push_with_merges(
        &self,
        push: QueuedPushWithMerges,
    ) -> Result<StagedOutcome, WorkerError> {
        let QueuedPushWithMerges {
            push:
                QueuedPush {
                    commit_cids,
                    blobs,
                    governance,
                    submission: _,
                },
            merged_commit_cids,
        } = push;
        let ledger_id = self.ref_key.ledger_id();
        let content_store = self
            .staging
            .fluree
            .content_store(&self.storage_namespace().await?);
        // Read each commit's bytes back from CAS by CID. The
        // transactor wrote them before enqueueing, so a definitive
        // `NotFound` means the blob has been GC'd (or never landed)
        // — retrying won't recover it, so poison immediately as a
        // malformed body. Any other error is a transport / backend
        // hiccup; raise as `Transient` so the retry/backoff loop in
        // `process_entry` heals it.
        let read_commits = |cids: Vec<fluree_db_core::CommitId>| {
            let content_store = content_store.clone();
            async move {
                let mut out = Vec::with_capacity(cids.len());
                for cid in &cids {
                    let bytes = content_store.get(cid).await.map_err(|e| {
                        if matches!(e, fluree_db_core::Error::NotFound(_)) {
                            stage(PoisonReason::BodyMalformed {
                                error: format!("push commit {cid} missing from CAS: {e}"),
                            })
                        } else {
                            WorkerError::Transient(format!(
                                "push commit {cid} CAS read failed: {e}"
                            ))
                        }
                    })?;
                    out.push(Base64Bytes(bytes.into_vec()));
                }
                Ok::<_, WorkerError>(out)
            }
        };
        let commits = read_commits(commit_cids.clone()).await?;
        let merged_commits = read_commits(merged_commit_cids.clone()).await?;
        let payload = PushCommitsRequest {
            commits,
            blobs: blobs
                .into_iter()
                .map(|(k, v)| (k, Base64Bytes(v)))
                .collect(),
            // The staged bundle carries every blob it resolved; a gap it
            // could not resolve is not distinguished here yet.
            missing_blobs: Vec::new(),
            merged_commits,
            commit_ids: commit_cids,
            merged_commit_ids: merged_commit_cids,
            ..Default::default()
        };
        let StagedPush {
            accepted,
            new_head_id,
            new_head_t,
            write_guard,
            final_state,
            indexing_status,
            ..
        } = match self
            .staging
            .fluree
            .prepare_push(&ledger_id, payload, &governance, &self.staging.index_config)
            .await
        {
            Ok(staged) => staged,
            Err(e) => return Err(self.staging_error("prepare_push", e).await),
        };

        Ok(StagedOutcome {
            receipt: AppliedReceipt::Push(PushApplied {
                commit_id: new_head_id,
                commit_t: new_head_t,
                accepted,
                indexing: indexing_status,
            }),
            basis: final_state.write_basis(),
            install: Some(StagedStateInstall {
                write_guard,
                new_state: final_state,
                commit_t: new_head_t,
            }),
        })
    }

    /// Re-stage the merge worker-side. Fast-forward merges have no
    /// new commit body (the source's commits are already in the
    /// target namespace from the build phase); general merges write
    /// the merge commit blob. Either path produces a `(new_head_id,
    /// new_head_t)` pair for the publisher.
    async fn process_merge(&self, merge: QueuedMerge) -> Result<StagedOutcome, WorkerError> {
        use fluree_db_api::GuardedStagedCommit;

        let QueuedMerge {
            source_branch,
            target_branch,
            strategy,
            submission: _,
        } = merge;
        let ledger_name = self.ref_key.ledger_name.clone();
        let StagedMerge {
            target,
            target_namespace,
            target_basis,
            fast_forward,
            conflict_count,
            commits_copied,
            strategy: applied_strategy,
            new_head_id,
            new_head_t,
            commit,
            ..
        } = match self
            .staging
            .fluree
            .prepare_merge(
                &ledger_name,
                &source_branch,
                target_branch.as_deref(),
                strategy,
            )
            .await
        {
            Ok(staged) => staged,
            Err(e) => return Err(self.staging_error("prepare_merge", e).await),
        };

        // Defensive: if prepare_merge resolves a different target
        // than the queue entry's branch, the transactor and worker
        // disagree about which queue the entry belongs on. Poison
        // rather than advance the wrong branch.
        if target != self.ref_key.branch {
            return Err(stage(PoisonReason::BodyMalformed {
                error: format!(
                    "queue entry on branch {} but prepare_merge resolved target to {target}",
                    self.ref_key.branch
                ),
            }));
        }

        // General-merge paths produce a commit blob and a state
        // delta; fast-forward merges have neither (the source's
        // commits are already in the target namespace). The
        // `install` slot reflects that — Some for general merges
        // that earned both a write_guard and post-commit state,
        // None otherwise.
        let install = if let Some(GuardedStagedCommit {
            write_guard,
            staged,
        }) = commit
        {
            let commit_cid = staged.commit.id.clone().ok_or_else(|| {
                stage(PoisonReason::WorkerPanic {
                    message: "build_merge_general produced staged commit without commit.id".into(),
                })
            })?;
            self.persist_staged_blobs(&target_namespace, &commit_cid, &staged, "merge")
                .await?;
            let (_receipt, new_state) = staged
                .finalize_state()
                .map_err(|e| stage_failure(&format!("merge finalize_state failed: {e}")))?;
            write_guard.map(|guard| StagedStateInstall {
                write_guard: guard,
                new_state,
                commit_t: new_head_t,
            })
        } else {
            None
        };

        Ok(StagedOutcome {
            receipt: AppliedReceipt::Merge(MergeApplied {
                commit_id: new_head_id,
                commit_t: new_head_t,
                fast_forward,
                commits_copied,
                conflict_count,
                strategy: applied_strategy.unwrap_or(strategy),
            }),
            install,
            basis: target_basis,
        })
    }

    /// Re-stage the rebase worker-side. Writes any replay blobs to
    /// CAS, finalizes local state, and returns the head identity to
    /// publish. No-op rebases (every conflicting commit dropped by
    /// `Skip`, or every replay had empty flakes) republish the
    /// pre-rebase head so the queue entry completes without
    /// observable mutation.
    async fn process_rebase(&self, rebase: QueuedRebase) -> Result<StagedOutcome, WorkerError> {
        let QueuedRebase {
            strategy,
            submission: _,
        } = rebase;
        let ledger_name = self.ref_key.ledger_name.clone();
        let branch = self.ref_key.branch.clone();
        let StagedRebase {
            branch_namespace,
            branch_basis,
            source_head_id,
            source_head_t,
            fast_forward,
            total_commits,
            replayed,
            skipped,
            conflicts,
            pre_rebase_head_id,
            pre_rebase_head_t,
            new_head_id,
            new_head_t,
            write_guard,
            final_state,
            pending_replays,
            ..
        } = match self
            .staging
            .fluree
            .prepare_rebase(&ledger_name, &branch, strategy)
            .await
        {
            Ok(staged) => staged,
            Err(e) => return Err(self.staging_error("prepare_rebase", e).await),
        };

        // No advance: every replay was skipped or had no effect.
        // Republish the pre-rebase head so the queue entry completes
        // without observable mutation. If the branch was at genesis
        // with no head to fall back to, the situation is anomalous
        // — poison rather than fabricate a head.
        let advanced = new_head_id.is_some();
        let (advance_to, advance_t) = match (new_head_id, pre_rebase_head_id) {
            (Some(head), _) => (head, new_head_t),
            (None, Some(head)) => (head, pre_rebase_head_t),
            (None, None) => {
                return Err(stage(PoisonReason::WorkerPanic {
                    message: "rebase produced no advance and the branch had no pre-rebase head"
                        .into(),
                }));
            }
        };

        let content_store = self.staging.fluree.content_store(&branch_namespace);
        for replay in &pending_replays {
            content_store
                .put_with_id(&replay.commit_id, &replay.commit_bytes)
                .await
                .map_err(|e| stage_failure(&format!("rebase commit blob write failed: {e}")))?;
        }

        Ok(StagedOutcome {
            receipt: AppliedReceipt::Rebase(RebaseApplied {
                commit_id: advance_to,
                commit_t: advance_t,
                fast_forward,
                replayed,
                skipped,
                conflicts: conflicts.len(),
                failures: 0,
                total_commits,
                source_head_t,
                source_head_id,
                strategy,
            }),
            // With no advance `final_state` is the source's state, not the
            // branch's, so the cache keeps what it has.
            install: write_guard
                .filter(|_| advanced)
                .map(|guard| StagedStateInstall {
                    write_guard: guard,
                    new_state: final_state,
                    commit_t: advance_t,
                }),
            basis: branch_basis,
        })
    }

    /// Publish the head, presenting `basis`: what the views the commit was
    /// staged on presented.
    async fn publish_head_advance(
        &self,
        commit_id: ContentId,
        commit_t: i64,
        basis: WriteBasis,
    ) -> Result<(), WorkerError> {
        let full_ledger_id = self.ref_key.ledger_id();
        let fence = basis.fence;
        match self
            .publishing
            .commits
            .publish_commit_fenced(&full_ledger_id, basis, commit_t, &commit_id)
            .await
        {
            Ok(()) => Ok(()),
            Err(err) => Err(self.publish_failure(err, fence).await),
        }
    }

    /// Complete an entry that changed nothing on a branch with no head.
    /// Nothing was written, so a failure leaves nothing to release.
    async fn complete_no_op(
        &self,
        queue_id: u64,
        receipt: AppliedReceipt,
    ) -> Result<(), WorkerError> {
        let _stash = StashGuard::stash(
            &self.publishing.staged_receipts,
            queue_id,
            self.ref_key.clone(),
            receipt,
        );
        match self
            .publishing
            .outcomes
            .complete_no_op(&self.ref_key, queue_id)
            .await
        {
            Ok(()) => Ok(()),
            Err(err) => match self.publish_failure(err, None).await {
                // The entry left the queue some other way.
                WorkerError::Stale(_) => Ok(()),
                err => Err(err),
            },
        }
    }

    /// Classify a failed publish of the queue front for the retry loop.
    /// `fence` is the activation the write was staged under.
    async fn publish_failure(
        &self,
        err: NameServiceError,
        fence: Option<fluree_db_nameservice::Fence>,
    ) -> WorkerError {
        let full_ledger_id = self.ref_key.ledger_id();
        match err {
            // Terminal classifications from the publisher (notably
            // the leader-forwarded apply_staged_commit) route into
            // the poison path so the worker doesn't loop a known-
            // unfixable error forever and head-of-line-block the
            // branch's queue.
            NameServiceError::NotFound(id) => stage(PoisonReason::LedgerNotFound { ledger_id: id }),
            // Admin-driven retraction. The branch's queue was
            // drained by `RetractLedger` (waiters resolved at drain
            // time), so the staged commit has nowhere to land. Map
            // to `Stale` — same drop-install-and-advance semantics
            // as a queue-front race, no spurious poison record for
            // an entry that's already gone.
            NameServiceError::Retracted(msg) => WorkerError::Stale(msg),
            NameServiceError::ApplyRejected(msg) => stage(PoisonReason::WorkerPanic {
                message: format!("state machine rejected the publish: {msg}"),
            }),
            // The queue front advanced past our queue_id (racing
            // worker or admin clear). Retrying won't help — the
            // caller drops the install and lets the run loop pick
            // up the new queue front once local raft applies the
            // pop.
            NameServiceError::ApplyStale(msg) => WorkerError::Stale(msg),
            // The entry is still at the queue front, but this
            // worker staged on a local view lagging the replicated
            // head. The retry loop refreshes the local view and
            // re-stages the same entry.
            NameServiceError::ApplyLagged(msg) => WorkerError::Lagged(msg),
            // Staged on another activation's state: the branch takes
            // writes under a fence the cached state does not carry. The
            // lagged path refreshes the cache, which reloads the current
            // activation, and re-stages the entry. A branch frozen or gone
            // since takes no write at all.
            NameServiceError::Fenced(msg) => match self.branch_fence().await {
                Some((live, false)) if Some(live) != fence => WorkerError::Lagged(format!(
                    "staged on another activation of the ledger: {msg}"
                )),
                _ => stage(PoisonReason::LedgerNotFound {
                    ledger_id: full_ledger_id,
                }),
            },
            // Ambiguous outcome — the publish may have committed
            // with only the response lost. `Raft` is not a
            // rejection (see [`WorkerError::is_rejection`]), so the
            // caller keeps the staged blob while it backs off.
            NameServiceError::ProposeUnresolved(msg) => {
                WorkerError::Raft(format!("publish_commit unresolved: {msg}"))
            }
            e => WorkerError::Raft(format!("publish_commit failed: {e}")),
        }
    }

    async fn propose_poison(&self, queue_id: u64, reason: PoisonReason) -> Result<(), WorkerError> {
        // Route through the publisher's leader-aware path: on a
        // follower this ferries to the leader's `apply_queue_poison`
        // endpoint, on the leader it calls `client_write` directly.
        // Without the indirection a follower-owned worker would
        // bounce `ForwardToLeader` indefinitely and the branch's
        // queue front would stall on a deterministic poison.
        self.publishing
            .outcomes
            .poison_queue_entry(&self.ref_key, queue_id, reason)
            .await
            .map_err(|e| WorkerError::Raft(format!("PoisonQueueEntry propose failed: {e}")))
    }

    /// Drain this branch's queue until aborted by the caller, or until
    /// the branch has had no queue for [`IDLE_EXIT`].
    ///
    /// Each tick peeks the front of [`Self::ref_key`]'s queue and
    /// runs it through [`Self::process_entry`]. The per-branch FIFO
    /// ordering the design promises is preserved because only the
    /// front is sampled. Cross-branch concurrency is the supervisor's
    /// responsibility — each branch runs in its own worker task.
    pub async fn run(self) {
        // Track the most recently committed queue_id so we don't re-stage
        // an entry our locally-replicated state hasn't yet observed the
        // pop for. After a successful publish, the leader's state machine
        // pops the entry, but the follower's local apply lags behind the
        // round-trip HTTP response — `snapshot_front` would still return
        // the same `queue_id` until the follower applies. Re-staging it
        // would cause a duplicate commit, because the publisher's
        // `build_apply_head_command` samples the leader's current queue
        // front at propose time (which has already advanced to the
        // *next* entry), so the second ApplyHead carries our body but
        // pops the next entry — silently dropping that entry's work.
        let mut last_committed: Option<u64> = None;
        let mut idle_since: Option<tokio::time::Instant> = None;
        loop {
            let Some((entry, held)) = self.snapshot_front().await else {
                let since = *idle_since.get_or_insert_with(tokio::time::Instant::now);
                if since.elapsed() >= IDLE_EXIT {
                    return;
                }
                // The supervisor wakes this worker whenever its branch
                // has a queue; the sleep only bounds the idle exit.
                tokio::select! {
                    () = self.wake.notified() => {}
                    () = tokio::time::sleep_until(since + IDLE_EXIT) => {}
                }
                continue;
            };
            idle_since = None;
            if let Some(last) = last_committed {
                if entry.queue_id <= last {
                    // Local state hasn't yet observed the pop for the
                    // entry we just published. Wait briefly for raft
                    // replication to catch up rather than spin or
                    // re-stage the same body against a stale front.
                    tokio::time::sleep(POLL_INTERVAL).await;
                    continue;
                }
            }
            if held {
                tokio::time::sleep(POLL_INTERVAL).await;
                continue;
            }
            let queue_id = entry.queue_id;
            // Wrap `process_entry` in `catch_unwind` so a panic
            // (third-party crate, future-proofed invariant slip)
            // poisons this entry rather than killing the worker task
            // and halting drain for this branch. `process_entry`
            // consumes `Stage` failures by proposing
            // `PoisonQueueEntry`, so only `Raft` propagates from the
            // `Ok` arm.
            let outcome = AssertUnwindSafe(self.process_entry(entry))
                .catch_unwind()
                .await;
            match outcome {
                Ok(Ok(())) => {
                    last_committed = Some(queue_id);
                }
                Ok(Err(
                    WorkerError::Transient(_)
                    | WorkerError::PolicyDenied(_)
                    | WorkerError::Stage(_),
                )) => {
                    unreachable!("process_entry maps staging failures to PoisonQueueEntry")
                }
                Ok(Err(WorkerError::Stale(_))) => {
                    unreachable!("try_advance_head consumes Stale internally and returns Ok")
                }
                Ok(Err(
                    WorkerError::Lagged(_)
                    | WorkerError::NoveltyFull(_)
                    | WorkerError::AwaitingBinding(_),
                )) => {
                    unreachable!("process_entry consumes the waits and re-stages")
                }
                Ok(Err(WorkerError::Raft(propose_error))) => {
                    // Raft propose failed (leader stepped down, quorum
                    // unreachable, branch-specific reconcile bug).
                    // Back off so we don't tight-loop, then retry the
                    // same front on the next tick. Other branches'
                    // workers are independent — they progress or fail
                    // on their own.
                    warn!(
                        ledger_id = %self.ref_key.ledger_name,
                        branch = %self.ref_key.branch,
                        queue_id,
                        error = %propose_error,
                        "raft publish failed; backing off and retrying"
                    );
                    tokio::time::sleep(RAFT_BACKOFF).await;
                }
                Err(panic_payload) => {
                    let message = panic_message(panic_payload);
                    error!(
                        ledger_id = %self.ref_key.ledger_name,
                        branch = %self.ref_key.branch,
                        queue_id,
                        panic = %message,
                        "worker panicked while processing entry; poisoning and continuing"
                    );
                    match self
                        .propose_poison(queue_id, PoisonReason::WorkerPanic { message })
                        .await
                    {
                        Ok(()) => last_committed = Some(queue_id),
                        Err(propose_error) => {
                            warn!(
                                ledger_id = %self.ref_key.ledger_name,
                                branch = %self.ref_key.branch,
                                queue_id,
                                error = %propose_error,
                                "failed to publish poison after worker panic; entry stays at queue head"
                            );
                            tokio::time::sleep(RAFT_BACKOFF).await;
                        }
                    }
                }
            }
        }
    }

    /// The front of the branch's queue, and whether an erasure activation
    /// being prepared holds the branch (see [`Self::held`]), in one read.
    async fn snapshot_front(&self) -> Option<(QueueEntry, bool)> {
        let state = self.shared_state.read().await;
        let entry = state
            .queues
            .get(&self.ref_key)
            .and_then(|queue| queue.front().cloned())?;
        Some((entry, held_in(&state, &self.ref_key)))
    }
}

/// What in the replicated state can let an entry waiting at the queue front
/// stage: the branch's index time (a build drained novelty), and whether its
/// ledger is bound, its branch fenced, or dropped.
type WaitSignal = (Option<i64>, bool, bool, bool);

fn wait_signal(state: &crate::raft::state_machine::NameServiceState, key: &RefKey) -> WaitSignal {
    (
        state
            .refs
            .get(key)
            .and_then(|r| r.index.as_ref())
            .map(|index| index.t),
        state.bindings.contains_key(&key.ledger_name),
        state.fences.contains_key(key),
        state.retracted.contains(key),
    )
}

/// Whether an erasure activation being prepared holds `key`'s head.
fn held_in(state: &crate::raft::state_machine::NameServiceState, key: &RefKey) -> bool {
    state
        .erasure
        .holds
        .get(key)
        .is_some_and(|&until| crate::raft::current_millis() < until)
}

/// Signal `abort` on every handle, then `await` each one. Returns
/// after every task has reached its `Drop`, so a follow-up spawn
/// for the same `RefKey` can't race the aborting task on shared
/// state like [`StagedReceiptMap`]. `JoinError::Cancelled` and
/// task panics surfaced through the join are discarded.
async fn abort_and_await<I>(handles: I)
where
    I: IntoIterator<Item = JoinHandle<()>>,
{
    let handles: Vec<_> = handles.into_iter().collect();
    for handle in &handles {
        handle.abort();
    }
    for handle in handles {
        let _ = handle.await;
    }
}

/// Supervises per-branch [`Worker`]s on this node. Watches the
/// replicated [`NameServiceState::queues`] and the cluster's voter
/// set, computes which branches this node owns under rendezvous
/// hashing, and reconciles the running worker set to match.
///
/// Spawned at process start (not bound to leadership) so every node
/// can host workers under distributed assignment. Shutdown is
/// driven through a [`CancellationToken`]; the supervisor's
/// `select!` loop catches the cancel, exits, and aborts every
/// per-branch worker it owns.
#[derive(Clone)]
pub struct WorkerSupervisor {
    id: NodeId,
    raft: Arc<Raft<TypeConfig>>,
    shared_state: SharedState,
    publishing: PublishingChannel,
    staging: StagingContext,
}

impl WorkerSupervisor {
    pub fn new(
        id: NodeId,
        raft: Arc<Raft<TypeConfig>>,
        shared_state: SharedState,
        publishing: PublishingChannel,
        staging: StagingContext,
    ) -> Self {
        Self {
            id,
            raft,
            shared_state,
            publishing,
            staging,
        }
    }

    /// Reconcile the set of running workers against the branches
    /// this node owns. Runs until the cancellation token is signaled.
    ///
    /// Each tick:
    /// 1. Compute the desired set: branches in
    ///    [`NameServiceState::queues`] whose rendezvous owner under
    ///    the current voter set is this node.
    /// 2. Spawn a worker for any newly-desired branch; abort the
    ///    worker for any branch this node no longer owns. A worker
    ///    whose branch drained its queue keeps running until it exits
    ///    idle ([`ownership`]).
    /// 3. Sleep until either the metrics watch fires (membership /
    ///    leader changed → recompute ownership), the poll interval
    ///    elapses (queues may have new branches), or the cancel
    ///    token signals shutdown.
    ///
    /// On shutdown, every still-running worker is aborted before the
    /// loop returns so the caller's `JoinHandle::await` sees the
    /// supervisor stop only after its children have.
    pub async fn run(self, cancel: CancellationToken) {
        let mut workers: HashMap<RefKey, JoinHandle<()>> = HashMap::new();
        let mut wakes: HashMap<RefKey, Arc<tokio::sync::Notify>> = HashMap::new();
        let mut metrics_rx = self.raft.metrics();

        loop {
            let (desired, kept) = self.compute_ownership(&workers).await;
            self.reconcile_workers(&mut workers, &mut wakes, desired, kept)
                .await;

            tokio::select! {
                // Metrics changed (membership, leader, term, index, …).
                // Recompute ownership on the next iteration. `Err`
                // means the Raft handle has been dropped — nothing
                // more to observe, exit.
                changed = metrics_rx.changed() => {
                    if changed.is_err() {
                        break;
                    }
                }
                () = tokio::time::sleep(SUPERVISOR_POLL_INTERVAL) => {}
                () = cancel.cancelled() => break,
            }
        }

        // Shutdown drain: same await-on-abort discipline reconcile
        // uses. The caller wraps `run` in `CancellableTaskHandle::shutdown`,
        // which awaits the supervisor's JoinHandle — without the
        // inner await here, that outer await returns while workers
        // are still racing on shutdown.
        abort_and_await(workers.drain().map(|(_, h)| h)).await;
    }

    /// [`ownership`] of the queued branches and of the `running`
    /// workers' branches.
    async fn compute_ownership(
        &self,
        running: &HashMap<RefKey, JoinHandle<()>>,
    ) -> (HashSet<RefKey>, HashSet<RefKey>) {
        // Steady-state path: one lock acquisition, no allocation.
        // `ownership` iterates `worker_eligible_voters`
        // (a `BTreeSet`) through `owner`'s borrowed-iter input, so
        // passing an empty fallback slice costs nothing — it's never
        // consulted when the eligible set is non-empty.
        {
            let state = self.shared_state.read().await;
            if !state.worker_eligible_voters.is_empty() {
                return ownership(&state, self.id, &[], running.keys());
            }
        }
        // Boot-window fallback: the lock is released before the
        // `watch::Ref` borrow so the apply path's writer isn't
        // contended on the membership read. Re-acquire to iterate
        // queues. The eligible set being empty is monotonic — once
        // the first membership-apply populates it the quorum-floor
        // invariant keeps it non-empty — so racing back to empty
        // between these two acquisitions can't happen in practice.
        let fallback = self.current_voters();
        let state = self.shared_state.read().await;
        ownership(&state, self.id, &fallback, running.keys())
    }

    fn current_voters(&self) -> Vec<NodeId> {
        self.raft
            .metrics()
            .borrow()
            .membership_config
            .membership()
            .voter_ids()
            .collect()
    }

    /// Spawn workers for newly-desired branches; respawn workers
    /// whose handle has finished (an idle exit as the branch queued
    /// again, a panic outside `catch_unwind`); tear down workers for
    /// branches no longer owned, and reap finished ones `kept` for a
    /// drained branch ([`workers_to_tear_down`]). Without the
    /// respawn step, a single panic in an unguarded path
    /// (`unreachable!()` arm, `propose_poison` await, lock
    /// acquisition) would leave a dead handle in the map and stall
    /// that branch's queue until ownership rotates off the node.
    ///
    /// Teardown uses [`abort_and_await`] — every aborted handle is
    /// awaited before this method returns. That serialization is
    /// what guarantees a fast ownership flap (the same `RefKey`
    /// moves away and back inside one supervisor tick) can't
    /// respawn a worker before the previous task has fully yielded;
    /// the two would otherwise race on the shared
    /// [`StagedReceiptMap`] under that `RefKey`.
    async fn reconcile_workers(
        &self,
        workers: &mut HashMap<RefKey, JoinHandle<()>>,
        wakes: &mut HashMap<RefKey, Arc<tokio::sync::Notify>>,
        desired: HashSet<RefKey>,
        kept: HashSet<RefKey>,
    ) {
        // Drain dead handles for still-desired branches first so the
        // spawn pass below treats them as missing entries. Joining
        // returns immediately (the handles are already finished);
        // log the cause so a panic outside `catch_unwind` is visible
        // instead of silently respawning.
        for dead in drain_dead_workers(workers, &desired) {
            match dead.await {
                // `Worker::run` returns only once idle.
                Ok(()) => {
                    debug!("commit worker exited idle as its branch queued again; respawning");
                }
                Err(err) if err.is_panic() => warn!(
                    panic = %panic_message(err.into_panic()),
                    "worker task panicked outside catch_unwind — respawning"
                ),
                Err(err) => warn!(error = ?err, "worker task ended unexpectedly — respawning"),
            }
        }
        for key in &desired {
            if !workers.contains_key(key) {
                debug!(
                    ledger_id = %key.ledger_name,
                    branch = %key.branch,
                    "commit worker spawned"
                );
                let worker = self.make_worker(key.clone());
                wakes.insert(key.clone(), Arc::clone(&worker.wake));
                workers.insert(key.clone(), tokio::spawn(worker.run()));
            }
        }
        // Two-step removal: HashMap::extract_if is unstable, so
        // collect the keys we no longer want first, then pull each
        // handle out by key.
        let to_drop = workers_to_tear_down(workers, &desired, &kept);
        let dropped = to_drop.into_iter().filter_map(|key| workers.remove(&key));
        abort_and_await(dropped).await;
        wakes.retain(|key, _| workers.contains_key(key));
        // A worker kept across a drained queue idles until woken; its
        // branch queuing again wakes it, as a fresh spawn would start.
        for key in &desired {
            if let Some(wake) = wakes.get(key) {
                wake.notify_one();
            }
        }
    }

    fn make_worker(&self, ref_key: RefKey) -> Worker {
        Worker::new(
            ref_key,
            self.shared_state.clone(),
            self.publishing.clone(),
            self.staging.clone(),
        )
    }
}

/// Pure computation of the branches this node owns under
/// rendezvous-hash assignment: `desired`, those with a queue, and
/// `kept`, those of `running` workers without one. Reads
/// `state.worker_eligible_voters` when populated (the replicated,
/// monitor-curated voter set); otherwise uses `fallback_voters` (the
/// raft membership view that only the boot window sees). Empty voter
/// set under either path yields no owners.
///
/// Applying the `ApplyHead` that pops a branch's last entry removes its
/// queue, while the branch's worker still awaits that propose's
/// response. Its worker is kept, not aborted, and exits on its own
/// between entries once idle ([`IDLE_EXIT`]): aborted, it would drop the
/// response and skip installing the commit it just published.
///
/// Pulled out as a free function so the same logic can be exercised
/// by unit tests without constructing an `Arc<Raft<TypeConfig>>` —
/// the async wrapper at [`WorkerSupervisor::compute_ownership`] just
/// supplies the fallback from `raft.metrics()` when needed.
fn ownership<'a>(
    state: &crate::raft::state_machine::NameServiceState,
    id: NodeId,
    fallback_voters: &[NodeId],
    running: impl IntoIterator<Item = &'a RefKey>,
) -> (HashSet<RefKey>, HashSet<RefKey>) {
    let owns = |ref_key: &RefKey| {
        if state.worker_eligible_voters.is_empty() {
            owner(ref_key, fallback_voters) == Some(id)
        } else {
            owner(ref_key, &state.worker_eligible_voters) == Some(id)
        }
    };
    let desired: HashSet<RefKey> = state
        .queues
        .keys()
        .filter(|ref_key| owns(ref_key))
        .cloned()
        .collect();
    let kept = running
        .into_iter()
        .filter(|ref_key| !desired.contains(*ref_key) && owns(ref_key))
        .cloned()
        .collect();
    (desired, kept)
}

/// The workers to tear down: those for branches this node no longer
/// owns, and finished ones whose branch has no queue (an idle exit).
fn workers_to_tear_down(
    workers: &HashMap<RefKey, JoinHandle<()>>,
    desired: &HashSet<RefKey>,
    kept: &HashSet<RefKey>,
) -> Vec<RefKey> {
    workers
        .iter()
        .filter(|(key, handle)| {
            !desired.contains(*key) && (!kept.contains(*key) || handle.is_finished())
        })
        .map(|(key, _)| key.clone())
        .collect()
}

/// Remove and return the [`JoinHandle`]s for `workers` entries whose
/// task has finished and whose [`RefKey`] is still in `desired`.
/// Caller awaits each (returns immediately since they're already
/// finished) to surface the panic cause, then the spawn pass
/// recreates the worker. Dead handles whose key has dropped out of
/// `desired` are left for the teardown pass to clean up.
fn drain_dead_workers(
    workers: &mut HashMap<RefKey, JoinHandle<()>>,
    desired: &HashSet<RefKey>,
) -> Vec<JoinHandle<()>> {
    let dead_keys: Vec<RefKey> = workers
        .iter()
        .filter(|(key, handle)| desired.contains(*key) && handle.is_finished())
        .map(|(key, _)| key.clone())
        .collect();
    dead_keys
        .into_iter()
        .filter_map(|key| workers.remove(&key))
        .collect()
}

/// Cross-check the queue entry's inline discriminator against the
/// envelope payload variant. A mismatch is a state-machine /
/// committer bug — surface loudly so the entry poisons rather than
/// processing under the wrong path.
fn check_envelope_kind(body_kind: BodyKind, envelope: &QueuedRequest) -> Result<(), WorkerError> {
    let expected = match envelope {
        QueuedRequest::Transact(t) => BodyKind::from(&t.body),
        QueuedRequest::Push(_) | QueuedRequest::PushWithMerges(_) => BodyKind::Pushed,
        QueuedRequest::Revert(_) => BodyKind::Revert,
        QueuedRequest::Merge(_) => BodyKind::Merge,
        QueuedRequest::Rebase(_) => BodyKind::Rebase,
    };
    if expected == body_kind {
        Ok(())
    } else {
        Err(stage(PoisonReason::BodyMalformed {
            error: format!(
                "queue entry body_kind {body_kind:?} does not match envelope variant {expected:?}"
            ),
        }))
    }
}

fn stage_failure(message: &str) -> WorkerError {
    WorkerError::Transient(message.into())
}

/// A `build_commit` failure the request itself caused — malformed input
/// (400), a delta too large to ever commit (413, poisoned with its own
/// reason), or a value that breaks a constraint the ledger holds (422: the
/// datatype limit, a vector the index cannot store) — fails the same way on
/// every attempt, so it poisons now instead of spending the retry budget. A
/// lagging view can only miss such a constraint, never invent one, so a
/// refusal stands after a refresh. Novelty with no room yet waits for a
/// build ([`WorkerError::NoveltyFull`]). Anything else can be rooted in this
/// node's view (a commit or namespace conflict, policy or SHACL over lagging
/// state, an index this node has not loaded: 503) and stays transient.
fn build_commit_failure(err: ApiError) -> WorkerError {
    if let Some(failure) = novelty_failure(&err) {
        return failure;
    }
    if matches!(
        &err,
        ApiError::Policy(fluree_db_api::PolicyError::ModifyDenied { .. })
            | ApiError::Transact(fluree_db_api::TransactError::PolicyViolation(
                fluree_db_api::PolicyError::ModifyDenied { .. },
            ))
    ) {
        // A stale local view can affect policy evaluation. Retry after the
        // normal refresh, then preserve the denial if it still fails.
        return WorkerError::PolicyDenied(err.to_string());
    }
    match err.status_code() {
        400 | 413 | 422 => stage(PoisonReason::BodyMalformed {
            error: err.to_string(),
        }),
        _ => stage_failure(&format!("build_commit failed: {err}")),
    }
}

/// A retention batch that failed to build. A batch whose head moved is
/// recomputed, and one that finds novelty with no room until a build drains
/// it is deferred, as outside a cluster; either is poisoned at once with the
/// reason the submitting worker reads. Anything else fails as a transaction
/// would.
fn retention_failure(err: ApiError, expected_t: i64) -> WorkerError {
    use fluree_db_api::retention::{DEFERRED, HEAD_MOVED};
    if err.is_commit_conflict() {
        return stage(PoisonReason::BodyMalformed {
            error: format!("{HEAD_MOVED} (verified at t {expected_t}): {err}"),
        });
    }
    if matches!(
        crate::local::novelty_refusal(&err),
        Some(crate::local::NoveltyRefusal::Drainable)
    ) {
        return stage(PoisonReason::BodyMalformed {
            error: DEFERRED.to_string(),
        });
    }
    build_commit_failure(err)
}

/// A novelty refusal: a delta too large for novelty however far it drains
/// is poisoned with its own reason, and one that fits once it drains waits
/// for a build.
fn novelty_failure(err: &ApiError) -> Option<WorkerError> {
    match crate::local::novelty_refusal(err)? {
        crate::local::NoveltyRefusal::TooLarge => Some(stage(PoisonReason::NoveltyDeltaTooLarge {
            error: err.to_string(),
        })),
        crate::local::NoveltyRefusal::Drainable => Some(WorkerError::NoveltyFull(err.to_string())),
    }
}

fn submission_to_stage(err: SubmissionError) -> WorkerError {
    WorkerError::Transient(err.to_string())
}

fn api_error_to_stage(err: ApiError) -> WorkerError {
    WorkerError::Transient(err.to_string())
}

/// Wrap a [`PoisonReason`] into the boxed [`WorkerError::Stage`]
/// variant. Centralizes the `Box::new` so the construction sites
/// don't have to repeat it.
fn stage(reason: PoisonReason) -> WorkerError {
    WorkerError::Stage(Box::new(reason))
}

/// Internal classification for staging outcomes.
///
/// `Transient` is a retryable hiccup — the per-entry loop in
/// [`Worker::process_entry`] retries with backoff up to
/// [`MAX_STAGE_ATTEMPTS`] and then promotes the carried message
/// into [`PoisonReason::StagingFailed`] stamped with the real
/// final attempt count. Producers don't need to know how many
/// attempts have run.
///
/// `Stage` carries a deterministic [`PoisonReason`] (e.g.
/// `BodyMalformed`, `PolicyViolation`, `WorkerPanic`) the worker
/// proposes verbatim via `PoisonQueueEntry` — retrying these would
/// just burn a worker round.
///
/// `Raft` is reserved for propose failures the caller propagates —
/// those mean the cluster fundamentally can't accept commands
/// right now (leader changed, quorum lost) and the run loop should
/// yield.
#[derive(Debug, Error)]
pub enum WorkerError {
    /// Retryable backend hiccup. Promoted to
    /// [`PoisonReason::StagingFailed`] by the retry loop only after
    /// the budget is exhausted, so the recorded `attempts` reflects
    /// the actual count rather than a placeholder.
    #[error("transient staging error: {0}")]
    Transient(String),
    /// A typed policy denial that follows the same refresh-and-retry path as
    /// `Transient`, then becomes `PoisonReason::PolicyViolation` if it persists.
    #[error("policy denied during staging: {0}")]
    PolicyDenied(String),
    /// Novelty has no room for the staged transaction, and an index
    /// build that drains it makes room: the entry waits at the queue
    /// front rather than spending its staging attempts.
    #[error("novelty full: {0}")]
    NoveltyFull(String),
    /// The ledger cannot be loaded because it is a ledger from before name
    /// bindings that no leader of this release has bound yet: an older
    /// leader is still leading a rolling upgrade. The entry waits at the
    /// queue front for the binding (see [`Worker::awaits_binding`]).
    #[error("ledger not bound yet: {0}")]
    AwaitingBinding(String),
    /// `PoisonReason` is boxed so this enum stays small even though
    /// `PushCasFailed` carries two `Option<ContentId>`s — without
    /// the indirection every `Result<(), WorkerError>` in the worker
    /// pays that variant's footprint even on the happy path.
    #[error("staging poisoned: {0:?}")]
    Stage(Box<PoisonReason>),
    #[error("raft propose: {0}")]
    Raft(String),
    /// The replicated apply observed the queue front had moved past
    /// our `queue_id` (racing worker or admin clear). Distinct from
    /// [`Self::Raft`] so the retry path treats it as "drop work and
    /// move on" rather than backing off and trying the same
    /// `snapshot_front` again.
    #[error("apply stale: {0}")]
    Stale(String),
    /// The publish arrived behind the current state of affairs:
    /// the staged `commit_t` doesn't advance the replicated head
    /// (this worker staged against a lagging local view), or
    /// another ferry for the same entry was already in flight on
    /// the leader. Either way the entry is still at the queue
    /// front: refresh the local view and re-stage the same entry,
    /// rather than dropping the work ([`Self::Stale`]) or
    /// re-proposing the same staged commit ([`Self::Raft`]).
    #[error("publish lagged behind current state: {0}")]
    Lagged(String),
}

impl WorkerError {
    /// Whether this error is an authoritative rejection: an applied
    /// state-machine response to this worker's own propose
    /// (`Stale`, `Stage`, `Lagged`), as opposed to an ambiguous
    /// outcome (`Raft`: ferry timeout, leader step-down
    /// mid-propose, lost response) where the propose may have
    /// committed anyway.
    ///
    /// A rejection proves the staged commit can never become the
    /// replicated head — the state machine decided against it, and
    /// no other proposer carries its `commit_id` — so its blob is
    /// safe to release. On an ambiguous outcome the blob may be
    /// the new head with only the local applied state lagging, and
    /// `ContentStore::release` is a hard delete on storage shared
    /// by every node, so the blob must be kept.
    fn is_rejection(&self) -> bool {
        matches!(self, Self::Stale(_) | Self::Stage(_) | Self::Lagged(_))
    }
}

/// Whether the head an attempt publishes is a commit the attempt itself
/// wrote, and so one this worker may release if a later attempt lands
/// instead.
///
/// An install comes with a commit this attempt staged and wrote, with two
/// exceptions: a push names the client's commits, and a fast-forward rebase
/// advances to the source branch's head. A fast-forward merge and a no-op
/// rebase or revert have no install.
fn wrote_own_commit(installs: bool, receipt: &AppliedReceipt) -> bool {
    installs
        && !matches!(receipt, AppliedReceipt::Push(_))
        && !matches!(receipt, AppliedReceipt::Rebase(r) if r.fast_forward)
}

/// Output of a per-op staging path before consensus has confirmed
/// the head advance. Carries the typed receipt the adapter delivers
/// through the waiter map plus any local state install the worker
/// should run *after* the publish succeeds — never before, so a
/// failed publish leaves this node's Fluree cache at its pre-stage
/// head.
// Returned once per entry and destructured at once: boxing the commit
// would allocate per commit for stack nobody keeps.
#[allow(clippy::large_enum_variant)]
pub(crate) enum Staged {
    /// A commit to publish as the branch head, or a no-op that republishes
    /// the head the branch has.
    Commit(StagedOutcome),
    /// A transaction that changed nothing on a branch with no head:
    /// completed by [`SmCommand::CompleteNoOp`] with this receipt.
    NoOpWithoutHead(AppliedReceipt),
}

pub(crate) struct StagedOutcome {
    receipt: AppliedReceipt,
    install: Option<StagedStateInstall>,
    /// What the views the commit was staged on present, captured when
    /// they were read: one taken at publish would label older work with
    /// a newer erasure generation, or give a branch its source's.
    basis: WriteBasis,
}

/// Local state install owed once the publish succeeds. `None` when
/// nothing changed locally (fast-forward merge, no-op rebase or
/// revert) — in those cases there's no write guard to release and
/// no new LedgerState to swap in.
pub(crate) struct StagedStateInstall {
    write_guard: fluree_db_api::LedgerWriteGuard,
    new_state: fluree_db_ledger::LedgerState,
    commit_t: i64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft::state_machine::{NameServiceState, QueueEntry};
    use crate::{IdempotencyCacheKey, IdempotencyKey};
    use fluree_db_api::{CommitOptsRequest, GovernanceOptions, TrackingOptions};
    use fluree_db_core::ContentKind;
    use fluree_db_transact::TxnOpts;
    use serde_json::json;
    use std::collections::{HashMap, HashSet, VecDeque};
    use tokio::sync::RwLock;

    fn cid(seed: u8) -> ContentId {
        ContentId::new(ContentKind::Commit, &[seed])
    }

    /// A retention batch that finds novelty full is deferred whether novelty
    /// is at its ceiling or the batch would cross it, as outside a cluster;
    /// one too large for novelty however far it drains is refused.
    #[test]
    fn a_retention_batch_defers_on_novelty_that_drains() {
        use fluree_db_api::{retention::DEFERRED, TransactError};
        let deferred = |err: TransactError| {
            let failure = retention_failure(ApiError::Transact(err), 4);
            matches!(&failure, WorkerError::Stage(reason)
                if matches!(&**reason, PoisonReason::BodyMalformed { error } if error == DEFERRED))
        };
        assert!(deferred(TransactError::NoveltyAtMax));
        assert!(deferred(TransactError::NoveltyWouldExceed {
            current_bytes: 60,
            delta_bytes: 50,
            max_bytes: 100,
        }));
        let too_large = retention_failure(
            ApiError::Transact(TransactError::NoveltyWouldExceed {
                current_bytes: 0,
                delta_bytes: 100,
                max_bytes: 100,
            }),
            4,
        );
        assert!(
            matches!(&too_large, WorkerError::Stage(reason)
                if matches!(**reason, PoisonReason::NoveltyDeltaTooLarge { .. })),
            "{too_large:?}"
        );
    }

    #[test]
    fn request_errors_from_build_commit_poison_without_retry() {
        for status in [400, 413, 422] {
            assert!(
                matches!(
                    build_commit_failure(ApiError::http(status, "bad")),
                    WorkerError::Stage(reason) if matches!(*reason, PoisonReason::BodyMalformed { .. })
                ),
                "{status}"
            );
        }
        // The two refusals that answer 422, as `build_commit` returns them.
        for refused in [
            fluree_db_api::TransactError::InvalidVector(
                "vector dims mismatch: expected 3, got 2".into(),
            ),
            fluree_db_api::TransactError::DatatypeLimitExceeded {
                used: 16_369,
                adding: 1,
                max: 16_369,
            },
        ] {
            let what = refused.to_string();
            assert!(
                matches!(
                    build_commit_failure(ApiError::Transact(refused)),
                    WorkerError::Stage(reason) if matches!(*reason, PoisonReason::BodyMalformed { .. })
                ),
                "{what}"
            );
        }
        for status in [403, 409, 500, 503] {
            assert!(
                matches!(
                    build_commit_failure(ApiError::http(status, "maybe stale")),
                    WorkerError::Transient(_)
                ),
                "{status}"
            );
        }
        // This node's state, not the request's: retried after a refresh.
        assert!(matches!(
            build_commit_failure(ApiError::Transact(
                fluree_db_api::TransactError::IndexNotLoaded(
                    "the ledger's index (t=1) is not loaded".into()
                )
            )),
            WorkerError::Transient(_)
        ));
    }

    #[test]
    fn policy_denial_keeps_its_identity_across_staging_retries() {
        let denied = ApiError::Transact(fluree_db_api::TransactError::PolicyViolation(
            fluree_db_api::PolicyError::modify_denied("write refused"),
        ));
        assert!(matches!(
            build_commit_failure(denied),
            WorkerError::PolicyDenied(message) if message.contains("write refused")
        ));
    }

    fn sample_transact_envelope() -> QueuedRequest {
        QueuedRequest::Transact(Box::new(QueuedTransact {
            body: TransactionBody::JsonLdInsert(json!({"@id": "ex:s", "ex:p": "ex:o"})),
            txn_opts: TxnOpts::default(),
            commit_opts: CommitOptsRequest::default(),
            tracking: Some(TrackingOptions::default()),
            governance: GovernanceOptions::default(),
            submission: None,
        }))
    }

    fn sample_push_envelope() -> QueuedRequest {
        QueuedRequest::Push(Box::new(QueuedPush {
            commit_cids: vec![cid(5)],
            blobs: HashMap::new(),
            governance: GovernanceOptions::default(),
            submission: None,
        }))
    }

    #[test]
    fn queued_transact_roundtrips_through_codec() {
        let envelope = sample_transact_envelope();
        let bytes = envelope.to_bytes().expect("encode");
        let decoded = QueuedRequest::from_bytes(&bytes).expect("decode");

        match decoded {
            QueuedRequest::Transact(t) => {
                assert!(matches!(t.body, TransactionBody::JsonLdInsert(_)));
                assert!(t.tracking.is_some());
            }
            other => panic!("expected Transact, got {other:?}"),
        }
    }

    #[test]
    fn queued_push_roundtrips_through_codec() {
        let envelope = sample_push_envelope();
        let bytes = envelope.to_bytes().expect("encode");
        let decoded = QueuedRequest::from_bytes(&bytes).expect("decode");
        match decoded {
            QueuedRequest::Push(p) => {
                assert_eq!(p.commit_cids.len(), 1);
                assert_eq!(p.commit_cids[0], cid(5));
            }
            other => panic!("expected Push, got {other:?}"),
        }
    }

    #[test]
    fn check_envelope_kind_accepts_matching_pair() {
        assert!(check_envelope_kind(BodyKind::JsonLdInsert, &sample_transact_envelope()).is_ok());
        assert!(check_envelope_kind(BodyKind::Pushed, &sample_push_envelope()).is_ok());
    }

    /// Authoritative state-machine rejections orphan the staged
    /// commit blob; ambiguous propose failures must keep it, since
    /// the head advance may have committed with the local applied
    /// state lagging and `release` hard-deletes from shared storage.
    #[test]
    fn only_authoritative_rejections_classify_as_rejection() {
        assert!(WorkerError::Stale("queue front moved".into()).is_rejection());
        assert!(WorkerError::Stage(Box::new(PoisonReason::LedgerNotFound {
            ledger_id: "test/db:main".into(),
        }))
        .is_rejection());
        assert!(WorkerError::Lagged("commit_t 3 <= head t 5".into()).is_rejection());

        assert!(!WorkerError::Raft(
            "apply_staged_commit POST to leader: operation timed out".into()
        )
        .is_rejection());
        assert!(!WorkerError::Transient("backend blip".into()).is_rejection());
    }

    /// Admits a commit only under the branch's live fence, as the raft
    /// publisher's precheck does, and records every fence presented.
    #[derive(Debug, Default)]
    struct FencedPublisher {
        live: Option<fluree_db_nameservice::Fence>,
        presented: std::sync::Mutex<Vec<Option<fluree_db_nameservice::Fence>>>,
    }

    #[async_trait::async_trait]
    impl CommitPublisher for FencedPublisher {
        async fn publish_commit_fenced(
            &self,
            ledger_id: &str,
            basis: WriteBasis,
            _commit_t: i64,
            _commit_id: &ContentId,
        ) -> fluree_db_nameservice::Result<()> {
            let fence = basis.fence;
            self.presented.lock().unwrap().push(fence);
            if fence.is_some() && fence == self.live {
                Ok(())
            } else {
                Err(NameServiceError::fenced(ledger_id))
            }
        }

        fn publishing_ledger_id(&self, ledger_id: &str) -> Option<String> {
            Some(ledger_id.to_string())
        }
    }

    struct NoPoison;

    #[async_trait::async_trait]
    impl QueueOutcomePublisher for NoPoison {
        async fn poison_queue_entry(
            &self,
            _ref_key: &RefKey,
            _queue_id: u64,
            _reason: PoisonReason,
        ) -> Result<(), QueuePoisonError> {
            Ok(())
        }

        async fn complete_no_op(
            &self,
            _ref_key: &RefKey,
            _queue_id: u64,
        ) -> Result<(), NameServiceError> {
            Ok(())
        }
    }

    /// A publisher whose first `unanswered` calls end with no outcome, as
    /// when the leader is down, and which records every commit offered.
    #[derive(Debug)]
    struct UnansweredPublisher {
        unanswered: usize,
        offered: std::sync::Mutex<Vec<ContentId>>,
    }

    #[async_trait::async_trait]
    impl CommitPublisher for UnansweredPublisher {
        async fn publish_commit_fenced(
            &self,
            _ledger_id: &str,
            _basis: WriteBasis,
            _commit_t: i64,
            commit_id: &ContentId,
        ) -> fluree_db_nameservice::Result<()> {
            let mut offered = self.offered.lock().unwrap();
            offered.push(commit_id.clone());
            if offered.len() <= self.unanswered {
                return Err(NameServiceError::propose_unresolved(
                    "apply_staged_commit POST to leader: operation timed out",
                ));
            }
            Ok(())
        }

        fn publishing_ledger_id(&self, ledger_id: &str) -> Option<String> {
            Some(ledger_id.to_string())
        }
    }

    /// While the leader is unreachable each pass stages a fresh commit,
    /// whose blob is kept in case it became the head. Once a later
    /// commit takes the entry, the earlier ones can never land and are
    /// released.
    #[tokio::test]
    async fn commits_whose_publish_went_unanswered_are_released_once_one_lands() {
        let fluree = Arc::new(fluree_db_api::FlureeBuilder::memory().build_memory());
        fluree
            .create_ledger("test/db")
            .await
            .expect("create ledger");
        let envelope = QueuedRequest::Transact(Box::new(QueuedTransact {
            body: TransactionBody::JsonLdInsert(json!({
                "@id": "http://example.org/s",
                "http://example.org/p": "o"
            })),
            txn_opts: TxnOpts::default(),
            commit_opts: CommitOptsRequest::default(),
            tracking: None,
            governance: GovernanceOptions::default(),
            submission: None,
        }));
        let mut state = NameServiceState::default();
        let publisher = Arc::new(UnansweredPublisher {
            unanswered: 2,
            offered: std::sync::Mutex::default(),
        });
        let state = Arc::new(RwLock::new(std::mem::take(&mut state)));
        let worker = Worker::new(
            RefKey::new("test/db", "main"),
            SharedState::view_of(Arc::clone(&state)),
            PublishingChannel {
                commits: Arc::clone(&publisher) as Arc<dyn CommitPublisher>,
                outcomes: Arc::new(NoPoison),
                staged_receipts: Arc::new(StagedReceiptMap::default()),
            },
            StagingContext {
                fluree: Arc::clone(&fluree),
                index_config: fluree_db_api::server_defaults::default_index_config(),
            },
        );
        let store = fluree.content_store(&worker.storage_namespace().await.unwrap());
        let request_cid = store
            .put(ContentKind::Txn, &envelope.to_bytes().expect("encode"))
            .await
            .expect("store the envelope");
        let entry = enqueued_entry(1, request_cid, BodyKind::JsonLdInsert);
        install_queue(
            &mut *state.write().await,
            "test/db",
            "main",
            vec![entry.clone()],
        );

        for _ in 0..2 {
            assert!(
                matches!(
                    worker.process_entry(entry.clone()).await,
                    Err(WorkerError::Raft(_))
                ),
                "an unanswered publish leaves the entry for the next pass"
            );
        }
        worker
            .process_entry(entry)
            .await
            .expect("the third commit lands");

        let offered = publisher.offered.lock().unwrap().clone();
        assert_eq!(offered.len(), 3, "each pass staged its own commit");
        let (landed, unanswered) = offered.split_last().unwrap();
        assert!(store.get(landed).await.is_ok(), "the head is kept");
        for commit_id in unanswered {
            assert_ne!(commit_id, landed);
            assert!(
                store.get(commit_id).await.is_err(),
                "{commit_id} can no longer land, so it is released"
            );
        }
    }

    /// A worker over `test/db:main` whose replicated fence is `live`,
    /// `frozen` or not, publishing through a [`FencedPublisher`].
    fn fenced_worker(live: u64, frozen: bool) -> (Worker, Arc<FencedPublisher>) {
        let (worker, publisher, _) = fenced_worker_and_state(live, frozen);
        (worker, publisher)
    }

    fn fenced_worker_and_state(
        live: u64,
        frozen: bool,
    ) -> (Worker, Arc<FencedPublisher>, Arc<RwLock<NameServiceState>>) {
        let key = RefKey::new("test/db", "main");
        let mut state = NameServiceState::default();
        state.fences.insert(
            key.clone(),
            crate::raft::state_machine::FenceState {
                fence: live,
                frozen,
                source_branch: None,
                children: 0,
            },
        );
        let publisher = Arc::new(FencedPublisher {
            live: (!frozen).then(|| fluree_db_nameservice::Fence::from_u64(live)),
            ..Default::default()
        });
        let state = Arc::new(RwLock::new(state));
        let worker = Worker::new(
            key,
            SharedState::view_of(Arc::clone(&state)),
            PublishingChannel {
                commits: Arc::clone(&publisher) as _,
                outcomes: Arc::new(NoPoison),
                staged_receipts: Arc::new(StagedReceiptMap::default()),
            },
            StagingContext {
                fluree: Arc::new(fluree_db_api::FlureeBuilder::memory().build_memory()),
                index_config: fluree_db_api::server_defaults::default_index_config(),
            },
        );
        (worker, publisher, state)
    }

    /// A commit staged on a state cached from another activation of the
    /// ledger presents that state's fence, is refused, and is re-staged
    /// rather than published under the live fence.
    #[tokio::test]
    async fn a_stage_on_another_activations_state_is_refused_and_restaged() {
        use fluree_db_nameservice::Fence;
        let (worker, publisher) = fenced_worker(2, false);

        let stale = worker
            .publish_head_advance(cid(1), 5, WriteBasis::fenced(Some(Fence::from_u64(1))))
            .await;
        assert!(matches!(stale, Err(WorkerError::Lagged(_))), "{stale:?}");
        assert_eq!(
            *publisher.presented.lock().unwrap(),
            [Some(Fence::from_u64(1))]
        );

        // Restaged on the live activation's state, it lands.
        worker
            .publish_head_advance(cid(1), 5, WriteBasis::fenced(Some(Fence::from_u64(2))))
            .await
            .unwrap();
    }

    /// A fast-forward merge installs no state to take what its publish
    /// presents from, and a rebased state is the source's: each carries its
    /// target's record as it was prepared against, with the source view's
    /// generation.
    #[tokio::test]
    async fn merges_and_rebases_present_the_target_they_were_prepared_on() {
        let fluree = Arc::new(fluree_db_api::FlureeBuilder::memory().build_memory());
        let doc =
            |id: &str| json!({"@context": {"ex": "http://example.org/"}, "@id": id, "ex:n": 1});
        let main = fluree.create_ledger("test/db").await.unwrap();
        fluree.insert(main, &doc("ex:a")).await.unwrap();
        fluree
            .create_branch("test/db", "dev", None, None)
            .await
            .unwrap();
        let main = fluree.ledger("test/db:main").await.unwrap();
        fluree.insert(main, &doc("ex:b")).await.unwrap();

        let ns = fluree.nameservice();
        let dev = ns.lookup("test/db:dev").await.unwrap().unwrap();
        let source = ns.lookup("test/db:main").await.unwrap().unwrap();
        assert_ne!(
            dev.fence, source.fence,
            "the branches' fences tell them apart"
        );
        let expected = dev
            .write_basis()
            .with_source(&source, source.erasure_generation);

        let worker = Worker::new(
            RefKey::new("test/db", "dev"),
            SharedState::view_of(Arc::new(RwLock::new(NameServiceState::new()))),
            PublishingChannel {
                commits: Arc::new(FencedPublisher::default()),
                outcomes: Arc::new(NoPoison),
                staged_receipts: Arc::new(StagedReceiptMap::default()),
            },
            StagingContext {
                fluree: Arc::clone(&fluree),
                index_config: fluree_db_api::server_defaults::default_index_config(),
            },
        );

        let rebased = worker
            .process_rebase(QueuedRebase {
                strategy: fluree_db_api::ConflictStrategy::default(),
                submission: None,
            })
            .await
            .unwrap();
        assert!(
            matches!(&rebased.receipt, AppliedReceipt::Rebase(r) if r.fast_forward),
            "a fast-forward rebase"
        );
        assert_eq!(rebased.basis, expected);
        drop(rebased);

        let merged = worker
            .process_merge(QueuedMerge {
                source_branch: "main".into(),
                target_branch: Some("dev".into()),
                strategy: fluree_db_api::ConflictStrategy::default(),
                submission: None,
            })
            .await
            .unwrap();
        assert!(
            matches!(&merged.receipt, AppliedReceipt::Merge(m) if m.fast_forward),
            "a fast-forward merge"
        );
        assert!(merged.install.is_none());
        assert_eq!(merged.basis, expected);
    }

    /// A ledger an older release created and no leader of this one has bound
    /// yet cannot be loaded here; the entry waits for the binding instead of
    /// recording a failure under its key. A ledger this release cannot load
    /// for any other reason (fenced, bound, dropped, or under a name it
    /// refuses) fails as before.
    #[tokio::test]
    async fn a_ledger_awaiting_its_binding_waits_rather_than_failing() {
        let stage = |ledger_name: &'static str, prepare: fn(&mut NameServiceState, &RefKey)| async move {
            let key = RefKey::new(ledger_name, "main");
            let mut state = NameServiceState::default();
            state.ledgers.insert(
                ledger_name.into(),
                crate::raft::state_machine::LedgerRecord {
                    created_at_millis: 1,
                    created_index: 1,
                    branches: vec!["main".into()],
                },
            );
            prepare(&mut state, &key);
            let worker = Worker::new(
                key,
                SharedState::view_of(Arc::new(RwLock::new(state))),
                PublishingChannel {
                    commits: Arc::new(FencedPublisher::default()) as _,
                    outcomes: Arc::new(NoPoison),
                    staged_receipts: Arc::new(StagedReceiptMap::default()),
                },
                StagingContext {
                    fluree: Arc::new(fluree_db_api::FlureeBuilder::memory().build_memory()),
                    index_config: fluree_db_api::server_defaults::default_index_config(),
                },
            );
            let QueuedRequest::Transact(transact) = sample_transact_envelope() else {
                unreachable!()
            };
            match worker.stage_and_persist(*transact).await {
                Err(e) => e,
                Ok(_) => panic!("{ledger_name}: the ledger does not load here"),
            }
        };

        let unbound = stage("test/legacy", |_, _| {}).await;
        assert!(
            matches!(unbound, WorkerError::AwaitingBinding(_)),
            "{unbound:?}"
        );

        let fenced = stage("test/fenced", |state, key| {
            state.fences.insert(
                key.clone(),
                crate::raft::state_machine::FenceState {
                    fence: 7,
                    frozen: false,
                    source_branch: None,
                    children: 0,
                },
            );
        })
        .await;
        assert!(matches!(fenced, WorkerError::Transient(_)), "{fenced:?}");

        let bound = stage("test/bound", |state, key| {
            state.bindings.insert(
                key.ledger_name.clone(),
                crate::raft::state_machine::VersionedJson {
                    version: 1,
                    json: Some(r#"{"instance":"01JB8ZK4X5Y6Z7A8B9C0D1E2F3"}"#.into()),
                },
            );
        })
        .await;
        assert!(matches!(bound, WorkerError::Transient(_)), "{bound:?}");

        let refused = stage("test/at@name", |_, _| {}).await;
        assert!(matches!(refused, WorkerError::Transient(_)), "{refused:?}");

        let dropped = stage("test/dropped", |state, key| {
            state.retracted.insert(key.clone());
        })
        .await;
        assert!(matches!(dropped, WorkerError::Transient(_)), "{dropped:?}");
    }

    /// A revert, push, merge or rebase on a ledger awaiting its binding
    /// waits for it as a transaction does, rather than recording a failure
    /// under its key.
    #[tokio::test]
    async fn every_kind_on_a_ledger_awaiting_its_binding_waits() {
        let mut state = NameServiceState::default();
        state.ledgers.insert(
            "test/legacy".into(),
            crate::raft::state_machine::LedgerRecord {
                created_at_millis: 1,
                created_index: 1,
                branches: vec!["main".into()],
            },
        );
        let worker = Worker::new(
            RefKey::new("test/legacy", "main"),
            SharedState::view_of(Arc::new(RwLock::new(state))),
            PublishingChannel {
                commits: Arc::new(FencedPublisher::default()) as _,
                outcomes: Arc::new(NoPoison),
                staged_receipts: Arc::new(StagedReceiptMap::default()),
            },
            StagingContext {
                fluree: Arc::new(fluree_db_api::FlureeBuilder::memory().build_memory()),
                index_config: fluree_db_api::server_defaults::default_index_config(),
            },
        );
        let strategy = fluree_db_api::ConflictStrategy::default;
        // The node that accepted the push stored its commit before enqueueing.
        let stored = worker
            .staging
            .fluree
            .content_store(&worker.storage_namespace().await.unwrap())
            .put(ContentKind::Commit, b"a pushed commit")
            .await
            .unwrap();
        let push = QueuedPush {
            commit_cids: vec![stored],
            blobs: HashMap::new(),
            governance: GovernanceOptions::default(),
            submission: None,
        };
        let outcomes = [
            (
                "revert",
                worker
                    .process_revert(QueuedRevert {
                        selection: fluree_db_api::RevertSelection::single(
                            fluree_db_api::CommitRef::Exact(cid(1)),
                        ),
                        strategy: fluree_db_api::ConflictStrategy::Abort,
                        submission: None,
                    })
                    .await
                    .err(),
            ),
            ("push", worker.process_push(push).await.err()),
            (
                "merge",
                worker
                    .process_merge(QueuedMerge {
                        source_branch: "dev".into(),
                        target_branch: Some("main".into()),
                        strategy: strategy(),
                        submission: None,
                    })
                    .await
                    .err(),
            ),
            (
                "rebase",
                worker
                    .process_rebase(QueuedRebase {
                        strategy: strategy(),
                        submission: None,
                    })
                    .await
                    .err(),
            ),
        ];
        for (kind, outcome) in outcomes {
            // The ledger does not load, rather than anything about the request.
            assert!(
                matches!(&outcome, Some(WorkerError::AwaitingBinding(message))
                    if message.to_lowercase().contains("not found")),
                "{kind}: {outcome:?}"
            );
        }
    }

    /// An entry waiting at the queue front is staged again once its branch's
    /// index moves, and otherwise only every [`WAIT_RESTAGE_INTERVAL`]. It
    /// stops waiting once it is no longer at the front.
    #[tokio::test(start_paused = true)]
    async fn a_waiting_entry_restages_on_a_new_index_and_stops_once_cleared() {
        let (worker, _, state) = fenced_worker_and_state(1, false);
        let key = RefKey::new("test/db", "main");
        let set_index = |state: &mut NameServiceState, t: i64| {
            state.refs.insert(
                key.clone(),
                crate::raft::state_machine::RefEntry {
                    head: cid(1),
                    t: 5,
                    last_advanced_at_millis: 1,
                    last_advanced_index: 1,
                    index: Some(crate::raft::state_machine::IndexState { head: cid(2), t }),
                    source_branch: None,
                    branches: 0,
                },
            );
        };
        {
            let mut state = state.write().await;
            set_index(&mut state, 2);
            state.queues.insert(
                key.clone(),
                VecDeque::from([enqueued_entry(7, cid(3), BodyKind::JsonLdInsert)]),
            );
        }
        let signal = || async { wait_signal(&*state.read().await, &key) };

        let started = tokio::time::Instant::now();
        assert!(worker.wait_to_restage(7, signal().await).await);
        assert!(
            started.elapsed() >= WAIT_RESTAGE_INTERVAL,
            "nothing changed: {:?}",
            started.elapsed()
        );

        let staged_at = signal().await;
        let started = tokio::time::Instant::now();
        let waiting = worker.wait_to_restage(7, staged_at);
        let publish = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            set_index(&mut *state.write().await, 4);
        };
        let (restage, ()) = tokio::join!(waiting, publish);
        assert!(restage);
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "{:?}",
            started.elapsed()
        );

        let staged_at = signal().await;
        let waiting = worker.wait_to_restage(7, staged_at);
        let clear = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            state.write().await.queues.remove(&key);
        };
        let (restage, ()) = tokio::join!(waiting, clear);
        assert!(!restage, "a cleared entry is not staged again");
    }

    /// A branch frozen since takes no commit: the entry is poisoned, not
    /// re-staged forever.
    #[tokio::test]
    async fn a_commit_to_a_frozen_branch_is_poisoned() {
        let (worker, _) = fenced_worker(2, true);
        let frozen = worker
            .publish_head_advance(
                cid(1),
                5,
                WriteBasis::fenced(Some(fluree_db_nameservice::Fence::from_u64(2))),
            )
            .await;
        assert!(
            matches!(&frozen, Err(WorkerError::Stage(reason)) if matches!(**reason, PoisonReason::LedgerNotFound { .. })),
            "{frozen:?}"
        );
    }

    #[test]
    fn check_envelope_kind_rejects_mismatched_pair() {
        // Transact envelope marked as Pushed
        assert!(check_envelope_kind(BodyKind::Pushed, &sample_transact_envelope()).is_err());
        // Push envelope marked as a JSON-LD insert
        assert!(check_envelope_kind(BodyKind::JsonLdInsert, &sample_push_envelope()).is_err());
    }

    fn enqueued_entry(queue_id: u64, request_cid: ContentId, kind: BodyKind) -> QueueEntry {
        QueueEntry {
            queue_id,
            enqueued_index: 1,
            enqueued_at_millis: 1_000,
            idempotency: Some(IdempotencyCacheKey::new(
                "test/db",
                IdempotencyKey::new("k1").expect("test key fits cap"),
            )),
            body_cid: request_cid.clone(),
            request_cid,
            body_kind: kind,
        }
    }

    fn install_queue(
        state: &mut NameServiceState,
        ledger_id: &str,
        branch: &str,
        entries: Vec<QueueEntry>,
    ) {
        state
            .queues
            .insert(RefKey::new(ledger_id, branch), VecDeque::from(entries));
    }

    /// Replicates the per-branch peek logic in [`Worker::snapshot_front`]
    /// against a bare `SharedState`. Lets us exercise the queue-front
    /// invariants without wiring up Raft + Fluree.
    async fn snapshot_front_for_test(state: &SharedState, ref_key: &RefKey) -> Option<QueueEntry> {
        let state = state.read().await;
        state
            .queues
            .get(ref_key)
            .and_then(|queue| queue.front().cloned())
    }

    /// Drive [`ownership`]'s desired set through the same lock
    /// acquisition the supervisor's async wrapper does. Reads
    /// `worker_eligible_voters` from the shared state when populated;
    /// otherwise uses `fallback_voters` (the test stand-in for raft
    /// membership).
    async fn desired_owners_under_lock(
        shared: &SharedState,
        id: NodeId,
        fallback_voters: &[NodeId],
    ) -> HashSet<RefKey> {
        let state = shared.read().await;
        ownership(&state, id, fallback_voters, []).0
    }

    /// A branch whose queue drained keeps its running worker while this
    /// node owns it; one owned elsewhere does not. Neither is desired:
    /// nothing spawns for a branch without a queue.
    #[tokio::test]
    async fn a_drained_branch_keeps_its_running_worker_while_owned_here() {
        let mut state = NameServiceState::default();
        install_queue(
            &mut state,
            "test/db",
            "queued",
            vec![enqueued_entry(7, cid(1), BodyKind::JsonLdInsert)],
        );
        state.worker_eligible_voters = [1, 2].into_iter().collect();
        let voters = [1u64, 2];
        let owned_by = |id: NodeId| {
            (0..)
                .map(|i| RefKey::new("test/db", format!("drained-{i}")))
                .find(|key| owner(key, &voters) == Some(id))
                .unwrap()
        };
        let (mine, theirs) = (owned_by(1), owned_by(2));
        let queued = RefKey::new("test/db", "queued");
        let running = [mine.clone(), theirs.clone(), queued.clone()];

        let (desired, kept) = ownership(&state, 1, &[], &running);
        let (expected_desired, expected_kept) = if owner(&queued, &voters) == Some(1) {
            (HashSet::from([queued]), HashSet::from([mine]))
        } else {
            (HashSet::new(), HashSet::from([mine]))
        };
        assert_eq!(desired, expected_desired);
        assert_eq!(kept, expected_kept, "{theirs:?} is owned elsewhere");
    }

    /// A worker whose branch has no queue returns once it has stayed
    /// without one for [`IDLE_EXIT`], and not before.
    #[tokio::test(start_paused = true)]
    async fn a_worker_returns_once_its_branch_stays_without_a_queue() {
        let (worker, _) = fenced_worker(1, false);
        let run = tokio::spawn(worker.run());
        tokio::time::sleep(IDLE_EXIT - POLL_INTERVAL * 2).await;
        assert!(!run.is_finished(), "returned before IDLE_EXIT");
        tokio::time::timeout(POLL_INTERVAL * 4, run)
            .await
            .expect("returned once idle")
            .expect("ran to completion");
    }

    /// An idle worker waits on its wake and reads no replicated state
    /// meanwhile: nothing of its is queued on that state's lock, which every
    /// apply takes for writing.
    #[tokio::test(start_paused = true)]
    async fn an_idle_worker_reads_no_state_until_woken() {
        let (worker, _, state) = fenced_worker_and_state(1, false);
        let run = tokio::spawn(worker.run());
        tokio::time::sleep(POLL_INTERVAL / 2).await;

        let applying = state.write().await;
        tokio::time::sleep(IDLE_EXIT / 2).await;
        // Releasing the lock hands it to a read already queued.
        drop(applying);
        assert!(
            state.try_write().is_ok(),
            "an idle worker read the state between wakes"
        );
        run.abort();
    }

    /// Teardown takes a worker whose branch moved elsewhere and reaps a
    /// finished one kept for a drained branch; a live worker kept for a
    /// drained branch, and a desired one, keep running.
    #[tokio::test]
    async fn teardown_spares_a_live_worker_kept_for_a_drained_branch() {
        use std::future::pending;

        let finished = tokio::spawn(async {});
        while !finished.is_finished() {
            tokio::task::yield_now().await;
        }
        let key = |name: &str| RefKey::new("ledger", name);
        let mut workers = HashMap::new();
        workers.insert(key("desired"), tokio::spawn(pending::<()>()));
        workers.insert(key("drained"), tokio::spawn(pending::<()>()));
        workers.insert(key("idle-exited"), finished);
        workers.insert(key("moved"), tokio::spawn(pending::<()>()));
        let desired = HashSet::from([key("desired")]);
        let kept = HashSet::from([key("drained"), key("idle-exited")]);

        let mut torn_down = super::workers_to_tear_down(&workers, &desired, &kept);
        torn_down.sort_by(|a, b| a.branch.cmp(&b.branch));
        assert_eq!(torn_down, [key("idle-exited"), key("moved")]);

        for (_, handle) in workers.drain() {
            handle.abort();
        }
    }

    /// A worker only ever takes the front of its own branch — never
    /// the second entry, never another branch's entry.
    #[tokio::test]
    async fn snapshot_front_returns_only_this_branches_front() {
        let mut state = NameServiceState::default();
        install_queue(
            &mut state,
            "test/db",
            "main",
            vec![
                enqueued_entry(7, cid(1), BodyKind::JsonLdInsert),
                enqueued_entry(8, cid(2), BodyKind::JsonLdInsert),
            ],
        );
        install_queue(
            &mut state,
            "test/db",
            "feature",
            vec![enqueued_entry(9, cid(3), BodyKind::Sparql)],
        );
        let shared = SharedState::view_of(Arc::new(RwLock::new(state)));

        let main_front = snapshot_front_for_test(&shared, &RefKey::new("test/db", "main"))
            .await
            .expect("main has a front");
        assert_eq!(main_front.queue_id, 7);

        let feature_front = snapshot_front_for_test(&shared, &RefKey::new("test/db", "feature"))
            .await
            .expect("feature has a front");
        assert_eq!(feature_front.queue_id, 9);
    }

    /// Empty queues and unknown branches both yield `None` — the
    /// worker treats them identically (sleep and re-poll).
    #[tokio::test]
    async fn snapshot_front_is_none_when_empty_or_missing() {
        let mut state = NameServiceState::default();
        install_queue(&mut state, "test/db", "empty", vec![]);
        let shared = SharedState::view_of(Arc::new(RwLock::new(state)));

        assert!(
            snapshot_front_for_test(&shared, &RefKey::new("test/db", "empty"))
                .await
                .is_none(),
            "empty queue has no front"
        );
        assert!(
            snapshot_front_for_test(&shared, &RefKey::new("test/db", "missing"))
                .await
                .is_none(),
            "absent ref_key has no front"
        );
    }

    /// On a single-voter cluster every branch is owned by the sole
    /// voter — supervisor running on that node claims them all.
    #[tokio::test]
    async fn supervisor_owns_every_branch_when_alone() {
        let mut state = NameServiceState::default();
        install_queue(
            &mut state,
            "test/db",
            "main",
            vec![enqueued_entry(7, cid(1), BodyKind::JsonLdInsert)],
        );
        install_queue(&mut state, "test/db", "feature", vec![]);
        let shared = SharedState::view_of(Arc::new(RwLock::new(state)));

        let desired = desired_owners_under_lock(&shared, 1, &[1]).await;
        assert_eq!(desired.len(), 2);
        assert!(desired.contains(&RefKey::new("test/db", "main")));
        assert!(desired.contains(&RefKey::new("test/db", "feature")));
    }

    /// On a multi-voter cluster ownership is partitioned: this node
    /// claims only the subset of branches whose rendezvous owner
    /// resolves to it. The complement is empty for branches owned by
    /// peers.
    #[tokio::test]
    async fn supervisor_owns_only_its_partition_share() {
        let mut state = NameServiceState::default();
        for i in 0..50 {
            install_queue(&mut state, "test/db", &format!("branch-{i}"), vec![]);
        }
        let shared = SharedState::view_of(Arc::new(RwLock::new(state)));
        let voters = vec![1u64, 2, 3, 4];

        let mut union = HashSet::new();
        for id in &voters {
            let mine = desired_owners_under_lock(&shared, *id, &voters).await;
            // Every claimed branch must belong to exactly one node.
            for k in &mine {
                assert!(
                    union.insert(k.clone()),
                    "branch {k:?} claimed by two voters"
                );
            }
        }
        assert_eq!(
            union.len(),
            50,
            "every branch must be claimed by exactly one voter"
        );
    }

    /// Empty voter set (cluster not yet bootstrapped or all voters
    /// dropped) → no branch resolves an owner, so the supervisor
    /// claims nothing rather than crashing on the empty hash input.
    #[tokio::test]
    async fn supervisor_claims_nothing_with_empty_voter_set() {
        let mut state = NameServiceState::default();
        install_queue(
            &mut state,
            "test/db",
            "main",
            vec![enqueued_entry(7, cid(1), BodyKind::JsonLdInsert)],
        );
        let shared = SharedState::view_of(Arc::new(RwLock::new(state)));

        let desired = desired_owners_under_lock(&shared, 1, &[]).await;
        assert!(desired.is_empty());
    }

    /// When `worker_eligible_voters` is populated, ownership ranks
    /// against that set — the fallback raft membership is ignored.
    /// Verifies the supervisor honors the leader's monitor demoting
    /// voter 3, even though raft still configures it as a voter.
    #[tokio::test]
    async fn supervisor_ranks_against_worker_eligible_voters_when_populated() {
        let mut state = NameServiceState::default();
        for i in 0..50 {
            install_queue(&mut state, "test/db", &format!("branch-{i}"), vec![]);
        }
        // Configured = {1, 2, 3}, but the monitor demoted 3 — so
        // only {1, 2} should host workers, and 3 must own nothing.
        state.configured_voters = [1, 2, 3].into_iter().collect();
        state.worker_eligible_voters = [1, 2].into_iter().collect();
        let shared = SharedState::view_of(Arc::new(RwLock::new(state)));
        let fallback = vec![1u64, 2, 3];

        // The demoted voter claims nothing despite still being in
        // the fallback list.
        let demoted_share = desired_owners_under_lock(&shared, 3, &fallback).await;
        assert!(
            demoted_share.is_empty(),
            "demoted voter must not own any branches"
        );

        // The remaining eligible voters partition every branch
        // between them — nothing strands on the demoted voter.
        let voter_1 = desired_owners_under_lock(&shared, 1, &fallback).await;
        let voter_2 = desired_owners_under_lock(&shared, 2, &fallback).await;
        let union: HashSet<RefKey> = voter_1.union(&voter_2).cloned().collect();
        assert_eq!(
            union.len(),
            50,
            "every branch must be claimed by exactly one eligible voter"
        );
        assert!(
            voter_1.is_disjoint(&voter_2),
            "no branch is double-claimed by two eligible voters"
        );
    }

    /// When `worker_eligible_voters` is empty (fresh boot, snapshot
    /// predating the field), the supervisor falls back to the raft
    /// membership input. Demonstrates the supervisor stays
    /// functional during the initial window before any
    /// membership-apply has populated the replicated set.
    #[tokio::test]
    async fn supervisor_falls_back_to_membership_when_eligible_set_empty() {
        let mut state = NameServiceState::default();
        for i in 0..20 {
            install_queue(&mut state, "test/db", &format!("branch-{i}"), vec![]);
        }
        // `worker_eligible_voters` deliberately left empty.
        let shared = SharedState::view_of(Arc::new(RwLock::new(state)));
        let fallback = vec![1u64, 2, 3];

        // Each of the three fallback voters covers a share of the
        // 20 branches, and they partition the full set.
        let mut union = HashSet::new();
        for id in &fallback {
            let mine = desired_owners_under_lock(&shared, *id, &fallback).await;
            for k in &mine {
                assert!(
                    union.insert(k.clone()),
                    "branch {k:?} claimed twice during fallback"
                );
            }
        }
        assert_eq!(union.len(), 20);
    }

    /// When `worker_eligible_voters` is populated but a voter not
    /// in the configured-voter input asks for its share, it gets
    /// nothing — the eligible set is authoritative regardless of
    /// what the caller passes as fallback.
    #[tokio::test]
    async fn supervisor_demoted_voter_claims_nothing_even_in_fallback() {
        let mut state = NameServiceState::default();
        install_queue(
            &mut state,
            "test/db",
            "main",
            vec![enqueued_entry(7, cid(1), BodyKind::JsonLdInsert)],
        );
        state.worker_eligible_voters = [1, 2].into_iter().collect();
        let shared = SharedState::view_of(Arc::new(RwLock::new(state)));
        // Voter 3 is in the fallback, but not in the eligible set.
        let desired = desired_owners_under_lock(&shared, 3, &[1, 2, 3]).await;
        assert!(desired.is_empty());
    }

    /// `abort_and_await` must return only after every aborted task
    /// has reached its `Drop`. Without that property, the
    /// supervisor's `reconcile_workers` could respawn a worker for
    /// a `RefKey` while the previous task is still in-flight on
    /// the shared `StagedReceiptMap`. The test stands in for the
    /// supervisor's contract: park a fleet of tasks on a never-
    /// resolving future, have each one decrement an `AliveGuard`
    /// in Drop, abort+await them as a batch, and assert the
    /// counter is back to zero by the time the await returns.
    #[tokio::test]
    async fn abort_and_await_waits_for_every_task_to_drop() {
        use std::future::pending;
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct AliveGuard(Arc<AtomicUsize>);
        impl Drop for AliveGuard {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }

        let alive = Arc::new(AtomicUsize::new(0));
        let handles: Vec<JoinHandle<()>> = (0..4)
            .map(|_| {
                alive.fetch_add(1, Ordering::SeqCst);
                let guard = AliveGuard(Arc::clone(&alive));
                tokio::spawn(async move {
                    let _g = guard;
                    pending::<()>().await;
                })
            })
            .collect();
        // Sanity check: every spawned task is alive before we
        // touch them. If this fails, the test setup is broken
        // and the assertion below would be misleading.
        assert_eq!(alive.load(Ordering::SeqCst), 4);

        super::abort_and_await(handles).await;

        assert_eq!(
            alive.load(Ordering::SeqCst),
            0,
            "every aborted task's Drop must run before abort_and_await returns"
        );
    }

    /// Without [`drain_dead_workers`], a worker that exited (panic
    /// outside `catch_unwind`, an `unreachable!()` arm tripping, the
    /// poison-publish path panicking under future invariants slip)
    /// would leave a finished [`JoinHandle`] in the supervisor's map,
    /// and the next `reconcile_workers` tick would skip respawning
    /// because `contains_key` is true. This test pins the helper:
    /// a finished handle for a still-desired branch is drained out
    /// so the spawn pass can replace it; a finished handle for a
    /// branch that's no longer desired is left for the teardown
    /// pass; a still-running handle is left alone.
    #[tokio::test]
    async fn drain_dead_workers_drains_only_finished_handles_for_desired_keys() {
        use crate::raft::state_machine::RefKey;
        use std::future::pending;

        // Spawn a task that returns immediately so its handle is
        // finished by the time we inspect it.
        let dead_desired = tokio::spawn(async {});
        let dead_undesired = tokio::spawn(async {});
        while !dead_desired.is_finished() || !dead_undesired.is_finished() {
            tokio::task::yield_now().await;
        }
        // Spawn a task that never resolves so its handle stays
        // unfinished — proves the helper doesn't touch live workers.
        let alive_desired = tokio::spawn(pending::<()>());

        let key_dead = RefKey::new("ledger", "dead");
        let key_undesired = RefKey::new("ledger", "undesired");
        let key_alive = RefKey::new("ledger", "alive");
        let mut workers = HashMap::new();
        workers.insert(key_dead.clone(), dead_desired);
        workers.insert(key_undesired.clone(), dead_undesired);
        workers.insert(key_alive.clone(), alive_desired);
        let desired = HashSet::from([key_dead.clone(), key_alive.clone()]);

        let drained = super::drain_dead_workers(&mut workers, &desired);

        assert_eq!(drained.len(), 1, "only the desired+dead handle drains");
        assert!(
            !workers.contains_key(&key_dead),
            "dead+desired handle removed so spawn pass can replace it"
        );
        assert!(
            workers.contains_key(&key_undesired),
            "dead+undesired handle stays for teardown pass"
        );
        assert!(workers.contains_key(&key_alive), "alive handle untouched");

        // Cleanup so the pending task doesn't leak into other tests.
        workers.remove(&key_alive).unwrap().abort();
        workers.remove(&key_undesired);
    }

    /// `StashGuard` removes the receipt when the guard goes out of
    /// scope. This is the load-bearing property for the abort case:
    /// if a worker is aborted between the stash and the propose
    /// completing, the future is dropped, all locals drop, the
    /// guard's `Drop` fires, and the receipt is cleaned up.
    #[tokio::test]
    async fn stash_guard_removes_receipt_on_drop() {
        use crate::raft::staged_receipt::{
            AppliedReceipt, StagedReceiptMap, StashGuard, TransactApplied,
        };
        use crate::raft::state_machine::RefKey;
        use fluree_db_api::{ContentId, ContentKind};

        let map = StagedReceiptMap::new();
        let receipt = AppliedReceipt::Transact(TransactApplied {
            commit_id: ContentId::new(ContentKind::Commit, &[1]),
            commit_t: 10,
            flake_count: 0,
            tally: None,
        });

        {
            let _guard = StashGuard::stash(&map, 42, RefKey::new("test/db", "main"), receipt);
            assert_eq!(map.len(), 1, "stash should populate the map");
        }
        assert_eq!(
            map.len(),
            0,
            "scope exit must drop the guard and clean the stash"
        );
    }

    /// Even when an unrelated path has already consumed the
    /// receipt (the state-machine adapter on apply, or the
    /// cross-node forward's pre-post take), the guard's `Drop` must
    /// be a safe no-op rather than panic or corrupt the map.
    #[tokio::test]
    async fn stash_guard_drop_is_idempotent_after_external_take() {
        use crate::raft::staged_receipt::{
            AppliedReceipt, StagedReceiptMap, StashGuard, TransactApplied,
        };
        use crate::raft::state_machine::RefKey;
        use fluree_db_api::{ContentId, ContentKind};

        let map = StagedReceiptMap::new();
        let receipt = AppliedReceipt::Transact(TransactApplied {
            commit_id: ContentId::new(ContentKind::Commit, &[1]),
            commit_t: 10,
            flake_count: 0,
            tally: None,
        });

        {
            let _guard = StashGuard::stash(&map, 42, RefKey::new("test/db", "main"), receipt);
            // Simulate the adapter / via-leader path taking the
            // receipt before the guard drops.
            assert!(map.take(42).is_some());
            assert_eq!(map.len(), 0);
        }
        // Guard's Drop ran on the empty slot — still empty, no
        // panic, no side effects.
        assert_eq!(map.len(), 0);
    }
}
