//! Indexer orchestration helpers
//!
//! This module provides utilities for coordinating index operations:
//!
//! - `IndexerHandle`: A coalescing request handler for index operations
//!
//! # Trait Bounds
//!
//! The orchestrator requires storage to implement `Storage + Send + Sync`
//! because it uses the unified indexing pipeline (`build_index_for_ledger`) which
//! can fall back to batched rebuild with checkpoint cleanup.
//!
//! # Thread Safety Note
//!
//! While storage must be `Send + Sync`, the background indexer worker is designed
//! for single-threaded async contexts. For multi-threaded usage:
//!
//! 1. Use `tokio::task::spawn_local` with a `LocalSet`
//! 2. Run indexing in a dedicated single-threaded runtime
//! 3. Use `build_index_for_ledger` directly in your own async context
//!
//! # Example: Simple Coalescing Pattern
//!
//! ```ignore
//! use tokio::sync::watch;
//!
//! // Create a watch channel for coalescing
//! let (tx, mut rx) = watch::channel::<Option<String>>(None);
//!
//! // Trigger indexing (latest ledger_id wins)
//! tx.send(Some("mydb:main".to_string())).ok();
//!
//! // In your indexing loop (running in a LocalSet or dedicated runtime):
//! loop {
//!     if rx.changed().await.is_err() { break; }
//!     let ledger_id = rx.borrow_and_update().clone();
//!     if let Some(ledger_id) = ledger_id {
//!         let result = build_index_for_ledger(&storage, &ns, &ledger_id, config.clone()).await;
//!         // handle result...
//!     }
//! }
//! ```

use crate::config::IndexerConfig;
use crate::error::Result;
use crate::fence::{BuildTicket as FenceTicket, FenceError, HeldWindow, IndexFence, WindowKind};
use crate::{publish_index_result, IndexResult};
#[cfg(feature = "embedded-orchestrator")]
use fluree_db_core::Storage;
use fluree_db_core::StorageBackend;
use fluree_db_core::{LedgerId, LedgerName, StorageNamespace};
use fluree_db_nameservice::{
    IndexingNameService, LedgerEventBus, NameServiceEvent, NsRecord, SubscriptionScope,
};
use futures::FutureExt;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::broadcast;
use tokio::sync::{oneshot, watch, Mutex, Notify, Semaphore};
use tokio::task::JoinHandle;
use tracing::{debug, error, info, warn};

/// Exponential indexing-retry backoff: `100ms * 2^retry_count`, capped at 30s.
/// Matches `schedule_retry` so every retry path backs off consistently instead
/// of hot-spinning at a fixed interval (e.g. the "nameservice reports index_t
/// but no index_head_id" gate, plausible on slow / eventually-consistent S3).
fn retry_backoff(retry_count: u32) -> Duration {
    let exp = retry_count.min(20);
    let factor = 1u64.checked_shl(exp).unwrap_or(u64::MAX);
    Duration::from_millis(100u64.saturating_mul(factor).min(30_000))
}

tokio::task_local! {
    static INDEX_REQUEST_CORRELATION: IndexRequestCorrelation;
}

/// Lightweight request correlation copied from the triggering request.
///
/// The background index worker keeps only these copied fields so it can emit
/// correlated logs without holding the original request span open.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IndexRequestCorrelation {
    /// Request identifier extracted from ingress headers.
    pub request_id: Option<String>,
    /// Trace identifier extracted from distributed tracing context.
    pub trace_id: Option<String>,
    /// High-level operation that queued the indexing work.
    pub operation: Option<String>,
}

impl IndexRequestCorrelation {
    /// Create a correlation payload, skipping absent values.
    pub fn new(
        request_id: Option<impl Into<String>>,
        trace_id: Option<impl Into<String>>,
        operation: Option<impl Into<String>>,
    ) -> Self {
        Self {
            request_id: request_id.map(Into::into),
            trace_id: trace_id.map(Into::into),
            operation: operation.map(Into::into),
        }
    }
}

/// Run a future with request correlation available to background triggers.
pub async fn with_index_request_correlation<Fut>(
    correlation: IndexRequestCorrelation,
    future: Fut,
) -> Fut::Output
where
    Fut: Future,
{
    INDEX_REQUEST_CORRELATION.scope(correlation, future).await
}

/// Return the request correlation copied onto the current task, if any.
pub fn current_index_request_correlation() -> Option<IndexRequestCorrelation> {
    INDEX_REQUEST_CORRELATION.try_with(Clone::clone).ok()
}

// =============================================================================
// Indexing Status & Completion Types
// =============================================================================

/// Outcome of waiting for indexing (terminal result)
#[derive(Debug, Clone)]
pub enum IndexOutcome {
    /// Indexing reached the required t (or beyond)
    Completed {
        /// The t that was indexed to
        index_t: i64,
        /// Content identifier of the index root
        root_id: Option<fluree_db_core::ContentId>,
        /// Total fuel charged for the build that satisfied this waiter.
        /// `Some(0.0)` when no work was needed (the waiter was satisfied by
        /// an already-published index); `Some(N)` for a build that ran;
        /// `None` only if fuel tracking was disabled for this orchestrator.
        /// Coalesced waiters all receive the fuel total for the single build
        /// that satisfied them.
        fuel: Option<f64>,
    },
    /// Indexing failed after retries exhausted or fatal error
    Failed(String),
    /// Request was cancelled before satisfaction
    Cancelled,
}

/// Point-in-time snapshot of indexing status for a ledger
#[derive(Debug, Clone)]
pub struct IndexStatusSnapshot {
    /// Current phase
    pub phase: IndexPhase,
    /// Minimum t needed (coalesced from all pending requests)
    pub pending_min_t: Option<i64>,
    /// Last successfully indexed t (from nameservice or last success)
    pub last_index_t: i64,
    /// Last error message (if any)
    pub last_error: Option<String>,
    /// Number of waiters currently attached
    pub waiter_count: usize,
    /// The last build stopped on committed data it cannot index
    /// ([`IndexerError::Unindexable`](crate::IndexerError::Unindexable)), and
    /// `last_error` says why. The same build would stop the same way, so no
    /// implicit trigger (a commit, a push, a published commit, a catch-up
    /// sweep) starts one. An explicit request
    /// ([`IndexerHandle::trigger_explicit`]), a reindex that succeeds,
    /// dropping the ledger through this worker ([`IndexerHandle::cancel`]),
    /// or a restart clears it. So does a newer index that any process
    /// publishes for the ledger, once the periodic re-sweep sees it: that
    /// needs catch-up sweeps (`IndexerConfig::catchup_sweeps_enabled` and a
    /// non-zero `catchup_interval`), which a worker whose sweeps another
    /// worker in the process owns does not run. A drop by another process is
    /// seen the same way, once the re-created ledger's index passes the
    /// halted one.
    pub halted: bool,
}

/// Phase of indexing for a ledger
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexPhase {
    /// No pending work
    Idle,
    /// Work is queued but not yet started
    Pending,
    /// Currently being indexed
    InProgress,
}

/// Handle to wait for indexing completion
///
/// Resolves when `index_t >= min_t` (the predicate is satisfied),
/// or when the request fails or is cancelled.
pub struct IndexCompletion {
    receiver: oneshot::Receiver<IndexOutcome>,
}

impl IndexCompletion {
    /// Wait for indexing to satisfy the min_t predicate (or fail/cancel)
    pub async fn wait(self) -> IndexOutcome {
        self.receiver.await.unwrap_or(IndexOutcome::Cancelled)
    }

    /// Non-blocking check - returns None if not yet complete
    pub fn try_get(&mut self) -> Option<IndexOutcome> {
        match self.receiver.try_recv() {
            Ok(outcome) => Some(outcome),
            Err(oneshot::error::TryRecvError::Empty) => None,
            Err(oneshot::error::TryRecvError::Closed) => Some(IndexOutcome::Cancelled),
        }
    }
}

impl std::fmt::Debug for IndexCompletion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IndexCompletion").finish_non_exhaustive()
    }
}

// =============================================================================
// Internal Per-Ledger State
// =============================================================================

/// Internal per-ledger tracking state
#[derive(Debug)]
struct LedgerIndexState {
    /// Coalesced minimum t needed from all triggers
    pending_min_t: Option<i64>,
    /// Waiters: (min_t they need, sender to notify)
    waiters: Vec<(i64, oneshot::Sender<IndexOutcome>)>,
    /// Current phase
    phase: IndexPhase,
    /// Last successful index_t
    last_index_t: i64,
    /// Last error message
    last_error: Option<String>,
    /// Cancelled flag - prevents retries, resolves unsatisfied waiters
    cancelled: bool,
    /// Retry tracking
    retry_count: u32,
    /// When to retry next (if in backoff)
    next_retry_at: Option<tokio::time::Instant>,
    /// `Some(index_t)`: halted (see [`IndexStatusSnapshot::halted`]), with
    /// the nameservice `index_t` the failed build started from. A newer index
    /// published by any process lifts the halt when the catch-up re-sweep
    /// sees it ([`TriggerHandle::clear_superseded_halts`]).
    halted: Option<i64>,
}

impl Default for LedgerIndexState {
    fn default() -> Self {
        Self {
            pending_min_t: None,
            waiters: Vec::new(),
            phase: IndexPhase::Idle,
            last_index_t: 0,
            last_error: None,
            cancelled: false,
            retry_count: 0,
            next_retry_at: None,
            halted: None,
        }
    }
}

impl LedgerIndexState {
    /// Create a snapshot of the current state
    fn snapshot(&self) -> IndexStatusSnapshot {
        IndexStatusSnapshot {
            phase: self.phase,
            pending_min_t: self.pending_min_t,
            last_index_t: self.last_index_t,
            last_error: self.last_error.clone(),
            waiter_count: self.waiters.len(),
            halted: self.halted.is_some(),
        }
    }

    /// Resolve all waiters whose min_t is <= threshold_t
    fn resolve_waiters_below(&mut self, threshold_t: i64, outcome: IndexOutcome) {
        let (satisfied, remaining): (Vec<_>, Vec<_>) = self
            .waiters
            .drain(..)
            .partition(|(min_t, _)| *min_t <= threshold_t);

        for (_min_t, sender) in satisfied {
            let _ = sender.send(outcome.clone());
        }
        self.waiters = remaining;
    }

    /// Recalculate pending_min_t from remaining waiters
    fn recalculate_pending_min_t(&mut self) {
        self.pending_min_t = self.waiters.iter().map(|(min_t, _)| *min_t).min();
        if self.pending_min_t.is_none() {
            self.phase = IndexPhase::Idle;
            // An Idle ledger has nothing to retry; a lingering deadline here
            // would otherwise keep waking (and hot-spin) the worker loop —
            // see `is_processable` and the retry-deadline computation in run().
            self.next_retry_at = None;
        }
    }

    /// Check if there's any pending work
    fn has_pending_work(&self) -> bool {
        self.pending_min_t.is_some() || !self.waiters.is_empty()
    }

    /// True when the worker should act on this ledger: it has pending work
    /// that hasn't been cancelled. This is the single eligibility predicate
    /// shared by BOTH the retry-deadline computation and the per-tick
    /// processing scan in `run()`, so they can never diverge. A stale
    /// `next_retry_at` left on an idle/cancelled state therefore can never
    /// wake (or hot-spin) the worker for work that won't be processed.
    fn is_processable(&self) -> bool {
        self.pending_min_t.is_some() && !self.cancelled
    }

    /// True when this entry is fully terminal and can be dropped from the
    /// states map to bound its growth. The map keeps one entry per distinct
    /// ledger ever triggered and otherwise never shrinks; pruning idle entries
    /// keeps it sized to the active working set rather than the historical set.
    ///
    /// Safe to drop because every `IndexerHandle` accessor treats an absent
    /// ledger as Idle (`status` → None, `is_pending`/`pending_ledgers` → not
    /// busy, `wait_for_idle`/`wait_all_idle` → idle), `trigger` re-creates the
    /// entry via `or_default`, and the only retained scalars (`last_index_t`,
    /// `retry_count`, `last_error`) are re-derived or reset on the next cycle.
    /// A halted entry is kept: its status is the only report of why the
    /// ledger's index stopped advancing.
    fn is_prunable(&self) -> bool {
        self.phase == IndexPhase::Idle
            && self.waiters.is_empty()
            && self.pending_min_t.is_none()
            && self.next_retry_at.is_none()
            && !self.cancelled
            && self.halted.is_none()
    }

    /// Defensive normalization for the run-loop dispatch site. `process_ledger`
    /// marks the entry `InProgress` before its async work; every terminal path
    /// is expected to demote it back to Pending/Idle. If it ever returns while
    /// still `InProgress` (e.g. a future refactor inserts an early `return`/`?`
    /// between the InProgress mark and the completion handler), the ledger would
    /// be orphaned — reported busy forever, blocking `wait_for_idle` and never
    /// re-dispatched. Demote to Pending if work remains, else Idle. Returns the
    /// phase it demoted to, or None if no normalization was needed.
    fn normalize_orphaned_inprogress(&mut self) -> Option<IndexPhase> {
        if self.phase != IndexPhase::InProgress {
            return None;
        }
        let demote_to = if self.is_processable() {
            IndexPhase::Pending
        } else {
            IndexPhase::Idle
        };
        self.phase = demote_to;
        Some(demote_to)
    }
}

#[cfg(feature = "embedded-orchestrator")]
use crate::error::IndexerError;
#[cfg(feature = "embedded-orchestrator")]
use fluree_db_ledger::{IndexConfig, LedgerState};

/// Indexer orchestration for embedded mode
///
/// This struct provides methods for indexing ledgers with support for:
/// - Checking if indexing is needed
/// - Performing full rebuilds
/// - Publishing results to nameservice
///
/// Note: Does not spawn background tasks. Use in a single-threaded async context
/// (e.g., `LocalSet`) or manage threading at a higher level.
pub struct IndexerOrchestrator {
    backend: StorageBackend,
    nameservice: Arc<dyn IndexingNameService>,
    config: IndexerConfig,
}

impl IndexerOrchestrator {
    /// Create a new indexer orchestrator.
    ///
    /// `nameservice` is the combined ledger-discovery + index-head
    /// publishing surface ([`IndexingNameService`]). Every backend
    /// that implements both halves natively (file, memory, S3
    /// DynamoDB, the Raft state-machine adapter) picks the combined
    /// trait up via blanket impl.
    pub fn new(
        backend: StorageBackend,
        nameservice: Arc<dyn IndexingNameService>,
        config: IndexerConfig,
    ) -> Self {
        Self {
            backend,
            nameservice,
            config,
        }
    }

    /// Check if a ledger needs indexing
    ///
    /// Returns `true` if the ledger's index is behind its commits.
    pub async fn needs_indexing(&self, ledger_id: &LedgerId) -> Result<bool> {
        let record = self
            .nameservice
            .lookup(ledger_id)
            .await
            .map_err(|e| crate::error::IndexerError::NameService(e.to_string()))?
            .ok_or_else(|| crate::error::IndexerError::LedgerNotFound(ledger_id.to_string()))?;

        // Check if there's a commit without an index, or index_t < commit_t
        if record.commit_head_id.is_none() {
            return Ok(false); // No commits, nothing to index
        }

        if record.index_head_id.is_none() {
            return Ok(true); // Has commits but no index
        }

        Ok(record.index_t < record.commit_t)
    }

    /// Index a ledger using refresh-first strategy
    ///
    /// Returns the existing index if already current, otherwise:
    /// 1. Attempts incremental refresh if an index exists
    /// 2. Falls back to full batched rebuild if refresh fails or no index exists
    pub async fn index_ledger(&self, ledger_id: &LedgerId) -> Result<IndexResult> {
        let cs = fluree_db_nameservice::branched_content_store_for_id(
            &self.backend,
            self.nameservice.as_ref(),
            ledger_id,
        )
        .await
        .map_err(|e| crate::error::IndexerError::NameService(e.to_string()))?;
        crate::build_index_for_ledger(
            cs,
            self.nameservice.as_ref(),
            ledger_id,
            self.config.clone(),
        )
        .await
    }

    /// Index a ledger and publish the result
    ///
    /// Combines `index_ledger` with publishing to the nameservice.
    pub async fn index_and_publish(&self, ledger_id: &LedgerId) -> Result<IndexResult> {
        let cs = fluree_db_nameservice::branched_content_store_for_id(
            &self.backend,
            self.nameservice.as_ref(),
            ledger_id,
        )
        .await
        .map_err(|e| crate::error::IndexerError::NameService(e.to_string()))?;
        let result = crate::build_index_for_ledger(
            cs.clone(),
            self.nameservice.as_ref(),
            ledger_id,
            self.config.clone(),
        )
        .await?;
        publish_index_result(&cs, self.nameservice.as_ref(), &result).await?;
        Ok(result)
    }

    /// Get a reference to the storage backend
    pub fn backend(&self) -> &StorageBackend {
        &self.backend
    }

    /// Get a reference to the nameservice.
    pub fn nameservice(&self) -> &Arc<dyn IndexingNameService> {
        &self.nameservice
    }

    /// Get a reference to the config
    pub fn config(&self) -> &IndexerConfig {
        &self.config
    }
}

// =============================================================================
// Background Indexer Worker with Predicate-Based Completion
// =============================================================================

/// Per-ledger state map
type LedgerStates = BTreeMap<LedgerId, LedgerIndexState>;

/// Ledgers currently held by an exclusive maintenance operation.
///
/// A `std` mutex rather than tokio's, so [`MaintenanceGuard`] can release on
/// drop: every critical section is a set insert, remove, or lookup with no
/// await inside.
type MaintenanceHolds = Arc<std::sync::Mutex<std::collections::HashSet<LedgerId>>>;

/// Collector passes, release windows and builds in flight, all keyed by
/// ledger **name**.
///
/// Two branches of one ledger must not collect at once: each could see the
/// other's not-yet-released old root still referencing a dictionary blob,
/// both would defer it, and both would consume the manifests that named it.
/// See the module docs on [`crate::gc`].
///
/// And no branch of a ledger may build while a pass on any of them releases:
/// a build can produce a blob byte-identical to one the pass is about to
/// release (see `gc::collector::retained_refs`), and whether it uploaded
/// before or after the release, the root it publishes would name a blob
/// that is gone. A pass therefore releases inside a [`ReleaseWindow`], which
/// waits out builds in flight and keeps new ones from starting.
///
/// Only this process is covered here. Workers in other processes that share
/// the storage are excluded through the configured [`IndexFence`], which
/// every window and build here also goes through: see [`crate::fence`].
#[derive(Default)]
struct GcLockState {
    inner: std::sync::Mutex<GcLockInner>,
    /// Woken on every change, so a waiter re-checks.
    changed: Notify,
    /// Exclusion against other workers on the same storage, if any.
    fence: Option<Arc<dyn IndexFence>>,
}

#[derive(Default)]
struct GcLockInner {
    /// Names with a collector pass in flight.
    held: HashSet<LedgerName>,
    /// Names inside a release window.
    releasing: HashSet<LedgerName>,
    /// Worker builds in flight per name.
    building: HashMap<LedgerName, usize>,
    /// Per name, every branch this process has built or taken for
    /// maintenance: siblings a listing may not show yet, since DynamoDB lists
    /// through an eventually consistent index. Bounded by the branches a
    /// ledger has had.
    built: HashMap<LedgerName, HashSet<LedgerId>>,
}

type GcLocks = Arc<GcLockState>;

/// Exclusive hold on a ledger's collector passes. Dropping it releases.
pub struct GcGuard {
    ledger_name: LedgerName,
    locks: GcLocks,
}

impl std::fmt::Debug for GcGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GcGuard")
            .field("ledger_name", &self.ledger_name)
            .finish()
    }
}

impl Drop for GcGuard {
    fn drop(&mut self) {
        if let Ok(mut inner) = self.locks.inner.lock() {
            inner.held.remove(&self.ledger_name);
        }
        self.locks.changed.notify_waiters();
    }
}

/// Take the collector lock for `ledger_name` if no pass holds it.
fn try_hold_gc(locks: &GcLocks, ledger_name: &LedgerName) -> Option<GcGuard> {
    let mut inner = locks.inner.lock().ok()?;
    if !inner.held.insert(ledger_name.clone()) {
        return None;
    }
    Some(GcGuard {
        ledger_name: ledger_name.clone(),
        locks: Arc::clone(locks),
    })
}

/// Take the collector lock for `ledger_name`, waiting out a pass in flight.
async fn hold_gc(locks: &GcLocks, ledger_name: &LedgerName) -> GcGuard {
    loop {
        // Registered before the check: a `Notified` receives wakeups from
        // `notify_waiters` from creation, so a release between the failed
        // attempt and the await is not missed.
        let changed = locks.changed.notified();
        if let Some(guard) = try_hold_gc(locks, ledger_name) {
            return guard;
        }
        changed.await;
    }
}

/// A build in flight on some branch of a ledger: release windows wait for
/// it. Dropping it ends it.
#[must_use = "the build is registered only while the ticket is held"]
pub struct BuildTicket {
    ledger_name: LedgerName,
    locks: GcLocks,
}

impl Drop for BuildTicket {
    fn drop(&mut self) {
        if let Ok(mut inner) = self.locks.inner.lock() {
            if let Some(count) = inner.building.get_mut(&self.ledger_name) {
                *count -= 1;
                if *count == 0 {
                    inner.building.remove(&self.ledger_name);
                }
            }
        }
        self.locks.changed.notify_waiters();
    }
}

/// Register a build on a branch of `ledger_name`, or `None` while a release
/// window is open on it. A poisoned lock reads as "open", like
/// [`BackgroundIndexerWorker::maintenance_held`].
fn try_begin_build(locks: &GcLocks, ledger_id: &LedgerId) -> Option<BuildTicket> {
    let ledger_name = ledger_name_of(ledger_id);
    let mut inner = locks.inner.lock().ok()?;
    if inner.releasing.contains(&ledger_name) {
        return None;
    }
    *inner.building.entry(ledger_name.clone()).or_default() += 1;
    inner
        .built
        .entry(ledger_name.clone())
        .or_default()
        .insert(ledger_id.clone());
    Some(BuildTicket {
        ledger_name,
        locks: Arc::clone(locks),
    })
}

/// Note that `ledger_id`'s index is being written outside the worker.
fn note_built(locks: &GcLocks, ledger_id: &LedgerId) {
    if let Ok(mut inner) = locks.inner.lock() {
        inner
            .built
            .entry(ledger_name_of(ledger_id))
            .or_default()
            .insert(ledger_id.clone());
    }
}

/// The branches of `ledger_name` this process has built or taken for
/// maintenance.
fn built_branches(locks: &GcLocks, ledger_name: &LedgerName) -> Vec<LedgerId> {
    locks.inner.lock().map_or_else(
        |_| Vec::new(),
        |inner| {
            inner
                .built
                .get(ledger_name)
                .map(|ids| ids.iter().cloned().collect())
                .unwrap_or_default()
        },
    )
}

/// A fence ticket held by a build. Returned to the fence on drop unless the
/// build took it to publish.
struct TicketGuard {
    fence: Arc<dyn IndexFence>,
    ledger_name: LedgerName,
    ticket: Option<FenceTicket>,
}

impl TicketGuard {
    fn take(&mut self) -> Option<(Arc<dyn IndexFence>, FenceTicket)> {
        self.ticket.take().map(|t| (Arc::clone(&self.fence), t))
    }
}

impl Drop for TicketGuard {
    fn drop(&mut self) {
        let Some(ticket) = self.ticket.take() else {
            return;
        };
        let fence = Arc::clone(&self.fence);
        let ledger_name = self.ledger_name.clone();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                fence.end_build(ledger_name.as_str(), ticket).await;
            });
        }
    }
}

/// A build outside the worker, registered here and, under a fence, with
/// every worker on the storage: see [`IndexerHandle::begin_external_build`].
pub struct ExternalBuild {
    _local: BuildTicket,
    fenced: Option<TicketGuard>,
}

impl ExternalBuild {
    /// Admit the build's publish, which it holds the permit across. `None`
    /// without a fence; `Err` when a window overtook the build, which is
    /// then not published.
    pub async fn admit_publish(
        &mut self,
    ) -> std::result::Result<Option<crate::fence::PublishPermit>, FenceError> {
        let Some(guard) = self.fenced.as_mut() else {
            return Ok(None);
        };
        let ledger_name = guard.ledger_name.clone();
        let Some((fence, ticket)) = guard.take() else {
            return Err(FenceError::Refused(
                "the publish was already admitted".to_string(),
            ));
        };
        fence
            .admit_publish(ledger_name.as_str(), ticket)
            .await
            .map(Some)
    }
}

/// [`crate::publish_index_result`] through the fence, with the build's ticket.
async fn publish_fenced(
    store: &dyn fluree_db_core::ContentStore,
    fence: &dyn IndexFence,
    ticket: FenceTicket,
    result: &IndexResult,
) -> Result<()> {
    store.sync().await.map_err(|e| {
        crate::error::IndexerError::Core(fluree_db_core::Error::io(format!(
            "flush index artifacts: {e}"
        )))
    })?;
    fence
        .publish_index(
            ticket,
            result.ledger_id.as_str(),
            result.basis.clone(),
            result.index_t,
            &result.root_id,
        )
        .await
        .map_err(|e| match e {
            FenceError::Refused(reason) => crate::error::IndexerError::FenceRefused(reason),
            other => crate::error::IndexerError::NameService(other.to_string()),
        })
}

/// What a pass does about a build already running when it wants to release.
#[derive(Clone, Copy, PartialEq, Eq)]
enum InFlightBuild {
    /// Wait for it. For the pass a publish spawns, which starts before its
    /// own build has returned, and on a busy ledger would otherwise never
    /// find a gap.
    WaitOut,
    /// Give the pass up. For the periodic pass, which must not stall the
    /// catch-up loop behind a long build; that build's publish spawns a pass.
    GiveUp,
}

/// No branch of the ledger builds until this drops. See [`GcLockState`].
pub struct ReleaseWindow {
    ledger_name: LedgerName,
    locks: GcLocks,
    /// Wakes the worker on close so deferred builds resume promptly.
    tick: watch::Sender<u64>,
    /// The window other workers on the storage honour, where a fence exists.
    lease: Option<HeldWindow>,
}

impl ReleaseWindow {
    /// The fence's window, for gating releases: see
    /// [`GatedStore`](crate::fence::GatedStore). `None` without a fence.
    pub fn fence_window(&self) -> Option<&HeldWindow> {
        self.lease.as_ref()
    }

    /// Whether releases may still go ahead under this window.
    pub fn held(&self) -> bool {
        self.lease.as_ref().is_none_or(HeldWindow::held)
    }
}

impl std::fmt::Debug for ReleaseWindow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReleaseWindow")
            .field("ledger_name", &self.ledger_name)
            .finish()
    }
}

impl Drop for ReleaseWindow {
    fn drop(&mut self) {
        if let Ok(mut inner) = self.locks.inner.lock() {
            inner.releasing.remove(&self.ledger_name);
        }
        self.locks.changed.notify_waiters();
        self.tick.send_modify(|t| *t = t.wrapping_add(1));
    }
}

/// Open a release window for the pass holding `gc`.
///
/// `None` when the ledger cannot be made quiet: a branch is held for
/// maintenance — a reindex or sweep writes index artifacts outside the
/// worker, for hours — or a build is running and `in_flight` says not to
/// wait. The pass releases nothing and a later one retries.
///
/// The window is marked open *before* the maintenance holds are read, and
/// [`TriggerHandle::hold_quiesced`] takes its hold before it reads the
/// windows, so whichever order the two run in, one sees the other.
async fn open_release_window(
    gc: &GcGuard,
    maintenance: &MaintenanceHolds,
    tick: &watch::Sender<u64>,
    in_flight: InFlightBuild,
) -> Option<ReleaseWindow> {
    let name = &gc.ledger_name;
    gc.locks.inner.lock().ok()?.releasing.insert(name.clone());
    let mut window = ReleaseWindow {
        ledger_name: name.clone(),
        locks: Arc::clone(&gc.locks),
        tick: tick.clone(),
        lease: None,
    };
    let under_maintenance = maintenance.lock().map_or(true, |holds| {
        holds.iter().any(|id| ledger_name_of(id) == *name)
    });
    if under_maintenance {
        return None;
    }
    loop {
        let changed = gc.locks.changed.notified();
        if !gc.locks.inner.lock().ok()?.building.contains_key(name) {
            break;
        }
        if in_flight == InFlightBuild::GiveUp {
            return None;
        }
        changed.await;
    }
    if let Some(fence) = &gc.locks.fence {
        let wait = match in_flight {
            InFlightBuild::WaitOut => FENCE_RELEASE_WAIT,
            InFlightBuild::GiveUp => Duration::ZERO,
        };
        window.lease =
            Some(HeldWindow::open(fence, name.as_str(), WindowKind::Release, wait).await?);
    }
    Some(window)
}

/// How long a pass that waits out builds waits for other workers' builds
/// before leaving the release to a later pass.
const FENCE_RELEASE_WAIT: Duration = Duration::from_secs(5);

/// How long maintenance waits for other workers' builds and releases.
const FENCE_MAINTENANCE_WAIT: Duration = Duration::from_secs(60);

/// How soon a build the fence deferred, or refused at publish, is tried again.
const FENCE_RETRY: Duration = Duration::from_millis(500);

/// How soon a build is tried again when the fence could not be reached.
const FENCE_UNAVAILABLE_RETRY: Duration = Duration::from_secs(2);

/// Wait until no release window is open on `ledger_name`.
async fn wait_release_window_closed(locks: &GcLocks, ledger_name: &LedgerName) {
    loop {
        let changed = locks.changed.notified();
        let open = locks
            .inner
            .lock()
            .is_ok_and(|inner| inner.releasing.contains(ledger_name));
        if !open {
            return;
        }
        changed.await;
    }
}

/// The ledger name a ledger id belongs to, for keying the collector lock.
fn ledger_name_of(ledger_id: &LedgerId) -> LedgerName {
    ledger_id.ledger_name()
}

/// Everything one collector pass needs beyond the ledger it runs on.
#[derive(Clone)]
struct GcPassContext {
    backend: StorageBackend,
    nameservice: Arc<dyn IndexingNameService>,
    config: IndexerConfig,
    maintenance: MaintenanceHolds,
    tick: watch::Sender<u64>,
}

impl GcPassContext {
    /// The branches that may be siblings of `ledger_id`: its ledger's
    /// branches, listed now, plus the ones this process has built. `None`
    /// when they cannot be listed, which defers every shared blob rather than
    /// guess.
    ///
    /// Taken inside the release window, which holds the ledger's builds, so
    /// it lists one ledger's branches rather than every record in the
    /// nameservice.
    async fn sibling_candidates(
        &self,
        gc: &GcGuard,
        ledger_id: &LedgerId,
    ) -> Option<Vec<LedgerId>> {
        match self.nameservice.branch_records(ledger_id.name()).await {
            Ok(records) => {
                let mut ids: Vec<LedgerId> = crate::gc::siblings_of(&records, ledger_id)
                    .into_iter()
                    .map(|b| b.ledger_id)
                    .collect();
                ids.extend(built_branches(&gc.locks, &gc.ledger_name));
                Some(ids)
            }
            Err(e) => {
                warn!(
                    ledger_id = %ledger_id,
                    error = %e,
                    "could not list branches for the collector's sibling check; deferring shared blobs"
                );
                None
            }
        }
    }

    /// Run the collector over `ledger_id`'s chain from `root_id`, releasing
    /// dictionary blobs no sibling branch still reaches.
    ///
    /// Plans against a snapshot, then releases inside a [`ReleaseWindow`]
    /// from what is true once the ledger is quiet: see
    /// [`crate::gc::release_garbage_plan`].
    async fn run(
        &self,
        ledger_id: &LedgerId,
        namespace: &StorageNamespace,
        root_id: &fluree_db_core::ContentId,
        gc: &GcGuard,
        in_flight: InFlightBuild,
    ) -> Result<crate::gc::CleanGarbageResult> {
        let store = self.backend.content_store(namespace);
        let config = crate::gc::CleanGarbageConfig {
            max_old_indexes: Some(self.config.gc_max_old_indexes),
            min_time_garbage_mins: Some(self.config.gc_min_time_mins),
            // `None` sets no ceiling: the age guard always holds.
            hard_max_old_indexes: self.config.gc_hard_max_old_indexes,
            ..Default::default()
        };
        let plan = crate::gc::plan_garbage(store.as_ref(), root_id, &config).await?;
        if plan.is_empty() {
            return Ok(plan.unreleased());
        }
        let Some(_window) = open_release_window(gc, &self.maintenance, &self.tick, in_flight).await
        else {
            debug!(
                ledger_id = %ledger_id,
                "collector pass could not quiet the ledger; releasing nothing this pass"
            );
            return Ok(plan.unreleased());
        };
        let siblings = self.sibling_candidates(gc, ledger_id).await;
        crate::gc::release_garbage_plan(
            plan,
            &self.backend,
            self.nameservice.as_ref(),
            ledger_id,
            siblings.as_deref(),
            _window.fence_window(),
        )
        .await
    }
}

/// Excludes index builds for one ledger until dropped.
///
/// Operations that write index artifacts outside the worker's admission path
/// — the storage sweep and reindex — hold this for their whole run.
/// [`TriggerHandle::wait_for_idle`] is not a substitute: it reports that a
/// ledger *was* idle, and a build can start again the moment it returns.
///
/// Only the in-process worker consults this. An external indexer writing to
/// the same storage is not excluded, so operations relying on it are safe
/// only in single-process deployments.
pub struct MaintenanceGuard {
    ledger_id: LedgerId,
    holds: MaintenanceHolds,
    /// Wakes the worker on release so deferred builds resume promptly rather
    /// than waiting for the next commit to tick.
    tick: watch::Sender<u64>,
    /// The window other workers on the storage honour, where a fence exists.
    lease: Option<HeldWindow>,
}

impl MaintenanceGuard {
    /// Whether the hold still excludes every worker on the storage. Always
    /// true without a fence; with one, false once its window lapsed, after
    /// which deletes under the hold must stop.
    pub fn held(&self) -> bool {
        self.lease.as_ref().is_none_or(HeldWindow::held)
    }
}

impl std::fmt::Debug for MaintenanceGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MaintenanceGuard")
            .field("ledger_id", &self.ledger_id)
            .finish()
    }
}

impl Drop for MaintenanceGuard {
    fn drop(&mut self) {
        if let Ok(mut holds) = self.holds.lock() {
            holds.remove(&self.ledger_id);
        }
        self.tick.send_modify(|t| *t = t.wrapping_add(1));
    }
}

/// Fires its inner `oneshot::Sender<()>` on drop. Wrapped in an
/// `Arc` and shared across every external `IndexerHandle` clone so
/// the worker's `oneshot::Receiver<()>` wakes exactly when the *last*
/// external handle is dropped — distinct from the watch::Sender count
/// the trigger path also relies on (which the worker and subscriber
/// must keep alive to do their job).
struct ShutdownTrigger {
    tx: std::sync::Mutex<Option<oneshot::Sender<()>>>,
}

impl ShutdownTrigger {
    /// Returns the trigger (held by every `IndexerHandle` clone) and
    /// the matching receiver (held by the worker).
    fn pair() -> (Arc<Self>, oneshot::Receiver<()>) {
        let (tx, rx) = oneshot::channel();
        let trigger = Arc::new(Self {
            tx: std::sync::Mutex::new(Some(tx)),
        });
        (trigger, rx)
    }
}

impl Drop for ShutdownTrigger {
    fn drop(&mut self) {
        if let Some(tx) = self
            .tx
            .lock()
            .expect("ShutdownTrigger mutex poisoned")
            .take()
        {
            let _ = tx.send(());
        }
    }
}

/// Bits the worker and event-subscriber need to wake the indexer and
/// mutate per-ledger state. Carved off from [`IndexerHandle`] so the
/// subscriber (and the worker itself) can hold what they need without
/// holding the [`ShutdownTrigger`] that fires the worker's exit
/// signal when the last external handle drops.
#[derive(Clone)]
pub struct TriggerHandle {
    /// Per-ledger state (shared with worker)
    states: Arc<Mutex<LedgerStates>>,
    /// Signal to wake the worker
    tick: watch::Sender<u64>,
    /// Notifier for idle state changes
    idle_notify: Arc<Notify>,
    /// Ledgers held for maintenance (shared with worker)
    maintenance: MaintenanceHolds,
    /// Collector passes in flight (shared with worker)
    gc_locks: GcLocks,
}

impl std::fmt::Debug for TriggerHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TriggerHandle")
            .field("states", &"<Mutex<LedgerStates>>")
            .field("tick", &"<watch::Sender>")
            .finish()
    }
}

/// Work that the node owning catch-up runs on every catch-up tick, besides
/// indexing and collection: see [`IndexerHandle::set_housekeeping`].
///
/// Exactly one worker per nameservice owns catch-up (the Raft leader's;
/// never a peer's), so this runs once per deployment, every
/// [`IndexerConfig::catchup_interval`] and once at start-up. Nothing runs it
/// while that interval is zero.
#[async_trait::async_trait]
pub trait Housekeeping: Send + Sync {
    async fn tick(&self);
}

/// Several housekeepings run as one, in order, each to completion.
pub struct Housekeepings(pub Vec<Arc<dyn Housekeeping>>);

#[async_trait::async_trait]
impl Housekeeping for Housekeepings {
    async fn tick(&self) {
        for housekeeping in &self.0 {
            housekeeping.tick().await;
        }
    }
}

/// The housekeeping a worker's catch-up tick runs, shared with its handle so
/// it can be installed once the worker is running.
type HousekeepingSlot = Arc<std::sync::RwLock<Option<Arc<dyn Housekeeping>>>>;

/// Work the background worker runs around a build of a ledger's index, with
/// the record it builds from: see [`IndexerHandle::set_build_observer`].
#[async_trait::async_trait]
pub trait BuildObserver: Send + Sync {
    /// Runs before the build. An error skips the build, which is retried.
    async fn before_build(
        &self,
        record: &fluree_db_nameservice::NsRecord,
    ) -> std::result::Result<BuildDirectives, String>;

    /// Runs once `result` is built from `record` and before it is published:
    /// what the build read that the index will cover. An error leaves the
    /// root unpublished, and the build is retried.
    async fn before_publish(
        &self,
        record: &fluree_db_nameservice::NsRecord,
        result: &IndexResult,
    ) -> std::result::Result<(), String>;
}

/// What a [`BuildObserver`] asks of the build it was shown.
#[derive(Clone, Debug, Default)]
pub struct BuildDirectives {
    /// History the build leaves out of the index (retention).
    pub history_suppression: Vec<crate::config::SuppressedHistory>,
}

/// The build observer, shared with the worker's handle like housekeeping.
type BuildObserverSlot = Arc<std::sync::RwLock<Option<Arc<dyn BuildObserver>>>>;

async fn run_housekeeping(slot: &HousekeepingSlot) {
    let housekeeping = slot.read().ok().and_then(|h| h.clone());
    if let Some(housekeeping) = housekeeping {
        housekeeping.tick().await;
    }
}

/// Handle for triggering background indexing
///
/// Provides APIs for:
/// - Triggering indexing with completion tracking
/// - Cancelling pending work
/// - Checking status
/// - Waiting for idle state
///
/// Cloneable and reference-counted. The worker watches for the drop
/// of the *last* clone via a [`ShutdownTrigger`] — distinct from the
/// internal wake path so the subscriber spawn can keep a
/// [`TriggerHandle`] alive without preventing shutdown.
#[derive(Clone)]
pub struct IndexerHandle {
    trigger: TriggerHandle,
    housekeeping: HousekeepingSlot,
    build_observer: BuildObserverSlot,
    /// The configuration the worker runs with.
    config: Arc<IndexerConfig>,
    /// Holding this Arc bumps the shutdown trigger's strong count;
    /// dropping the last clone fires the worker's `shutdown_rx`.
    _shutdown: Arc<ShutdownTrigger>,
}

impl std::fmt::Debug for IndexerHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IndexerHandle")
            .field("trigger", &self.trigger)
            .finish()
    }
}

impl TriggerHandle {
    /// Trigger indexing for a ledger with completion tracking
    ///
    /// Returns a completion handle that resolves when `index_t >= min_t`.
    /// Multiple triggers coalesce: worker indexes to latest commit_t,
    /// then resolves ALL waiters whose min_t is satisfied.
    ///
    /// Fire-and-forget: just drop the returned `IndexCompletion`.
    ///
    /// This is an implicit trigger, the kind a commit, a push, a published
    /// commit event or a catch-up sweep sends. It starts no build for a
    /// halted ledger ([`IndexStatusSnapshot::halted`]): the completion
    /// resolves `Failed` with the error that halted it. Only
    /// [`trigger_explicit`](Self::trigger_explicit) retries a halted ledger.
    pub async fn trigger(&self, ledger_id: &LedgerId, min_t: i64) -> IndexCompletion {
        self.trigger_inner(ledger_id, min_t, false).await
    }

    /// [`trigger`](Self::trigger) for an explicit request to index the
    /// ledger, such as the admin index API: it also retries a halted ledger.
    pub async fn trigger_explicit(&self, ledger_id: &LedgerId, min_t: i64) -> IndexCompletion {
        self.trigger_inner(ledger_id, min_t, true).await
    }

    async fn trigger_inner(
        &self,
        ledger_id: &LedgerId,
        min_t: i64,
        explicit: bool,
    ) -> IndexCompletion {
        let ledger_id = ledger_id.clone();
        let (tx, rx) = oneshot::channel();
        let (phase, pending_min_t, waiter_count);

        {
            let mut states = self.states.lock().await;
            let state = states.entry(ledger_id.clone()).or_default();

            if state.halted.is_some() && !explicit {
                let error = state.last_error.clone().unwrap_or_default();
                let _ = tx.send(IndexOutcome::Failed(error));
                debug!(
                    ledger_id = %ledger_id,
                    requested_min_t = min_t,
                    "Ledger is halted; only an explicit request starts a build"
                );
                return IndexCompletion { receiver: rx };
            }

            // Clear cancelled flag on new trigger
            state.cancelled = false;

            // New trigger should not be held back by a prior retry backoff.
            // This also makes tests and post-commit hooks behave predictably.
            state.retry_count = 0;
            state.next_retry_at = None;

            // Reached for a halted ledger only by an explicit request.
            state.halted = None;

            // Add waiter
            state.waiters.push((min_t, tx));

            // Update coalesced min_t
            state.pending_min_t = Some(
                state
                    .pending_min_t
                    .map_or(min_t, |existing| existing.min(min_t)),
            );

            // Mark as pending if idle
            if state.phase == IndexPhase::Idle {
                state.phase = IndexPhase::Pending;
            }

            phase = state.phase;
            pending_min_t = state.pending_min_t;
            waiter_count = state.waiters.len();
        }

        // Signal the worker
        self.tick.send_modify(|t| *t = t.wrapping_add(1));

        info!(
            ledger_id = %ledger_id,
            requested_min_t = min_t,
            phase = ?phase,
            pending_min_t = ?pending_min_t,
            waiter_count,
            "Queued indexing request"
        );

        IndexCompletion { receiver: rx }
    }

    /// Queue `ledger_id` only if nothing else already owns it.
    ///
    /// For callers that are guessing — a timer noticing a ledger looks stuck —
    /// rather than reacting to a commit they just made. Returns whether it
    /// queued.
    ///
    /// Unlike [`trigger`](Self::trigger) this **never** clears `cancelled` and
    /// **never** resets the retry backoff. Those are correct for an explicit
    /// trigger and wrong for a periodic one: on a timer they would resurrect
    /// work an operator deliberately cancelled, and reset the backoff of a
    /// failing build over and over. It also registers no waiter, so the entry
    /// converges back to `Idle` on success without anything to resolve.
    ///
    /// Declines when the ledger is already Pending or InProgress, has been
    /// cancelled, or is held for maintenance — a sweep must not start a build
    /// underneath a reindex that took the ledger quiet.
    ///
    /// `min_t` must be the record's `commit_t`: `process_ledger`'s satisfaction
    /// gate returns early without building when `index_t >= pending_min_t`.
    pub async fn trigger_if_idle(&self, ledger_id: &LedgerId, min_t: i64) -> bool {
        // Check the maintenance hold before the states lock: a poisoned lock
        // means some holder panicked, and the conservative reading of "someone
        // may hold this" is to decline.
        match self.maintenance.lock() {
            Ok(holds) if holds.contains(ledger_id) => return false,
            Err(_) => return false,
            Ok(_) => {}
        }

        {
            let mut states = self.states.lock().await;
            if let Some(existing) = states.get(ledger_id) {
                if existing.phase != IndexPhase::Idle
                    || existing.cancelled
                    || existing.halted.is_some()
                    || existing.has_pending_work()
                {
                    return false;
                }
            }
            let state = states.entry(ledger_id.clone()).or_default();
            state.pending_min_t = Some(min_t);
            state.phase = IndexPhase::Pending;
        }

        self.tick.send_modify(|t| *t = t.wrapping_add(1));

        info!(
            ledger_id = %ledger_id,
            min_t,
            "Catch-up sweep queued a stalled ledger"
        );
        true
    }

    /// Exclude index builds for `ledger_id` until the returned guard drops.
    ///
    /// Returns `None` when another maintenance operation already holds the
    /// ledger. Callers report that rather than waiting — a sweep queued behind
    /// a multi-hour reindex is indistinguishable from a hang.
    ///
    /// This excludes builds the in-process worker would *start*. A build
    /// already in progress runs to completion, so callers that need the ledger
    /// quiet must also [`cancel`](Self::cancel) and
    /// [`wait_for_idle`](Self::wait_for_idle) after acquiring; taking the
    /// guard first is what keeps a new build from starting in between.
    pub fn acquire_maintenance(&self, ledger_id: &LedgerId) -> Option<MaintenanceGuard> {
        let mut holds = self.maintenance.lock().ok()?;
        if !holds.insert(ledger_id.clone()) {
            return None;
        }
        note_built(&self.gc_locks, ledger_id);
        Some(MaintenanceGuard {
            ledger_id: ledger_id.clone(),
            holds: Arc::clone(&self.maintenance),
            tick: self.tick.clone(),
            lease: None,
        })
    }

    /// Clear a ledger's halt after an index was built for it outside this
    /// worker, by a reindex: the committed data was indexable after all.
    pub async fn clear_halt(&self, ledger_id: &LedgerId) {
        let mut states = self.states.lock().await;
        if let Some(state) = states.get_mut(ledger_id) {
            if state.halted.is_some() {
                state.halted = None;
                state.last_error = None;
            }
        }
    }

    /// Halt `ledger_id` as a build that started from `index_t` and stopped on
    /// committed data it cannot index would ([`IndexStatusSnapshot::halted`]),
    /// for tests of what lifts a halt. Only with the `test-utils` feature.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn halt_for_test(&self, ledger_id: &LedgerId, index_t: i64, error: &str) {
        let mut states = self.states.lock().await;
        let state = states.entry(ledger_id.clone()).or_default();
        state.halted = Some(index_t);
        state.last_error = Some(error.to_string());
    }

    /// Lift the halt of every ledger whose nameservice `index_t` has moved
    /// past the one its failed build started from: another process indexed
    /// it, so the content this worker could not index is no longer in its way.
    /// The periodic re-sweep calls this with the records it lists, so a
    /// worker that runs no catch-up sweeps does not.
    async fn clear_superseded_halts(&self, records: &[NsRecord]) {
        let mut states = self.states.lock().await;
        for record in records.iter().filter(|r| !r.retracted) {
            let Some(state) = states.get_mut(&record.ledger_id) else {
                continue;
            };
            if state.halted.is_some_and(|at| record.index_t > at) {
                info!(
                    ledger_id = %record.ledger_id,
                    index_t = record.index_t,
                    "Ledger indexed elsewhere since it halted; halt cleared"
                );
                state.halted = None;
                state.last_error = None;
            }
        }
    }

    /// Take an exclusive hold on `ledger_id` and drain any build already in
    /// flight, so the caller can write index artifacts without racing one.
    ///
    /// The guard stops new builds from starting; [`cancel`](Self::cancel) and
    /// [`wait_for_idle`](Self::wait_for_idle) drain the build that may already
    /// be running. Acquiring the guard *first* is what closes the window
    /// `wait_for_idle` leaves open on its own — without the hold, a build can
    /// start again between the wait returning and the caller acting.
    ///
    /// Returns `None` when another maintenance operation already holds the
    /// ledger. Callers report that rather than waiting: a sweep queued behind
    /// a multi-hour reindex is indistinguishable from a hang.
    ///
    /// With a fence, the hold also opens a maintenance window, which waits out
    /// other workers' builds and releases and keeps them off until the guard
    /// drops. `None` as well when that window cannot open.
    pub async fn hold_quiesced(&self, ledger_id: &LedgerId) -> Option<MaintenanceGuard> {
        let mut guard = self.acquire_maintenance(ledger_id)?;
        // The ledger goes on, so a halt stays.
        self.cancel_inner(ledger_id, false).await;
        self.wait_for_idle(ledger_id).await;
        // A collector pass mid-release on any branch of the ledger finishes
        // first; later passes see the hold and release nothing.
        let ledger_name = ledger_name_of(ledger_id);
        wait_release_window_closed(&self.gc_locks, &ledger_name).await;
        if let Some(fence) = &self.gc_locks.fence {
            guard.lease = Some(
                HeldWindow::open(
                    fence,
                    ledger_name.as_str(),
                    WindowKind::Maintenance,
                    FENCE_MAINTENANCE_WAIT,
                )
                .await?,
            );
        }
        Some(guard)
    }

    /// Cancel pending/queued work for a ledger
    ///
    /// - Removes from pending queue (if not yet started)
    /// - Prevents retries on failure
    /// - Does NOT abort in-progress indexing (it will complete and publish)
    /// - Resolves all waiters whose min_t is NOT yet satisfied as Cancelled
    /// - Clears a halt ([`IndexStatusSnapshot::halted`]) and its error: this
    ///   ends the ledger's work, as dropping it does, so a ledger created
    ///   again under the same id starts without one
    ///
    /// Returns true if there was pending work to cancel.
    pub async fn cancel(&self, ledger_id: &LedgerId) -> bool {
        self.cancel_inner(ledger_id, true).await
    }

    /// [`cancel`](Self::cancel), keeping a halt when `forget_halt` is false:
    /// for maintenance on a ledger that goes on existing.
    async fn cancel_inner(&self, ledger_id: &LedgerId, forget_halt: bool) -> bool {
        let had_work = {
            let mut states = self.states.lock().await;
            if let Some(state) = states.get_mut(ledger_id) {
                let had_work = state.has_pending_work();
                state.cancelled = true;
                if forget_halt && state.halted.take().is_some() {
                    state.last_error = None;
                }
                // Resolve all waiters as cancelled (they haven't been satisfied)
                state.resolve_waiters_below(i64::MAX, IndexOutcome::Cancelled);
                state.pending_min_t = None;
                state.next_retry_at = None;
                if state.phase == IndexPhase::Pending {
                    state.phase = IndexPhase::Idle;
                }
                // Note: if InProgress, we let it finish but won't retry on failure
                had_work
            } else {
                false
            }
        };

        if had_work {
            self.idle_notify.notify_waiters();
        }

        had_work
    }

    /// Cancel all pending work (for shutdown)
    pub async fn cancel_all(&self) {
        let mut states = self.states.lock().await;
        for state in states.values_mut() {
            state.cancelled = true;
            state.resolve_waiters_below(i64::MAX, IndexOutcome::Cancelled);
            state.pending_min_t = None;
            state.next_retry_at = None;
            if state.phase == IndexPhase::Pending {
                state.phase = IndexPhase::Idle;
            }
        }
        drop(states);
        self.idle_notify.notify_waiters();
    }

    /// Check current status for a ledger
    pub async fn status(&self, ledger_id: &LedgerId) -> Option<IndexStatusSnapshot> {
        let states = self.states.lock().await;
        states.get(ledger_id).map(LedgerIndexState::snapshot)
    }

    /// Check if a ledger has pending or in-progress work
    pub async fn is_pending(&self, ledger_id: &LedgerId) -> bool {
        let states = self.states.lock().await;
        states
            .get(ledger_id)
            .is_some_and(|s| s.phase != IndexPhase::Idle)
    }

    /// List all ledgers with pending/in-progress work
    pub async fn pending_ledgers(&self) -> Vec<LedgerId> {
        let states = self.states.lock().await;
        states
            .iter()
            .filter(|(_, s)| s.phase != IndexPhase::Idle)
            .map(|(ledger_id, _)| ledger_id.clone())
            .collect()
    }

    /// Wait until a specific ledger has no pending work
    ///
    /// Returns immediately if no work pending.
    /// Different from `IndexCompletion`: this waits for the queue to drain,
    /// not for a specific min_t to be reached.
    pub async fn wait_for_idle(&self, ledger_id: &LedgerId) {
        loop {
            // Avoid missed-wakeup races: create the notification future *before*
            // checking the condition, then await it if still not idle.
            let notified = self.idle_notify.notified();
            {
                let states = self.states.lock().await;
                if let Some(state) = states.get(ledger_id) {
                    if state.phase == IndexPhase::Idle {
                        return;
                    }
                } else {
                    return; // Ledger not tracked = idle
                }
            }
            // Wait for a state change notification
            notified.await;
        }
    }

    /// Wait until ALL pending work completes (queue fully drained)
    pub async fn wait_all_idle(&self) {
        loop {
            // Avoid missed-wakeup races (see `wait_for_idle`).
            let notified = self.idle_notify.notified();
            {
                let states = self.states.lock().await;
                let any_busy = states.values().any(|s| s.phase != IndexPhase::Idle);
                if !any_busy {
                    return;
                }
            }
            notified.await;
        }
    }
}

impl IndexerHandle {
    /// Where the worker's builds spill: [`IndexerConfig::data_dir`].
    pub fn data_dir(&self) -> Option<&std::path::Path> {
        self.config.data_dir.as_deref()
    }

    /// The configuration the worker runs with.
    pub fn config(&self) -> &IndexerConfig {
        &self.config
    }

    /// Run `housekeeping` on this worker's catch-up ticks, replacing any
    /// installed before. A worker that does not own catch-up never runs it.
    /// Run `observer` before each background build, replacing any observer
    /// installed before.
    pub fn set_build_observer(&self, observer: Arc<dyn BuildObserver>) {
        if let Ok(mut slot) = self.build_observer.write() {
            *slot = Some(observer);
        }
    }

    pub fn set_housekeeping(&self, housekeeping: Arc<dyn Housekeeping>) {
        if let Ok(mut slot) = self.housekeeping.write() {
            *slot = Some(housekeeping);
        }
    }

    /// Trigger indexing for a ledger with completion tracking. See
    /// [`TriggerHandle::trigger`].
    pub async fn trigger(&self, ledger_id: &LedgerId, min_t: i64) -> IndexCompletion {
        self.trigger.trigger(ledger_id, min_t).await
    }

    /// Explicitly request indexing, retrying a halted ledger. See
    /// [`TriggerHandle::trigger_explicit`].
    pub async fn trigger_explicit(&self, ledger_id: &LedgerId, min_t: i64) -> IndexCompletion {
        self.trigger.trigger_explicit(ledger_id, min_t).await
    }

    /// Clear a ledger's halt after a reindex built its index. See
    /// [`TriggerHandle::clear_halt`].
    pub async fn clear_halt(&self, ledger_id: &LedgerId) {
        self.trigger.clear_halt(ledger_id).await;
    }

    /// See [`TriggerHandle::halt_for_test`]. Only with the `test-utils`
    /// feature.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn halt_for_test(&self, ledger_id: &LedgerId, index_t: i64, error: &str) {
        self.trigger.halt_for_test(ledger_id, index_t, error).await;
    }

    /// Queue a ledger only if nothing else already owns it. See
    /// [`TriggerHandle::trigger_if_idle`].
    pub async fn trigger_if_idle(&self, ledger_id: &LedgerId, min_t: i64) -> bool {
        self.trigger.trigger_if_idle(ledger_id, min_t).await
    }

    /// Exclude index builds for a ledger. See
    /// [`TriggerHandle::acquire_maintenance`].
    pub fn acquire_maintenance(&self, ledger_id: &LedgerId) -> Option<MaintenanceGuard> {
        self.trigger.acquire_maintenance(ledger_id)
    }

    /// Take an exclusive hold and drain in-flight work. See
    /// [`TriggerHandle::hold_quiesced`].
    pub async fn hold_quiesced(&self, ledger_id: &LedgerId) -> Option<MaintenanceGuard> {
        self.trigger.hold_quiesced(ledger_id).await
    }

    /// Register a build that writes index artifacts outside the worker, on a
    /// branch of `ledger_id`'s ledger: a collector pass's release window
    /// waits for it as for the worker's own builds, so nothing it will
    /// reference is released before it publishes. `None` while a window is
    /// open; the caller retries later.
    pub fn begin_build(&self, ledger_id: &LedgerId) -> Option<BuildTicket> {
        try_begin_build(&self.trigger.gc_locks, ledger_id)
    }

    /// [`Self::begin_build`], also excluded against other workers on the
    /// storage through the fence, when there is one: the build takes a
    /// ticket, and [`ExternalBuild::admit_publish`] admits its publish.
    /// `Ok(None)` while a window is open here or elsewhere; `Err` when the
    /// fence cannot be reached. Either way the caller retries later.
    pub async fn begin_external_build(
        &self,
        ledger_id: &LedgerId,
    ) -> std::result::Result<Option<ExternalBuild>, FenceError> {
        let Some(local) = try_begin_build(&self.trigger.gc_locks, ledger_id) else {
            return Ok(None);
        };
        let fenced = match &self.trigger.gc_locks.fence {
            None => None,
            Some(fence) => {
                let ledger_name = ledger_name_of(ledger_id);
                match fence.begin_build(ledger_name.as_str()).await? {
                    Some(ticket) => Some(TicketGuard {
                        fence: Arc::clone(fence),
                        ledger_name,
                        ticket: Some(ticket),
                    }),
                    None => return Ok(None),
                }
            }
        };
        Ok(Some(ExternalBuild {
            _local: local,
            fenced,
        }))
    }

    /// Hold `ledger_name`'s collector passes off until the guard drops,
    /// waiting out a pass already in flight.
    ///
    /// For maintenance that releases shared dictionary blobs itself, such as
    /// a branch drop: the pass and the drop each decide from what the
    /// ledger's other branches reference, and they must not decide at once.
    pub async fn hold_gc(&self, ledger_name: &LedgerName) -> GcGuard {
        hold_gc(&self.trigger.gc_locks, ledger_name).await
    }

    /// The branches of `ledger_name` this process has built or taken for
    /// maintenance, for a sibling check whose listing may not show them yet.
    pub fn built_branches(&self, ledger_name: &LedgerName) -> Vec<LedgerId> {
        built_branches(&self.trigger.gc_locks, ledger_name)
    }

    /// Keep every branch of `gc`'s ledger from building until the window
    /// drops, waiting out a build in flight. Anything that releases shared
    /// dictionary blobs decides what to release, and releases it, inside one.
    ///
    /// `None` when a branch of the ledger is held for maintenance.
    pub async fn open_release_window(&self, gc: &GcGuard) -> Option<ReleaseWindow> {
        open_release_window(
            gc,
            &self.trigger.maintenance,
            &self.trigger.tick,
            InFlightBuild::WaitOut,
        )
        .await
    }

    /// Cancel pending/queued work for a ledger. See
    /// [`TriggerHandle::cancel`].
    pub async fn cancel(&self, ledger_id: &LedgerId) -> bool {
        self.trigger.cancel(ledger_id).await
    }

    /// Cancel all pending work. See [`TriggerHandle::cancel_all`].
    pub async fn cancel_all(&self) {
        self.trigger.cancel_all().await;
    }

    /// Snapshot the per-ledger indexing status. See
    /// [`TriggerHandle::status`].
    pub async fn status(&self, ledger_id: &LedgerId) -> Option<IndexStatusSnapshot> {
        self.trigger.status(ledger_id).await
    }

    /// Check if a ledger has pending/in-progress work. See
    /// [`TriggerHandle::is_pending`].
    pub async fn is_pending(&self, ledger_id: &LedgerId) -> bool {
        self.trigger.is_pending(ledger_id).await
    }

    /// List all ledgers with pending/in-progress work. See
    /// [`TriggerHandle::pending_ledgers`].
    pub async fn pending_ledgers(&self) -> Vec<LedgerId> {
        self.trigger.pending_ledgers().await
    }

    /// Wait until a specific ledger has no pending work. See
    /// [`TriggerHandle::wait_for_idle`].
    pub async fn wait_for_idle(&self, ledger_id: &LedgerId) {
        self.trigger.wait_for_idle(ledger_id).await;
    }

    /// Wait until every ledger has no pending work. See
    /// [`TriggerHandle::wait_all_idle`].
    pub async fn wait_all_idle(&self) {
        self.trigger.wait_all_idle().await;
    }
}

/// Background indexer worker with predicate-based completion
///
/// This worker processes index requests one ledger at a time with:
/// - Per-ledger state tracking with waiters
/// - Predicate-based completion (resolves when index_t >= min_t)
/// - Exponential backoff on failures (capped at 30s)
/// - Cooperative cancellation
/// - Clean shutdown when all handles are dropped
pub struct BackgroundIndexerWorker {
    backend: StorageBackend,
    nameservice: Arc<dyn IndexingNameService>,
    config: IndexerConfig,
    /// Shared with the handle returned from [`new`](Self::new). The
    /// worker reads/writes this directly; it intentionally does *not*
    /// hold an `IndexerHandle` so dropping the last external handle
    /// can fire the shutdown trigger.
    states: Arc<Mutex<LedgerStates>>,
    /// Shared with the handle; notified when work drains.
    idle_notify: Arc<Notify>,
    tick_rx: watch::Receiver<u64>,
    /// Fires when the last external `IndexerHandle` clone drops. The
    /// run loop selects on this in addition to `tick_rx.changed()` so
    /// shutdown doesn't depend on the watch::Sender count (the
    /// subscriber spawn holds a [`TriggerHandle`] that keeps Senders
    /// alive while the worker runs).
    shutdown_rx: oneshot::Receiver<()>,
    /// Trigger surface handed to the event subscriber when one is
    /// attached. Holds a Sender but no `ShutdownTrigger`, so the
    /// subscriber's lifetime doesn't block shutdown.
    subscriber_trigger: TriggerHandle,
    /// When set, [`run`](Self::run) subscribes and translates
    /// [`NameServiceEvent::LedgerCommitPublished`] into
    /// [`TriggerHandle::trigger`] calls.
    event_bus: Option<Arc<LedgerEventBus>>,
    /// Bounds concurrent detached background-GC tasks. Each successful index
    /// spawns at most one GC pass; without a cap, a slow `clean_garbage`
    /// against fast indexing could pile up unbounded detached tasks. We
    /// `try_acquire` a permit before spawning and skip GC when the cap is
    /// reached — safe because GC re-scans the full prev-index chain on every
    /// run, so a skipped pass is reattempted after the next successful index.
    gc_semaphore: Arc<Semaphore>,
    /// Shared with the handle. Builds for a held ledger are deferred rather
    /// than started; see [`MaintenanceGuard`].
    maintenance: MaintenanceHolds,
    /// Shared with the handle. One collector pass per ledger name at a
    /// time; see [`GcLockState`].
    gc_locks: GcLocks,
    /// Shared with the handle; run on each catch-up tick.
    housekeeping: HousekeepingSlot,
    build_observer: BuildObserverSlot,
}

/// Max concurrent background-GC tasks (see `BackgroundIndexerWorker::gc_semaphore`).
const MAX_CONCURRENT_GC: usize = 4;

impl BackgroundIndexerWorker {
    /// Whether an exclusive maintenance operation currently holds `ledger_id`.
    ///
    /// A poisoned lock reports "held", so a panic while mutating the set
    /// stalls indexing rather than admitting builds the sweep believes are
    /// excluded.
    fn maintenance_held(&self, ledger_id: &LedgerId) -> bool {
        self.maintenance
            .lock()
            .map_or(true, |holds| holds.contains(ledger_id))
    }

    /// Claim a GC slot and the per-ledger collector lock for `ledger_id`,
    /// or `None` if either is taken. Never waits: the next publish or the
    /// periodic pass retries, so nothing is lost by skipping.
    fn try_begin_gc(
        &self,
        ledger_id: &LedgerId,
    ) -> Option<(tokio::sync::OwnedSemaphorePermit, GcGuard)> {
        let permit = Arc::clone(&self.gc_semaphore).try_acquire_owned().ok()?;
        let guard = try_hold_gc(&self.gc_locks, &ledger_name_of(ledger_id))?;
        Some((permit, guard))
    }

    fn gc_context(&self) -> GcPassContext {
        GcPassContext {
            backend: self.backend.clone(),
            nameservice: Arc::clone(&self.nameservice),
            config: self.config.clone(),
            maintenance: Arc::clone(&self.maintenance),
            tick: self.subscriber_trigger.tick.clone(),
        }
    }

    /// Create a new worker and its associated handle.
    ///
    /// `nameservice` is the combined ledger-discovery + index-head
    /// publishing surface ([`IndexingNameService`]). See
    /// [`IndexerOrchestrator::new`] for the rationale.
    pub fn new(
        backend: StorageBackend,
        nameservice: Arc<dyn IndexingNameService>,
        config: IndexerConfig,
    ) -> (Self, IndexerHandle) {
        let states = Arc::new(Mutex::new(BTreeMap::new()));
        let (tick_tx, tick_rx) = watch::channel(0u64);
        let idle_notify = Arc::new(Notify::new());
        let (shutdown, shutdown_rx) = ShutdownTrigger::pair();
        let maintenance: MaintenanceHolds = Arc::default();
        let gc_locks: GcLocks = Arc::new(GcLockState {
            fence: config.fence.clone(),
            ..GcLockState::default()
        });
        let housekeeping: HousekeepingSlot = Arc::default();
        let build_observer: BuildObserverSlot = Arc::default();

        let trigger = TriggerHandle {
            states: Arc::clone(&states),
            tick: tick_tx,
            idle_notify: Arc::clone(&idle_notify),
            maintenance: Arc::clone(&maintenance),
            gc_locks: Arc::clone(&gc_locks),
        };
        let handle = IndexerHandle {
            trigger: trigger.clone(),
            housekeeping: Arc::clone(&housekeeping),
            build_observer: Arc::clone(&build_observer),
            config: Arc::new(config.clone()),
            _shutdown: shutdown,
        };

        let worker = Self {
            backend,
            nameservice,
            config,
            states,
            idle_notify,
            tick_rx,
            shutdown_rx,
            subscriber_trigger: trigger,
            event_bus: None,
            gc_semaphore: Arc::new(Semaphore::new(MAX_CONCURRENT_GC)),
            maintenance,
            gc_locks,
            housekeeping,
            build_observer,
        };

        (worker, handle)
    }

    /// Attach a [`LedgerEventBus`]. [`run`](Self::run) subscribes and
    /// translates `LedgerCommitPublished` events into trigger calls,
    /// re-sweeping if the broadcast channel lags. The subscriber's
    /// lifetime is tied to the `run` task.
    ///
    /// Every commit then triggers a build, with no `reindex_min_bytes`
    /// gate. This is optional and orthogonal to catching up: `run` sweeps
    /// for behind ledgers with or without a bus.
    pub fn with_event_bus(mut self, event_bus: Arc<LedgerEventBus>) -> Self {
        self.event_bus = Some(event_bus);
        self
    }

    /// Run the worker loop (consumes self)
    ///
    /// This loop:
    /// 1. Waits for tick signal OR retry deadline
    /// 2. Processes ledgers with pending work
    /// 3. Resolves waiters based on min_t predicate
    /// 4. Handles cancellation and backoff
    pub async fn run(mut self) {
        // A floor above the ceiling is usually a floor raised before the
        // ceiling had a default. It still keeps what it asked for, but the age
        // guard no longer holds anything past it, and nothing else says so.
        // Equal is left quiet: that is how a fixed retention count is set.
        if let Some(ceiling) = self.config.gc_hard_max_old_indexes {
            if self.config.gc_max_old_indexes > ceiling {
                warn!(
                    gc_max_old_indexes = self.config.gc_max_old_indexes,
                    gc_hard_max_old_indexes = ceiling,
                    "GC floor is above the version ceiling, so the floor is the ceiling: \
                     old versions past it are collected whatever their age"
                );
            }
        }

        // Catch up on ledgers that are already behind, whether or not an event
        // bus was wired.
        //
        // This sweep used to live in `run_event_subscriber`, which runs only
        // when a caller supplied an event bus — and the only caller that did
        // was the raft leader task. Every embedded and standalone deployment
        // therefore had NO catch-up sweep at all, not even at startup, leaving
        // triggering entirely to the post-commit hooks in the api layer. Those
        // are in-process, so they die with the process.
        //
        // That combination is a deadlock, not a slow path. `at_max_novelty`
        // gates on the ledger's accumulated novelty, not on the size of the
        // incoming transaction, so a ledger loaded with a backlog already over
        // `reindex_max_bytes` rejects EVERY write:
        //
        //     novelty >= reindex_max_bytes -> write rejected -> no commit
        //       -> no post-commit trigger, and no sweep to replace it
        //       -> novelty stays >= reindex_max_bytes, forever
        //
        // The one thing that can lower novelty is gated behind the one thing
        // novelty blocks, and no smaller write can break in. Restarting does
        // not help, because the sweep that would have found it never ran.
        //
        // Observed on a 24-ledger materialize fan-out: ledgers sitting at
        // commit_t 597 / index_t 251 with no index build ever attempted, for
        // hours, across a fresh process. Because a materialize job's watermark
        // cannot advance while any of its fan-out targets is behind, single
        // wedged targets froze 13 source tables behind them.
        //
        // Sweeping from here rather than subscribing the worker to the bus is
        // deliberate: `process_ledger` builds whenever `commit_t > index_t`
        // with no byte gate, so triggering off every `LedgerCommitPublished`
        // would index after every commit and quietly discard the
        // `reindex_min_bytes` threshold the operator configured.
        //
        // The sweep gets the trigger surface rather than the full
        // `IndexerHandle` for the same reason the subscriber does — see below.
        //
        // The same task then re-sweeps on a timer, for the residual the start-up
        // sweep cannot cover: a ledger that falls behind later and stops
        // receiving the commits that would trigger it.
        //
        // Both sweeps are skipped when this worker does not own catch-up for
        // its nameservice — see `IndexerConfig::catchup_sweeps_enabled`. A
        // process can run two workers against one nameservice (raft does), and
        // because they hold independent `states` maps, `trigger_if_idle` cannot
        // see the other's claim: both would queue and build the same ledger.
        //
        // Subscribe BEFORE spawning the sweep, not inside the subscriber task.
        // The sweep and the subscription used to be sequential statements in
        // one task, which is what made "events arriving during the sweep are
        // buffered, not lost" true. They are separate tasks now, so leaving the
        // `subscribe()` inside the subscriber would let a commit published
        // between the sweep's `all_records()` and the subscriber's first poll
        // reach neither. Taking the receiver here restores the ordering: the
        // broadcast buffers from this point on, whatever order the tasks run in.
        let subscription = self
            .event_bus
            .as_ref()
            .map(|bus| bus.subscribe(SubscriptionScope::All));

        let _sweep_guard = if self.config.catchup_sweeps_enabled {
            let trigger = self.subscriber_trigger.clone();
            let nameservice = Arc::clone(&self.nameservice);
            let interval = self.config.catchup_interval;
            let gc_tick = GcTick {
                ctx: self.gc_context(),
                semaphore: Arc::clone(&self.gc_semaphore),
                locks: Arc::clone(&self.gc_locks),
            };
            let housekeeping = Arc::clone(&self.housekeeping);
            Some(AbortOnDrop(tokio::spawn(async move {
                catch_up_sweep(&trigger, nameservice.as_ref()).await;
                if interval.is_zero() {
                    debug!("indexer catch-up re-sweep disabled");
                    return;
                }
                run_catchup_sweeps(trigger, nameservice, interval, gc_tick, housekeeping).await;
            })))
        } else {
            debug!("indexer catch-up sweeps disabled; another worker owns catch-up");
            None
        };

        // Guard ensures aborting the outer `run` task also aborts
        // the subscriber — its broadcast receiver doesn't otherwise
        // observe cancellation.
        let _subscriber_guard = subscription.map(|subscription| {
            // Hand the subscriber the trigger surface, not the full
            // `IndexerHandle`. The subscriber keeps a `watch::Sender`
            // alive (so trigger() can wake the worker), but it does
            // *not* hold the `ShutdownTrigger` Arc — otherwise the
            // subscriber's lifetime would block the worker's shutdown
            // signal from firing.
            let trigger = self.subscriber_trigger.clone();
            let nameservice = Arc::clone(&self.nameservice);
            AbortOnDrop(tokio::spawn(async move {
                run_event_subscriber(subscription, trigger, nameservice).await;
            }))
        });

        loop {
            // Compute next retry deadline. Only states that are actually
            // processable (pending work, not cancelled) may contribute: a
            // deadline left behind on an idle/cancelled state would otherwise
            // wake the loop to a tick where `ledgers_to_process` finds nothing,
            // and — because that stale deadline is already in the past —
            // `sleep_until` would return immediately on every subsequent
            // iteration, hot-spinning the worker. `is_processable()` keeps this
            // in lockstep with the processing scan below.
            let retry_deadline = {
                let states = self.states.lock().await;
                states
                    .values()
                    .filter(|s| s.is_processable())
                    .filter_map(|s| s.next_retry_at)
                    .min()
            };

            // Wait for tick OR retry deadline (whichever comes first),
            // with explicit shutdown observation. The shutdown signal
            // is independent of `tick_rx.changed()` because the
            // subscriber spawn keeps a `watch::Sender` alive — see
            // `subscriber_trigger`. `biased` so a shutdown signal that
            // landed concurrently with a tick (or retry deadline) wins
            // the select and the worker stops processing new work
            // instead of starting a fresh `process_ledger` that would
            // resolve waiters as `Failed` rather than `Cancelled`.
            let wait_result = if let Some(deadline) = retry_deadline {
                tokio::select! {
                    biased;
                    _ = &mut self.shutdown_rx => { break; }
                    result = self.tick_rx.changed() => result,
                    () = tokio::time::sleep_until(deadline) => Ok(()),
                }
            } else {
                tokio::select! {
                    biased;
                    _ = &mut self.shutdown_rx => { break; }
                    result = self.tick_rx.changed() => result,
                }
            };

            if wait_result.is_err() {
                // Defensive: the shutdown_rx path above is the
                // primary exit, but if every Sender drops (e.g.
                // someone disabled the subscriber path) the watch
                // channel still signals shutdown the old way. Treat
                // it identically — drain waiters and exit.
                break;
            }

            // Collect ledgers that need processing
            let now = tokio::time::Instant::now();
            let ledgers_to_process: Vec<LedgerId> = {
                let states = self.states.lock().await;
                states
                    .iter()
                    .filter(|(_, state)| {
                        state.is_processable() && state.next_retry_at.is_none_or(|t| t <= now)
                    })
                    .map(|(ledger_id, _)| ledger_id.clone())
                    .collect()
            };

            debug!(
                ledger_count = ledgers_to_process.len(),
                has_retry_deadline = retry_deadline.is_some(),
                "Background indexer worker tick"
            );

            // Process each ledger. Isolate each one in a panic boundary: a
            // panic in one ledger's build (or its bookkeeping) must NOT unwind
            // out of `run()` and kill the single worker task — that would stop
            // ALL indexing permanently (the JoinHandle is detached, nothing
            // restarts it) and eventually wedge commits everywhere via novelty
            // backpressure. On a caught panic, reset that ledger to retry.
            for ledger_id in ledgers_to_process {
                debug!(ledger_id = %ledger_id, "Dispatching queued ledger to process_ledger");
                let outcome = std::panic::AssertUnwindSafe(self.process_ledger(&ledger_id))
                    .catch_unwind()
                    .await;
                if outcome.is_err() {
                    error!(
                        ledger_id = %ledger_id,
                        "Indexer process_ledger PANICKED; isolating so the worker survives, \
                         scheduling retry"
                    );
                    let mut states = self.states.lock().await;
                    if let Some(state) = states.get_mut(&ledger_id) {
                        state.last_error = Some("indexer task panicked".to_string());
                        if state.cancelled {
                            // Cancelled mid-build: resolve as cancelled and go
                            // idle (mirror schedule_retry / the run-loop cancel
                            // cleanup). Setting Pending here would strand it:
                            // pending_min_t is already cleared, so it would
                            // never be re-processed yet report busy forever.
                            state.resolve_waiters_below(i64::MAX, IndexOutcome::Cancelled);
                            state.pending_min_t = None;
                            state.next_retry_at = None;
                            state.phase = IndexPhase::Idle;
                            state.cancelled = false;
                        } else if state.has_pending_work() {
                            // Retryable work remains: back off and retry.
                            state.phase = IndexPhase::Pending;
                            state.next_retry_at = Some(
                                tokio::time::Instant::now() + retry_backoff(state.retry_count),
                            );
                            state.retry_count = state.retry_count.saturating_add(1);
                        } else {
                            // Nothing pending to retry — go idle rather than
                            // leave it stuck Pending/busy.
                            state.next_retry_at = None;
                            state.phase = IndexPhase::Idle;
                        }
                    }
                } else {
                    // Safety net for the normal (non-panic) return: all return
                    // paths funnel back through this single dispatch site, so
                    // catch a missed InProgress→terminal transition here rather
                    // than relying on every branch (see
                    // `normalize_orphaned_inprogress`).
                    let mut states = self.states.lock().await;
                    if let Some(state) = states.get_mut(&ledger_id) {
                        if let Some(demoted_to) = state.normalize_orphaned_inprogress() {
                            warn!(
                                ledger_id = %ledger_id,
                                ?demoted_to,
                                "process_ledger returned while still InProgress; normalizing \
                                 (a terminal phase transition was missed — likely a bug)"
                            );
                        }
                    }
                }
                debug!(ledger_id = %ledger_id, "process_ledger returned");
            }

            // Handle cancelled ledgers, then prune fully-idle entries so the
            // states map stays sized to the active working set (it otherwise
            // grows once per distinct ledger and never shrinks).
            {
                let mut states = self.states.lock().await;
                for state in states.values_mut() {
                    if !state.cancelled {
                        continue;
                    }
                    // Cancelled with work still queued: resolve waiters as
                    // cancelled and reset to idle.
                    if state.has_pending_work() {
                        state.resolve_waiters_below(i64::MAX, IndexOutcome::Cancelled);
                        state.pending_min_t = None;
                        state.next_retry_at = None;
                        state.phase = IndexPhase::Idle;
                    }
                    // Clear the cancelled flag once the ledger has reached a
                    // terminal idle state — either reset just above, or a
                    // cancelled in-progress build has since completed and
                    // `recalculate_pending_min_t()` set it Idle. A still-
                    // InProgress build keeps the flag (cancel still suppresses
                    // its retry). Without this, a cancelled-then-completed ledger
                    // keeps cancelled=true forever, so `is_prunable()` never lets
                    // the states map reclaim it.
                    if state.phase == IndexPhase::Idle && !state.has_pending_work() {
                        state.cancelled = false;
                    }
                }
                let before = states.len();
                states.retain(|_, state| !state.is_prunable());
                let pruned = before - states.len();
                if pruned > 0 {
                    debug!(
                        pruned,
                        remaining = states.len(),
                        "Pruned idle ledger states"
                    );
                }
            }

            // Notify idle waiters
            self.idle_notify.notify_waiters();
        }

        // Loop exited (shutdown signal or all watch::Senders gone).
        // Drain every pending waiter as Cancelled so callers parked
        // on a `trigger()` future stop waiting; without this they'd
        // sit on their oneshot until the sender is finally dropped
        // when the state map is freed.
        let mut states = self.states.lock().await;
        for state in states.values_mut() {
            state.resolve_waiters_below(i64::MAX, IndexOutcome::Cancelled);
        }
        self.idle_notify.notify_waiters();
    }

    /// Process a single ledger
    async fn process_ledger(&self, ledger_id: &LedgerId) {
        let process_started = Instant::now();

        let (pending_min_t, waiter_count, retry_count) = {
            let lock_started = Instant::now();
            let states = self.states.lock().await;
            debug!(
                ledger_id = %ledger_id,
                lock_wait_ms = lock_started.elapsed().as_millis(),
                "Acquired state lock for queued indexing snapshot"
            );
            if let Some(state) = states.get(ledger_id) {
                (state.pending_min_t, state.waiters.len(), state.retry_count)
            } else {
                debug!(
                    ledger_id = %ledger_id,
                    "Ledger disappeared before queued indexing snapshot"
                );
                return;
            }
        };

        // Defer while an exclusive maintenance operation holds the ledger.
        // The phase stays `Pending`, so the work resumes on the tick the
        // guard sends when it releases.
        if self.maintenance_held(ledger_id) {
            debug!(
                ledger_id = %ledger_id,
                "Deferring queued indexing; ledger is held for maintenance"
            );
            return;
        }

        // Defer likewise while a collector pass releases on any branch of
        // this ledger; the window ticks the worker when it closes. Held to
        // the end of this function, so from before the first upload until
        // after the publish. See [`GcLockState`].
        let Some(_build) = try_begin_build(&self.gc_locks, ledger_id) else {
            debug!(
                ledger_id = %ledger_id,
                "Deferring queued indexing; a collector pass is releasing on this ledger"
            );
            return;
        };

        // And while another worker on the storage holds a window on it. The
        // ticket goes back to the fence on any return that does not publish.
        let mut ticket = match self.begin_fenced_build(ledger_id).await {
            Ok(ticket) => ticket,
            Err(retry_in) => {
                self.defer_build(ledger_id, retry_in).await;
                return;
            }
        };

        // Mark as in-progress
        {
            let lock_started = Instant::now();
            let mut states = self.states.lock().await;
            debug!(
                ledger_id = %ledger_id,
                lock_wait_ms = lock_started.elapsed().as_millis(),
                "Acquired state lock to mark queued indexing in progress"
            );
            if let Some(state) = states.get_mut(ledger_id) {
                if state.cancelled {
                    debug!(
                        ledger_id = %ledger_id,
                        "Queued indexing cancelled before marking in progress"
                    );
                    return;
                }
                state.phase = IndexPhase::InProgress;
                debug!(
                    ledger_id = %ledger_id,
                    pending_min_t = ?state.pending_min_t,
                    waiter_count = state.waiters.len(),
                    "Marked queued indexing work in progress"
                );
            } else {
                debug!(
                    ledger_id = %ledger_id,
                    "Ledger disappeared before marking queued indexing in progress"
                );
                return;
            }
        }

        info!(
            ledger_id = %ledger_id,
            pending_min_t = ?pending_min_t,
            waiter_count,
            retry_count,
            "Starting queued indexing work"
        );

        // Re-check nameservice for current state
        debug!(ledger_id = %ledger_id, "Looking up nameservice record for queued indexing work");
        let record = match self.nameservice.lookup(ledger_id).await {
            Ok(Some(r)) => r,
            Ok(None) => {
                // Ledger doesn't exist - resolve waiters as failed
                let mut states = self.states.lock().await;
                if let Some(state) = states.get_mut(ledger_id) {
                    state.resolve_waiters_below(
                        i64::MAX,
                        IndexOutcome::Failed("Ledger not found".to_string()),
                    );
                    state.pending_min_t = None;
                    state.next_retry_at = None;
                    state.phase = IndexPhase::Idle;
                }
                return;
            }
            Err(e) => {
                warn!(
                ledger_id = %ledger_id,
                        error = %e,
                        "Nameservice lookup failed, will retry"
                    );
                self.schedule_retry(ledger_id, &e.to_string()).await;
                return;
            }
        };

        let current_index_t = record.index_t;
        let commit_gap = record.commit_t - current_index_t;
        info!(
            ledger_id = %ledger_id,
            current_index_t,
            commit_t = record.commit_t,
            commit_gap,
            pending_min_t = ?pending_min_t,
            has_index = record.index_head_id.is_some(),
            "Loaded ledger state for queued indexing work"
        );

        // Check if index already satisfies all waiters
        {
            let lock_started = Instant::now();
            debug!(
                ledger_id = %ledger_id,
                current_index_t,
                commit_t = record.commit_t,
                "Waiting for state lock before queued indexing gate"
            );
            let mut states = self.states.lock().await;
            debug!(
                ledger_id = %ledger_id,
                lock_wait_ms = lock_started.elapsed().as_millis(),
                "Acquired state lock for queued indexing gate"
            );
            if let Some(state) = states.get_mut(ledger_id) {
                state.last_index_t = current_index_t;
                debug!(
                    ledger_id = %ledger_id,
                    state_pending_min_t = ?state.pending_min_t,
                    state_waiter_count = state.waiters.len(),
                    state_cancelled = state.cancelled,
                    state_retry_count = state.retry_count,
                    state_last_error = ?state.last_error,
                    "Entered queued indexing gate"
                );

                if let Some(pending_min) = state.pending_min_t {
                    debug!(
                        ledger_id = %ledger_id,
                        pending_min,
                        current_index_t,
                        "Evaluating queued indexing satisfaction gate"
                    );
                    if current_index_t >= pending_min {
                        debug!(
                            ledger_id = %ledger_id,
                            pending_min,
                            current_index_t,
                            has_index_head = record.index_head_id.is_some(),
                            "Current index already satisfies queued waiters"
                        );
                        // Already satisfied - resolve waiters
                        if let Some(root_id) = record.index_head_id.clone() {
                            let outcome = IndexOutcome::Completed {
                                index_t: current_index_t,
                                root_id: Some(root_id),
                                fuel: Some(0.0),
                            };
                            state.resolve_waiters_below(current_index_t, outcome);
                            state.recalculate_pending_min_t();
                            state.retry_count = 0;
                            state.next_retry_at = None;
                            state.last_error = None;
                            debug!(
                                ledger_id = %ledger_id,
                                remaining_pending_min_t = ?state.pending_min_t,
                                remaining_waiter_count = state.waiters.len(),
                                "Resolved satisfied queued waiters with existing index root"
                            );

                            // If no more work, we're done
                            if state.pending_min_t.is_none() {
                                debug!(
                                    ledger_id = %ledger_id,
                                    process_elapsed_ms = process_started.elapsed().as_millis(),
                                    "Queued indexing fully satisfied before build"
                                );
                                return;
                            }
                        } else if current_index_t == 0 && pending_min <= 0 {
                            // Genesis-ish case: predicate satisfied without a materialized index.
                            // We allow an empty root address here to avoid failing benign waits.
                            let outcome = IndexOutcome::Completed {
                                index_t: current_index_t,
                                root_id: None,
                                fuel: Some(0.0),
                            };
                            state.resolve_waiters_below(current_index_t, outcome);
                            state.recalculate_pending_min_t();
                            state.retry_count = 0;
                            state.next_retry_at = None;
                            state.last_error = None;
                            debug!(
                                ledger_id = %ledger_id,
                                remaining_pending_min_t = ?state.pending_min_t,
                                remaining_waiter_count = state.waiters.len(),
                                "Resolved queued waiters in genesis-ish no-root case"
                            );

                            if state.pending_min_t.is_none() {
                                debug!(
                                    ledger_id = %ledger_id,
                                    process_elapsed_ms = process_started.elapsed().as_millis(),
                                    "Queued indexing fully satisfied without build"
                                );
                                return;
                            }
                        } else {
                            // Nameservice is reporting an index_t but no index address.
                            // Don't spin: force a retry with backoff.
                            state.last_error =
                                Some("Nameservice missing index_head_id".to_string());
                            state.phase = IndexPhase::Pending;
                            state.next_retry_at = Some(
                                tokio::time::Instant::now() + retry_backoff(state.retry_count),
                            );
                            state.retry_count = state.retry_count.saturating_add(1);
                            warn!(
                                ledger_id = %ledger_id,
                                current_index_t,
                                pending_min,
                                "Queued indexing gate found index_t without index_head_id; retrying"
                            );
                            return;
                        }
                    }
                }

                // Check if cancelled during lookup
                if state.cancelled {
                    state.next_retry_at = None;
                    state.phase = IndexPhase::Idle;
                    debug!(
                        ledger_id = %ledger_id,
                        "Queued indexing cancelled after nameservice lookup"
                    );
                    return;
                }
                debug!(
                    ledger_id = %ledger_id,
                    process_elapsed_ms = process_started.elapsed().as_millis(),
                    "Queued indexing gate passed; proceeding to build checks"
                );
            } else {
                debug!(
                    ledger_id = %ledger_id,
                    "Ledger disappeared during queued indexing gate"
                );
            }
        }

        // Skip if already indexed to current commit
        if record.commit_t <= current_index_t {
            info!(
                ledger_id = %ledger_id,
                current_index_t,
                commit_t = record.commit_t,
                "Queued indexing request already satisfied"
            );
            let mut states = self.states.lock().await;
            if let Some(state) = states.get_mut(ledger_id) {
                // Resolve waiters that can be satisfied
                if let Some(root_id) = &record.index_head_id {
                    let outcome = IndexOutcome::Completed {
                        index_t: current_index_t,
                        root_id: Some(root_id.clone()),
                        fuel: Some(0.0),
                    };
                    state.resolve_waiters_below(current_index_t, outcome);
                } else if current_index_t == 0 {
                    // Nothing to index yet; see genesis-ish behavior above.
                    let outcome = IndexOutcome::Completed {
                        index_t: current_index_t,
                        root_id: None,
                        fuel: Some(0.0),
                    };
                    state.resolve_waiters_below(current_index_t, outcome);
                } else {
                    // Don't loop forever: retry with backoff.
                    state.last_error = Some("Nameservice missing index_head_id".to_string());
                    state.phase = IndexPhase::Pending;
                    state.next_retry_at =
                        Some(tokio::time::Instant::now() + retry_backoff(state.retry_count));
                    state.retry_count = state.retry_count.saturating_add(1);
                    return;
                }
                state.recalculate_pending_min_t();
                if state.pending_min_t.is_some() {
                    state.phase = IndexPhase::Pending;
                }
            }
            return;
        }

        debug!(
            ledger_id = %ledger_id,
            process_elapsed_ms = process_started.elapsed().as_millis(),
            "Queued indexing is about to call build_index_for_record"
        );
        // Execute refresh-first indexing to CURRENT commit_t
        info!(
            ledger_id = %ledger_id,
            current_index_t,
            commit_t = record.commit_t,
            commit_gap,
            pending_min_t = ?pending_min_t,
            "Starting index build for queued work"
        );
        let content_store = match fluree_db_nameservice::branched_content_store_for_record(
            &self.backend,
            self.nameservice.as_ref(),
            &record,
        )
        .await
        {
            Ok(cs) => cs,
            Err(e) => {
                warn!(
                    ledger_id = %ledger_id,
                    error = %e,
                    "Failed to build branched content store for indexing; aborting build"
                );
                let mut states = self.states.lock().await;
                if let Some(state) = states.get_mut(ledger_id) {
                    state.last_error = Some(e.to_string());
                    state.phase = IndexPhase::Pending;
                    state.next_retry_at =
                        Some(tokio::time::Instant::now() + retry_backoff(state.retry_count));
                    state.retry_count = state.retry_count.saturating_add(1);
                }
                return;
            }
        };
        let mut job_config = self.config.clone();
        // Always create a fuel-enabled, no-limit tracker per build so each
        // background indexing pass is measured. Indexing never enforces a
        // limit — measurement only. The tally is logged on success and
        // propagated to all waiters via IndexOutcome::Completed::fuel.
        //
        // The tracker is kept by reference (clone is cheap — Option<Arc<...>>)
        // so we can still read its tally if the build fails after partial CAS
        // writes. Without this the only fuel signal for failed background
        // builds would be lost when no caller is waiting.
        let build_tracker =
            fluree_db_core::tracking::Tracker::new(fluree_db_core::tracking::TrackingOptions {
                track_fuel: true,
                ..Default::default()
            });
        // Hand the commit-CID index (if any) to the incremental walk so it can
        // skip the serial commit-DAG discovery. This is the background path
        // that the no-NS `build_index_for_record_with_tracker` entry can't
        // populate on its own; errors degrade to `None` (serial fallback).
        // `force_serial_commit_walk` leaves it unset to A/B the serial baseline.
        job_config.pending_commit_cids = if job_config.force_serial_commit_walk {
            None
        } else {
            self.nameservice
                .pending_commit_cids(ledger_id, record.index_t)
                .await
                .unwrap_or(None)
        };

        let observer = self.build_observer.read().ok().and_then(|o| o.clone());
        if let Some(observer) = &observer {
            match observer.before_build(&record).await {
                Ok(directives) => {
                    job_config.history_suppression = directives.history_suppression;
                }
                Err(e) => {
                    warn!(ledger_id = %ledger_id, error = %e, "build observer failed; build deferred");
                    self.schedule_retry(ledger_id, &e).await;
                    return;
                }
            }
        }
        let colocated = job_config.warm_cache_source.clone();
        let result = crate::build_index_for_record_with_tracker(
            content_store.clone(),
            build_tracker.clone(),
            &record,
            job_config,
        )
        .await;

        match result {
            Ok(mut index_result) => {
                if let Some(observer) = &observer {
                    if let Err(e) = observer.before_publish(&record, &index_result).await {
                        warn!(ledger_id = %ledger_id, error = %e, "build observer failed; publish deferred");
                        self.schedule_retry(ledger_id, &e).await;
                        return;
                    }
                }
                // Try to publish
                let mut offered = false;
                let published = match crate::refuse_build_off_the_line(
                    self.nameservice.as_ref(),
                    content_store.as_ref(),
                    &record,
                )
                .await
                {
                    Ok(()) => {
                        if let (Some(handoff), Some(colocated)) =
                            (index_result.handoff.take(), &colocated)
                        {
                            colocated.offer_index(
                                &index_result.ledger_id,
                                &index_result.root_id,
                                handoff,
                            );
                            offered = true;
                        }
                        match ticket.as_mut().and_then(TicketGuard::take) {
                            Some((fence, ticket)) => {
                                publish_fenced(
                                    &content_store,
                                    fence.as_ref(),
                                    ticket,
                                    &index_result,
                                )
                                .await
                            }
                            None => {
                                crate::publish_index_result(
                                    &content_store,
                                    self.nameservice.as_ref(),
                                    &index_result,
                                )
                                .await
                            }
                        }
                    }
                    Err(e) => Err(e),
                };
                if let (true, Err(_), Some(colocated)) = (offered, &published, &colocated) {
                    colocated.withdraw_index(&index_result.ledger_id, &index_result.root_id);
                }
                if let Err(crate::error::IndexerError::FenceRefused(reason)) = &published {
                    // Not a failure of the build: it may name a blob the
                    // release removed. Discarded, and built again.
                    info!(
                        ledger_id = %ledger_id,
                        index_t = index_result.index_t,
                        reason = %reason,
                        "Index build discarded: a release ran on the ledger while it built; rebuilding"
                    );
                    self.defer_build(ledger_id, FENCE_RETRY).await;
                } else if let Err(e) = published {
                    // Surface the build's fuel + index_t on publish failure —
                    // in background mode there is no caller, so this is the
                    // only place the (already-paid-for) work shows up.
                    warn!(
                        ledger_id = %ledger_id,
                        index_t = index_result.index_t,
                        fuel = ?index_result.fuel,
                        error = %e,
                        "Failed to publish index, will retry"
                    );
                    self.schedule_retry(ledger_id, &e.to_string()).await;
                } else {
                    info!(
                    ledger_id = %ledger_id,
                            index_t = index_result.index_t,
                            fuel = ?index_result.fuel,
                            "Successfully indexed ledger"
                        );

                    // Spawn garbage collection only after enough published index
                    // versions can exist to exceed retention. The collector still
                    // checks the exact prev-index chain and age thresholds.
                    let gc_keep_count = 1_i64 + i64::from(self.config.gc_max_old_indexes);
                    if index_result.index_t <= gc_keep_count {
                        debug!(
                            root_id = %index_result.root_id,
                            index_t = index_result.index_t,
                            gc_keep_count,
                            "Skipping background GC; index chain cannot exceed retention yet"
                        );
                    } else if let Some((gc_permit, gc_guard)) = self.try_begin_gc(ledger_id) {
                        let gc_ctx = self.gc_context();
                        let gc_root_id = index_result.root_id.clone();
                        let gc_ledger_id = index_result.ledger_id.clone();
                        let gc_namespace = record.storage_namespace();
                        let gc_index_t = index_result.index_t;
                        tokio::spawn(async move {
                            // Hold the permit and the per-ledger lock for the
                            // task's lifetime; dropping them on completion
                            // frees a GC slot and lets a sibling's pass run.
                            let _gc_permit = gc_permit;
                            if let Err(e) = gc_ctx
                                .run(
                                    &gc_ledger_id,
                                    &gc_namespace,
                                    &gc_root_id,
                                    &gc_guard,
                                    InFlightBuild::WaitOut,
                                )
                                .await
                            {
                                warn!(
                                    error = %e,
                                    root_id = %gc_root_id,
                                    "Background GC failed (non-fatal)"
                                );
                            } else {
                                debug!(root_id = %gc_root_id, "Background GC completed");
                                // Commits up to the published index_t are now
                                // captured in the index root, so their entries
                                // in the commit-CID index will never be needed
                                // by an incremental walk again. Compact them.
                                if let Err(e) = gc_ctx
                                    .nameservice
                                    .prune_commit_index(&gc_ledger_id, gc_index_t)
                                    .await
                                {
                                    debug!(
                                        error = %e,
                                        ledger_id = %gc_ledger_id,
                                        up_to_t = gc_index_t,
                                        "commit-index prune failed (non-fatal)"
                                    );
                                }
                            }
                        });
                    } else {
                        // GC concurrency cap reached, or a pass for this ledger
                        // is in flight — skip this pass. GC re-scans the full
                        // prev-index chain each run, so the next successful
                        // index or the periodic pass reattempts; nothing is lost.
                        debug!(
                            ledger_id = %ledger_id,
                            root_id = %index_result.root_id,
                            max_concurrent_gc = MAX_CONCURRENT_GC,
                            "Skipping background GC; concurrency cap reached or a pass is in flight (will retry later)"
                        );
                    }

                    // Resolve waiters. Coalesced waiters all receive the same
                    // fuel value — the cost of the single build that
                    // satisfied them.
                    let mut states = self.states.lock().await;
                    if let Some(state) = states.get_mut(ledger_id) {
                        let outcome = IndexOutcome::Completed {
                            index_t: index_result.index_t,
                            root_id: Some(index_result.root_id.clone()),
                            fuel: index_result.fuel,
                        };
                        state.resolve_waiters_below(index_result.index_t, outcome);
                        state.last_index_t = index_result.index_t;
                        state.recalculate_pending_min_t();
                        if state.pending_min_t.is_some() {
                            state.phase = IndexPhase::Pending;
                        }
                        state.retry_count = 0;
                        state.next_retry_at = None;
                        state.last_error = None;
                        state.halted = None;
                    }
                }
            }
            Err(e) => {
                // Partial fuel from CAS writes that happened before the
                // build failed. Best-effort signal — disabled tracker or
                // a failure before the first write reports None / 0.
                let partial_fuel = build_tracker.tally().and_then(|t| t.fuel);
                self.on_build_error(ledger_id, e, partial_fuel).await;
            }
        }
    }

    /// Terminal handling for a build that returned `Err`. A cancelled task
    /// means the runtime is shutting down under the worker (`spawn_blocking`
    /// refuses work once the blocking pool closes) — not a failed build, so
    /// no warning, no backoff, no `last_error`. Waiters resolve `Cancelled`;
    /// the next process start re-derives pending work from `commit_t >
    /// index_t`. Committed data the index cannot hold halts the ledger (see
    /// [`IndexStatusSnapshot::halted`]). Every other error is a failure and
    /// goes to backoff.
    async fn on_build_error(
        &self,
        ledger_id: &LedgerId,
        error: crate::error::IndexerError,
        partial_fuel: Option<f64>,
    ) {
        if let crate::error::IndexerError::Cancelled(task) = &error {
            info!(
                ledger_id = %ledger_id,
                task = %task,
                "Index build cancelled by runtime shutdown; not scheduling retry"
            );
            let mut states = self.states.lock().await;
            if let Some(state) = states.get_mut(ledger_id) {
                state.resolve_waiters_below(i64::MAX, IndexOutcome::Cancelled);
                state.pending_min_t = None;
                state.next_retry_at = None;
                // An earlier attempt's error would otherwise outlive the
                // failure it described, reported against an idle ledger.
                state.last_error = None;
                state.phase = IndexPhase::Idle;
            }
            return;
        }
        if !error.is_retryable() {
            // The one signal an operator gets before novelty fills and writes
            // are refused, so it is an error, not a warning.
            error!(
                ledger_id = %ledger_id,
                partial_fuel = ?partial_fuel,
                error = %error,
                "Committed data cannot be indexed; indexing of this ledger is halted until an \
                 explicit index request, a reindex that succeeds, or a restart"
            );
            self.halt(ledger_id, &error.to_string()).await;
            return;
        }
        warn!(
            ledger_id = %ledger_id,
            partial_fuel = ?partial_fuel,
            error = %error,
            "Indexing failed, will retry"
        );
        self.schedule_retry(ledger_id, &error.to_string()).await;
    }

    /// Halt a ledger whose build cannot succeed by running again. Waiters
    /// resolve `Failed`, and only an explicit request starts another build
    /// (see [`IndexStatusSnapshot::halted`]).
    async fn halt(&self, ledger_id: &LedgerId, error: &str) {
        let mut states = self.states.lock().await;
        if let Some(state) = states.get_mut(ledger_id) {
            let outcome = if state.cancelled {
                IndexOutcome::Cancelled
            } else {
                state.last_error = Some(error.to_string());
                state.halted = Some(state.last_index_t);
                IndexOutcome::Failed(error.to_string())
            };
            state.resolve_waiters_below(i64::MAX, outcome);
            state.pending_min_t = None;
            state.next_retry_at = None;
            state.phase = IndexPhase::Idle;
        }
    }

    /// A fence ticket for a build of `ledger_id`, `None` without a fence, or
    /// how soon to try again.
    async fn begin_fenced_build(
        &self,
        ledger_id: &LedgerId,
    ) -> std::result::Result<Option<TicketGuard>, Duration> {
        let Some(fence) = &self.gc_locks.fence else {
            return Ok(None);
        };
        let ledger_name = ledger_name_of(ledger_id);
        match fence.begin_build(ledger_name.as_str()).await {
            Ok(Some(ticket)) => Ok(Some(TicketGuard {
                fence: Arc::clone(fence),
                ledger_name,
                ticket: Some(ticket),
            })),
            Ok(None) => {
                debug!(
                    ledger_id = %ledger_id,
                    "Deferring queued indexing; a window is open on this ledger"
                );
                Err(FENCE_RETRY)
            }
            Err(e) => {
                debug!(
                    ledger_id = %ledger_id,
                    error = %e,
                    "Deferring queued indexing; the index fence is unavailable"
                );
                Err(FENCE_UNAVAILABLE_RETRY)
            }
        }
    }

    /// Try `ledger_id` again in `delay`, without counting a failure.
    async fn defer_build(&self, ledger_id: &LedgerId, delay: Duration) {
        let mut states = self.states.lock().await;
        if let Some(state) = states.get_mut(ledger_id) {
            if state.cancelled || !state.has_pending_work() {
                return;
            }
            state.phase = IndexPhase::Pending;
            state.next_retry_at = Some(tokio::time::Instant::now() + delay);
        }
    }

    /// Schedule a retry with exponential backoff
    async fn schedule_retry(&self, ledger_id: &LedgerId, error: &str) {
        let mut states = self.states.lock().await;
        if let Some(state) = states.get_mut(ledger_id) {
            // Check if cancelled - don't retry
            if state.cancelled {
                state.resolve_waiters_below(i64::MAX, IndexOutcome::Cancelled);
                state.pending_min_t = None;
                state.next_retry_at = None;
                state.phase = IndexPhase::Idle;
                return;
            }

            state.last_error = Some(error.to_string());

            // Compute backoff: 100ms * 2^retry_count, capped at 30s
            let exp = state.retry_count.min(20);
            let factor = 1u64.checked_shl(exp).unwrap_or(u64::MAX);
            let backoff_ms = 100u64.saturating_mul(factor).min(30_000);
            state.next_retry_at =
                Some(tokio::time::Instant::now() + Duration::from_millis(backoff_ms));

            state.retry_count = state.retry_count.saturating_add(1);
            state.phase = IndexPhase::Pending;
            info!(
                ledger_id = %ledger_id,
                retry_count = state.retry_count,
                backoff_ms,
                error = %error,
                pending_min_t = ?state.pending_min_t,
                "Scheduled indexing retry"
            );
        }
    }
}

/// Drop-guard that aborts the wrapped task on drop.
struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Trigger every ledger whose `commit_t > index_t`. Safe to call
/// repeatedly — the handle coalesces redundant triggers.
/// Nameservice errors are logged and swallowed.
async fn catch_up_sweep(handle: &TriggerHandle, nameservice: &dyn IndexingNameService) {
    let records = match nameservice.all_records().await {
        Ok(records) => records,
        Err(e) => {
            warn!(error = %e, "catch-up sweep: all_records() failed");
            return;
        }
    };
    let behind = records
        .into_iter()
        .filter(|r| !r.retracted && r.has_novelty());
    let mut queued = 0usize;
    for record in behind {
        debug!(
            ledger_id = %record.ledger_id,
            commit_t = record.commit_t,
            index_t = record.index_t,
            "Catch-up: triggering indexer"
        );
        let _ = handle.trigger(&record.ledger_id, record.commit_t).await;
        queued += 1;
    }
    // Logged as a total because the count is the operator-visible cost. The
    // predicate is "behind", which `reindex_min_bytes` cannot narrow (an
    // `NsRecord` carries no novelty byte count), so on a deployment with many
    // small idle ledgers this is one index build per ledger listed here.
    if queued > 0 {
        info!(queued, "Catch-up sweep queued behind ledgers for indexing");
    }
}

/// Ledgers that are behind AND whose `commit_t` has not moved since the
/// previous observation, most-behind first. Returns `(ledger_id, commit_t)`.
///
/// Kept as a pure function so the decision is testable without a nameservice,
/// a worker, or a timer.
///
/// The stall condition is what makes a *periodic* sweep affordable.
/// `catch_up_sweep`'s own predicate is "behind", which on a busy deployment
/// matches most ledgers — and `process_ledger` builds whenever
/// `commit_t > index_t` with no byte gate, so re-sweeping on "behind" alone
/// would force an extra index build per ledger per interval. A ledger that is
/// still committing has a moving `commit_t` and is already served by the
/// post-commit trigger; a wedged one is frozen by definition.
///
/// A ledger seen for the first time is deliberately skipped: it has no previous
/// `commit_t` to compare against, so the earliest a stall can be asserted is
/// the second observation.
///
/// The predicate can misfire once, on a ledger whose commits happen to straddle
/// two sweeps at the same `commit_t`. That costs one extra build and then
/// converges: afterwards `index_t == commit_t`, `has_novelty()` is false, and it
/// is not swept again until it falls behind.
fn stalled_ledgers(
    records: &[NsRecord],
    last_seen: &HashMap<LedgerId, i64>,
) -> Vec<(LedgerId, i64)> {
    // Carry the gap through the sort rather than looking it up per comparison:
    // a comparator that scans `records` makes the sort O(S log S * R).
    let mut stalled: Vec<(LedgerId, i64, i64)> = records
        .iter()
        .filter(|r| !r.retracted && r.has_novelty())
        .filter(|r| last_seen.get(&r.ledger_id) == Some(&r.commit_t))
        .map(|r| (r.ledger_id.clone(), r.commit_t, r.commit_t - r.index_t))
        .collect();
    // Most-behind first: on a deployment that starts with a backlog, the ledger
    // blocking writes should be queued ahead of one merely lagging by a commit.
    stalled.sort_by(|a, b| b.2.cmp(&a.2).then_with(|| a.0.cmp(&b.0)));
    stalled
        .into_iter()
        .map(|(id, commit_t, _gap)| (id, commit_t))
        .collect()
}

/// Re-sweep for stalled ledgers on a timer, forever.
///
/// The start-up sweep in [`BackgroundIndexerWorker::run`] fixes a process that
/// begins with a backlog. This covers the residual: a ledger that falls behind
/// afterwards and stops receiving the commits that would trigger it — a rebase
/// writing past the per-commit gate, or an indexer process that does not write
/// the storage it indexes and so has no trigger source at all.
///
/// `interval` of zero disables it; the caller checks that before spawning.
///
/// The same tick runs a collector pass over every ledger whose chain may
/// exceed retention (see [`GcTick`]), so a ledger that stops publishing does
/// not keep the versions its last burst left inside the age guard, and then
/// any [`Housekeeping`] installed on the handle.
async fn run_catchup_sweeps(
    handle: TriggerHandle,
    nameservice: Arc<dyn IndexingNameService>,
    interval: Duration,
    gc: GcTick,
    housekeeping: HousekeepingSlot,
) {
    let mut ticker = tokio::time::interval(interval);
    // `Skip` rather than the default `Burst`: if a sweep overruns the period,
    // running the missed ticks back to back would list the nameservice in a
    // tight loop for as long as it takes to catch up.
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // The first tick of a tokio interval fires immediately, and `run` has just
    // swept — but it has not collected. A process that starts on a chain its
    // predecessor left inside the age guard collects it here rather than at
    // the ledger's next publish, which for a load-once dataset never comes.
    ticker.tick().await;
    match nameservice.all_records().await {
        Ok(records) => gc.collect_idle(&records).await,
        Err(e) => warn!(error = %e, "start-up collector pass: all_records() failed"),
    }
    run_housekeeping(&housekeeping).await;

    let mut last_seen: HashMap<LedgerId, i64> = HashMap::new();
    loop {
        ticker.tick().await;

        let records = match nameservice.all_records().await {
            Ok(records) => records,
            Err(e) => {
                warn!(error = %e, "catch-up re-sweep: all_records() failed");
                continue;
            }
        };

        handle.clear_superseded_halts(&records).await;
        for (ledger_id, commit_t) in stalled_ledgers(&records, &last_seen) {
            handle.trigger_if_idle(&ledger_id, commit_t).await;
        }

        gc.collect_idle(&records).await;
        run_housekeeping(&housekeeping).await;

        last_seen = records
            .iter()
            .filter(|r| !r.retracted)
            .map(|r| (r.ledger_id.clone(), r.commit_t))
            .collect();
    }
}

/// The periodic collector pass: what [`run_catchup_sweeps`] needs to run
/// [`GcPassContext::run`] over every ledger in a listing.
struct GcTick {
    ctx: GcPassContext,
    semaphore: Arc<Semaphore>,
    locks: GcLocks,
}

impl GcTick {
    /// One collector pass per listed ledger whose chain can exceed retention,
    /// sequentially, under one GC slot at a time.
    ///
    /// Sequential on purpose: this is maintenance, and a deployment with many
    /// ledgers should see it as a trickle rather than a burst against the
    /// storage request cap. Ledgers held for maintenance are skipped — a
    /// sweep or reindex owns them — and so are ledgers with a pass in flight.
    /// A ledger whose `index_t` cannot have produced more versions than
    /// retention keeps is skipped before any storage read.
    async fn collect_idle(&self, records: &[NsRecord]) {
        let keep_count = 1_i64 + i64::from(self.ctx.config.gc_max_old_indexes);
        let mut passes = 0usize;
        let mut cleaned = 0usize;
        for record in records {
            let Some(root_id) = record.index_head_id.as_ref() else {
                continue;
            };
            if record.retracted || record.index_t <= keep_count {
                continue;
            }
            if self
                .ctx
                .maintenance
                .lock()
                .map_or(true, |holds| holds.contains(&record.ledger_id))
            {
                continue;
            }
            let Ok(_permit) = Arc::clone(&self.semaphore).try_acquire_owned() else {
                debug!("periodic collector pass: no GC slot free; trying again next tick");
                return;
            };
            let Some(guard) = try_hold_gc(&self.locks, &ledger_name_of(&record.ledger_id)) else {
                continue;
            };
            passes += 1;
            match self
                .ctx
                .run(
                    &record.ledger_id,
                    &record.storage_namespace(),
                    root_id,
                    &guard,
                    InFlightBuild::GiveUp,
                )
                .await
            {
                Ok(result) => cleaned += result.indexes_cleaned,
                Err(e) => warn!(
                    ledger_id = %record.ledger_id,
                    error = %e,
                    "periodic collector pass failed (non-fatal)"
                ),
            }
        }
        if cleaned > 0 {
            info!(
                passes,
                cleaned, "periodic collector pass released index versions"
            );
        } else {
            debug!(
                passes,
                "periodic collector pass found nothing past retention"
            );
        }
    }
}

/// Translate [`NameServiceEvent::LedgerCommitPublished`] from
/// `subscription` into [`IndexerHandle::trigger`] calls. A catch-up
/// sweep runs on `Lagged`; the startup sweep belongs to
/// [`BackgroundIndexerWorker::run`], which performs it whether or not
/// a bus was wired. Returns when the bus closes.
///
/// Takes an already-created [`Subscription`](fluree_db_nameservice::Subscription)
/// rather than the bus: `run` subscribes synchronously so events are buffered
/// from before the start-up sweep begins, whatever order the two tasks run in.
async fn run_event_subscriber(
    mut subscription: fluree_db_nameservice::Subscription,
    handle: TriggerHandle,
    nameservice: Arc<dyn IndexingNameService>,
) {
    loop {
        match subscription.receiver.recv().await {
            Ok(NameServiceEvent::LedgerCommitPublished {
                ledger_id,
                commit_t,
                ..
            }) => {
                debug!(
                    ledger_id = %ledger_id,
                    commit_t,
                    "Indexer subscriber: trigger from LedgerCommitPublished"
                );
                let _ = handle.trigger(&ledger_id, commit_t).await;
            }
            Ok(_) => {}
            Err(broadcast::error::RecvError::Lagged(skipped)) => {
                warn!(
                    skipped,
                    "Indexer subscriber lagged on broadcast channel; running catch-up sweep"
                );
                catch_up_sweep(&handle, nameservice.as_ref()).await;
            }
            Err(broadcast::error::RecvError::Closed) => {
                debug!("Indexer subscriber: broadcast channel closed; exiting");
                return;
            }
        }
    }
}

// =============================================================================
// Post-commit indexing helpers (embedded-orchestrator feature)
// =============================================================================

/// Result of a post-commit refresh attempt (embedded mode)
///
/// `attempted` is true only if we actually invoked the index build.
/// Early-returns (threshold not met, nothing to do) set `attempted: false`.
#[cfg(feature = "embedded-orchestrator")]
#[derive(Debug)]
pub struct PostCommitIndexResult {
    /// True if index build was actually invoked
    pub attempted: bool,
    /// True if index build succeeded
    pub refreshed: bool,
    /// True if publish_index succeeded
    pub published: bool,
    /// True if apply_index succeeded
    pub applied: bool,
    /// The index result if successful
    pub refresh: Option<IndexResult>,
    /// Error message if any step failed (for logging)
    pub error: Option<String>,
}

#[cfg(feature = "embedded-orchestrator")]
fn current_ns_record(ledger: &LedgerState) -> Option<&fluree_db_nameservice::NsRecord> {
    let record = ledger.ns_record.as_ref()?;
    let commit_matches =
        record.commit_t == ledger.t() && record.commit_head_id == ledger.head_commit_id;
    let index_matches =
        record.index_t == ledger.index_t() && record.index_head_id == ledger.head_index_id;

    if record.ledger_id == *ledger.ledger_id() && commit_matches && index_matches {
        Some(record)
    } else {
        None
    }
}

/// Opportunistically refresh + publish + apply after a commit.
///
/// - Uses the provided `storage` for index building and apply.
/// - Uses `target_t` explicitly (use `CommitReceipt.t`).
/// - Never fails the commit path; returns status + error string for logging.
/// - **Applies index even if publish fails** for local correctness.
#[cfg(feature = "embedded-orchestrator")]
pub async fn maybe_refresh_after_commit<S>(
    storage: &S,
    nameservice: &dyn IndexingNameService,
    mut ledger: LedgerState,
    index_config: &IndexConfig,
    indexer_config: IndexerConfig,
    _target_t: i64,
) -> (LedgerState, PostCommitIndexResult)
where
    S: Storage + fluree_db_core::StorageMethod + Clone + Send + Sync + 'static,
{
    // Check threshold
    if ledger.maybe_trigger_index(index_config).is_none() {
        return (
            ledger,
            PostCommitIndexResult {
                attempted: false,
                refreshed: false,
                published: false,
                applied: false,
                refresh: None,
                error: None,
            },
        );
    }

    // Early-return if nothing to do
    let effective_target_t = ledger.t();
    if ledger.novelty_size() == 0 || effective_target_t <= ledger.index_t() {
        return (
            ledger,
            PostCommitIndexResult {
                attempted: false,
                refreshed: false,
                published: false,
                applied: false,
                refresh: None,
                error: None,
            },
        );
    }

    let ledger_addr = ledger.ledger_id().to_string();
    let backend = StorageBackend::Managed(std::sync::Arc::new(storage.clone()));
    let cs: std::sync::Arc<dyn fluree_db_core::ContentStore> =
        match fluree_db_nameservice::branched_content_store_for_record_or_id(
            &backend,
            nameservice,
            current_ns_record(&ledger),
            &ledger_addr,
        )
        .await
        {
            Ok(cs) => cs,
            Err(e) => {
                return (
                    ledger,
                    PostCommitIndexResult {
                        attempted: true,
                        refreshed: false,
                        published: false,
                        applied: false,
                        refresh: None,
                        error: Some(format!("build branched content store: {e}")),
                    },
                );
            }
        };

    // Use the ledger's reindex_max_bytes as the commit-walk byte budget
    // so incremental indexing falls back to a full rebuild when the
    // commit chain would exceed the novelty threshold.
    let mut indexer_config = indexer_config;
    if indexer_config.incremental_max_commit_bytes.is_none() {
        indexer_config.incremental_max_commit_bytes = Some(index_config.reindex_max_bytes);
    }

    // Per-build fuel tracker — the transactor combined path measures but does
    // not surface fuel back through the transaction response. The resulting
    // IndexResult.fuel is logged below; callers may also read it via
    // PostCommitIndexResult.refresh but should not attribute it to their
    // commit's tracking response.
    let build_tracker =
        fluree_db_core::tracking::Tracker::new(fluree_db_core::tracking::TrackingOptions {
            track_fuel: true,
            ..Default::default()
        });
    let build_result = if let Some(record) = current_ns_record(&ledger) {
        crate::build_index_for_record_with_tracker(
            cs.clone(),
            build_tracker,
            record,
            indexer_config,
        )
        .await
    } else {
        crate::build_index_for_ledger_with_tracker(
            cs.clone(),
            build_tracker,
            nameservice,
            &ledger_addr,
            indexer_config,
        )
        .await
    };

    match build_result {
        Ok(result) => {
            tracing::info!(
                ledger_id = %ledger_addr,
                index_t = result.index_t,
                fuel = ?result.fuel,
                "post-commit index build complete"
            );
            // Track publish result but continue regardless. The artifacts
            // go to the device before the pointer that names them.
            let publish_result = match cs.sync().await {
                Ok(()) => nameservice
                    .publish_index_fenced(
                        &ledger_addr,
                        result.basis.clone(),
                        result.index_t,
                        &result.root_id,
                    )
                    .await
                    .map_err(|e| e.to_string()),
                Err(e) => Err(format!("flush index artifacts: {e}")),
            };
            let published = publish_result.is_ok();
            let publish_error = publish_result.err().map(|e| e.to_string());

            // Apply even if publish failed (local correctness)
            let apply_result = ledger.apply_index(&result.root_id, &cs).await;
            let applied = apply_result.is_ok();

            // Build final error message
            let error = match (&publish_error, &apply_result) {
                (Some(pe), Ok(())) => Some(format!("index applied but publish failed: {pe}")),
                (None, Err(ae)) => Some(format!("index published but apply_index failed: {ae}")),
                (Some(pe), Err(ae)) => Some(format!(
                    "publish failed: {pe}; apply_index also failed: {ae}"
                )),
                (None, Ok(())) => None,
            };

            (
                ledger,
                PostCommitIndexResult {
                    attempted: true,
                    refreshed: true,
                    published,
                    applied,
                    refresh: Some(result),
                    error,
                },
            )
        }
        Err(e) => (
            ledger,
            PostCommitIndexResult {
                attempted: true,
                refreshed: false,
                published: false,
                applied: false,
                refresh: None,
                error: Some(e.to_string()),
            },
        ),
    }
}

/// Blocking refresh path for hard-threshold scenarios (call before commit).
///
/// - Intended usage: if `ledger.require_index(&index_config).is_some()`, call this.
/// - Should typically run *before* staging (since `stage()` also checks max novelty).
/// - Errors are fatal here because the caller is explicitly trying to unblock commits.
#[cfg(feature = "embedded-orchestrator")]
pub async fn require_refresh_before_commit<S>(
    storage: &S,
    nameservice: &dyn IndexingNameService,
    mut ledger: LedgerState,
    indexer_config: IndexerConfig,
    _target_t: i64,
) -> Result<LedgerState>
where
    S: Storage + fluree_db_core::StorageMethod + Clone + Send + Sync + 'static,
{
    let ledger_addr = ledger.ledger_id().to_string();
    let backend = StorageBackend::Managed(std::sync::Arc::new(storage.clone()));
    let cs: std::sync::Arc<dyn fluree_db_core::ContentStore> =
        fluree_db_nameservice::branched_content_store_for_record_or_id(
            &backend,
            nameservice,
            current_ns_record(&ledger),
            &ledger_addr,
        )
        .await
        .map_err(|e| crate::error::IndexerError::NameService(e.to_string()))?;

    // Per-build fuel tracker — measurement only; the pre-commit refresh path
    // returns Ok(LedgerState) and so cannot surface fuel back to the caller.
    // The tally is logged below.
    let build_tracker =
        fluree_db_core::tracking::Tracker::new(fluree_db_core::tracking::TrackingOptions {
            track_fuel: true,
            ..Default::default()
        });
    let result = if let Some(record) = current_ns_record(&ledger) {
        crate::build_index_for_record_with_tracker(
            cs.clone(),
            build_tracker,
            record,
            indexer_config,
        )
        .await?
    } else {
        crate::build_index_for_ledger_with_tracker(
            cs.clone(),
            build_tracker,
            nameservice,
            &ledger_addr,
            indexer_config,
        )
        .await?
    };

    tracing::info!(
        ledger_id = %ledger_addr,
        index_t = result.index_t,
        fuel = ?result.fuel,
        "pre-commit index refresh complete"
    );

    cs.sync().await.map_err(|e| {
        IndexerError::Core(fluree_db_core::Error::io(format!(
            "flush index artifacts: {e}"
        )))
    })?;
    nameservice
        .publish_index_fenced(&ledger_addr, result.basis, result.index_t, &result.root_id)
        .await
        .map_err(|e| crate::error::IndexerError::NameService(e.to_string()))?;

    ledger
        .apply_index(&result.root_id, &cs)
        .await
        .map_err(|e| IndexerError::LedgerApply(e.to_string()))?;

    Ok(ledger)
}

#[cfg(test)]
mod tests {
    use super::*;
    use fluree_db_nameservice::testing::CurrentFence;

    fn id(s: &str) -> LedgerId {
        LedgerId::parse(s).unwrap()
    }

    fn name(s: &str) -> LedgerName {
        LedgerName::parse(s).unwrap()
    }
    use fluree_db_core::{
        ContentAddressedWrite, ContentId, ContentKind, Flake, FlakeValue, MemoryStorage, Sid,
    };
    use fluree_db_nameservice::memory::MemoryNameService;
    use fluree_db_nameservice::NameServiceLookup;
    use fluree_db_novelty::Commit;
    use std::collections::HashMap;

    fn make_flake(s_code: u16, s_name: &str, p_code: u16, p_name: &str, val: i64, t: i64) -> Flake {
        Flake::new(
            Sid::new(s_code, s_name),
            Sid::new(p_code, p_name),
            FlakeValue::Long(val),
            Sid::new(2, "xsd:long"),
            t,
            true,
            None,
        )
    }

    async fn store_commit(storage: &MemoryStorage, commit: &Commit) -> ContentId {
        use fluree_db_core::commit::codec::envelope::{encode_envelope_fields, CodecEnvelope};
        use fluree_db_core::commit::codec::format::{
            self, CommitFooter, CommitHeader, FOOTER_LEN, HEADER_LEN,
        };
        use fluree_db_core::commit::codec::op_codec::{encode_op, CommitDicts};
        use std::collections::HashMap;

        let mut dicts = CommitDicts::new();
        let mut ops_buf = Vec::new();
        for f in &commit.flakes {
            encode_op(f, &mut dicts, &mut ops_buf).unwrap();
        }

        let envelope = CodecEnvelope {
            t: commit.t,
            parents: commit.parents.clone(),
            namespace_delta: commit
                .namespace_delta
                .iter()
                .map(|(k, v)| (*k, v.clone()))
                .collect::<HashMap<_, _>>(),
            txn: commit.txn.clone(),
            time: commit.time.clone(),
            txn_signature: None,
            txn_meta: commit.txn_meta.clone(),
            graph_delta: commit.graph_delta.clone(),
            ns_split_mode: None,
            graph_drops: Vec::new(),
        };
        let mut envelope_bytes = Vec::new();
        encode_envelope_fields(&envelope, &mut envelope_bytes).unwrap();

        let dict_bytes: Vec<Vec<u8>> = vec![
            dicts.graph.serialize(),
            dicts.subject.serialize(),
            dicts.predicate.serialize(),
            dicts.datatype.serialize(),
            dicts.object_ref.serialize(),
        ];

        let ops_section_len = ops_buf.len() as u32;
        let envelope_len = envelope_bytes.len() as u32;
        let dict_start = HEADER_LEN + envelope_bytes.len() + ops_buf.len();
        let mut dict_locations = [format::DictLocation::default(); 5];
        let mut offset = dict_start as u64;
        for (i, d) in dict_bytes.iter().enumerate() {
            dict_locations[i] = format::DictLocation {
                offset,
                len: d.len() as u32,
            };
            offset += d.len() as u64;
        }

        let footer = CommitFooter {
            dicts: dict_locations,
            ops_section_len,
        };
        let header = CommitHeader {
            version: format::VERSION,
            flags: 0,
            t: commit.t,
            op_count: commit.flakes.len() as u32,
            envelope_len,
            sig_block_len: 0,
        };

        // V4: no embedded hash
        let total_len = HEADER_LEN
            + envelope_bytes.len()
            + ops_buf.len()
            + dict_bytes.iter().map(std::vec::Vec::len).sum::<usize>()
            + FOOTER_LEN;
        let mut blob = vec![0u8; total_len];

        let mut pos = 0;
        header.write_to(&mut blob[pos..]);
        pos += HEADER_LEN;
        blob[pos..pos + envelope_bytes.len()].copy_from_slice(&envelope_bytes);
        pos += envelope_bytes.len();
        blob[pos..pos + ops_buf.len()].copy_from_slice(&ops_buf);
        pos += ops_buf.len();
        for d in &dict_bytes {
            blob[pos..pos + d.len()].copy_from_slice(d);
            pos += d.len();
        }
        footer.write_to(&mut blob[pos..]);

        // Write via content_write_bytes (CID = SHA-256 of full blob)
        storage
            .content_write_bytes(
                ContentKind::Commit,
                &fluree_db_core::StorageNamespace::parse_legacy("test:main").unwrap(),
                &blob,
            )
            .await
            .unwrap();

        ContentId::new(ContentKind::Commit, &blob)
    }

    #[tokio::test]
    async fn test_orchestrator_needs_indexing_no_commits() {
        let storage = MemoryStorage::new();
        let ns = Arc::new(MemoryNameService::new());
        ns.create_ledger("test:main").unwrap();

        let orchestrator = IndexerOrchestrator::new(
            StorageBackend::Managed(Arc::new(storage)),
            ns.clone(),
            IndexerConfig::small(),
        );

        // No commits - doesn't need indexing
        let needs = orchestrator.needs_indexing(&id("test:main")).await.unwrap();
        assert!(!needs);
    }

    #[tokio::test]
    async fn test_orchestrator_needs_indexing_with_commits_no_index() {
        let storage = MemoryStorage::new();
        let ns = Arc::new(MemoryNameService::new());

        // Setup a commit
        let commit = Commit {
            id: None,
            t: 1,
            time: None,
            flakes: vec![make_flake(1, "ex:alice", 1, "ex:age", 30, 1)],
            parents: Vec::new(),
            txn: None,
            namespace_delta: HashMap::from([(1, "ex:".to_string())]),
            txn_signature: None,
            commit_signatures: Vec::new(),
            redaction: None,
            txn_meta: Vec::new(),
            graph_delta: HashMap::new(),
            ns_split_mode: None,
            graph_drops: Vec::new(),
            num_big_typing: fluree_db_core::NumBigTyping::Declared,
        };
        let cid = store_commit(&storage, &commit).await;
        fluree_db_nameservice::testing::create_at_name_root(&ns, "test:main")
            .await
            .unwrap();
        ns.publish_commit("test:main", 1, &cid).await.unwrap();

        let orchestrator = IndexerOrchestrator::new(
            StorageBackend::Managed(Arc::new(storage)),
            ns.clone(),
            IndexerConfig::small(),
        );

        // Has commits but no index - needs indexing
        let needs = orchestrator.needs_indexing(&id("test:main")).await.unwrap();
        assert!(needs);
    }

    #[tokio::test]
    async fn test_orchestrator_needs_indexing_index_current() {
        let storage = MemoryStorage::new();
        let ns = Arc::new(MemoryNameService::new());

        // Setup a commit
        let commit = Commit {
            id: None,
            t: 1,
            time: None,
            flakes: vec![make_flake(1, "ex:alice", 1, "ex:age", 30, 1)],
            parents: Vec::new(),
            txn: None,
            namespace_delta: HashMap::from([(1, "ex:".to_string())]),
            txn_signature: None,
            commit_signatures: Vec::new(),
            redaction: None,
            txn_meta: Vec::new(),
            graph_delta: HashMap::new(),
            ns_split_mode: None,
            graph_drops: Vec::new(),
            num_big_typing: fluree_db_core::NumBigTyping::Declared,
        };
        let cid = store_commit(&storage, &commit).await;
        fluree_db_nameservice::testing::create_at_name_root(&ns, "test:main")
            .await
            .unwrap();
        ns.publish_commit("test:main", 1, &cid).await.unwrap();

        let config = IndexerConfig::small()
            .with_data_dir(std::env::temp_dir().join("fluree-test-orch-idx-current"));
        let orchestrator = IndexerOrchestrator::new(
            StorageBackend::Managed(Arc::new(storage.clone())),
            ns.clone(),
            config,
        );

        // Index the ledger
        let result = orchestrator
            .index_and_publish(&id("test:main"))
            .await
            .unwrap();
        assert_eq!(result.index_t, 1);

        // Now index is current - doesn't need indexing
        let needs = orchestrator.needs_indexing(&id("test:main")).await.unwrap();
        assert!(!needs);
    }

    #[tokio::test]
    async fn test_orchestrator_needs_indexing_index_behind() {
        let storage = MemoryStorage::new();
        let ns = Arc::new(MemoryNameService::new());

        // Setup first commit and index
        let commit1 = Commit {
            id: None,
            t: 1,
            time: None,
            flakes: vec![make_flake(1, "ex:alice", 1, "ex:age", 30, 1)],
            parents: Vec::new(),
            txn: None,
            namespace_delta: HashMap::from([(1, "ex:".to_string())]),
            txn_signature: None,
            commit_signatures: Vec::new(),
            redaction: None,
            txn_meta: Vec::new(),
            graph_delta: HashMap::new(),
            ns_split_mode: None,
            graph_drops: Vec::new(),
            num_big_typing: fluree_db_core::NumBigTyping::Declared,
        };
        let cid1 = store_commit(&storage, &commit1).await;
        fluree_db_nameservice::testing::create_at_name_root(&ns, "test:main")
            .await
            .unwrap();
        ns.publish_commit("test:main", 1, &cid1).await.unwrap();

        let config = IndexerConfig::small()
            .with_data_dir(std::env::temp_dir().join("fluree-test-orch-idx-behind"));
        let orchestrator = IndexerOrchestrator::new(
            StorageBackend::Managed(Arc::new(storage.clone())),
            ns.clone(),
            config,
        );
        orchestrator
            .index_and_publish(&id("test:main"))
            .await
            .unwrap();

        // Add another commit
        let commit2 = Commit {
            id: None,
            t: 2,
            time: None,
            flakes: vec![make_flake(1, "ex:bob", 1, "ex:age", 25, 2)],
            parents: vec![cid1.clone()],
            txn: None,
            namespace_delta: HashMap::new(),
            txn_signature: None,
            commit_signatures: Vec::new(),
            redaction: None,
            txn_meta: Vec::new(),
            graph_delta: HashMap::new(),
            ns_split_mode: None,
            graph_drops: Vec::new(),
            num_big_typing: fluree_db_core::NumBigTyping::Declared,
        };
        let cid2 = store_commit(&storage, &commit2).await;
        ns.publish_commit("test:main", 2, &cid2).await.unwrap();

        // Index is now behind - needs indexing
        let needs = orchestrator.needs_indexing(&id("test:main")).await.unwrap();
        assert!(needs);
    }

    #[tokio::test]
    async fn test_orchestrator_index_ledger() {
        let storage = MemoryStorage::new();
        let ns = Arc::new(MemoryNameService::new());

        // Setup a commit
        let commit = Commit {
            id: None,
            t: 1,
            time: None,
            flakes: vec![make_flake(1, "ex:alice", 1, "ex:age", 30, 1)],
            parents: Vec::new(),
            txn: None,
            namespace_delta: HashMap::from([(1, "ex:".to_string())]),
            txn_signature: None,
            commit_signatures: Vec::new(),
            redaction: None,
            txn_meta: Vec::new(),
            graph_delta: HashMap::new(),
            ns_split_mode: None,
            graph_drops: Vec::new(),
            num_big_typing: fluree_db_core::NumBigTyping::Declared,
        };
        let cid = store_commit(&storage, &commit).await;
        fluree_db_nameservice::testing::create_at_name_root(&ns, "test:main")
            .await
            .unwrap();
        ns.publish_commit("test:main", 1, &cid).await.unwrap();

        let config = IndexerConfig::small()
            .with_data_dir(std::env::temp_dir().join("fluree-test-orch-idx-ledger"));
        let orchestrator = IndexerOrchestrator::new(
            StorageBackend::Managed(Arc::new(storage.clone())),
            ns.clone(),
            config,
        );

        let result = orchestrator.index_ledger(&id("test:main")).await.unwrap();
        assert_eq!(result.index_t, 1);
        assert_eq!(result.ledger_id, "test:main");
    }

    /// Two passes for branches of one ledger cannot overlap, and a waiter
    /// gets the lock once the pass in flight drops it.
    #[tokio::test]
    async fn gc_lock_is_exclusive_per_ledger_name_and_waits_for_release() {
        let locks: GcLocks = Arc::default();
        let first = try_hold_gc(&locks, &name("db")).expect("free lock");
        assert!(
            try_hold_gc(&locks, &name("db")).is_none(),
            "a second pass on the same ledger must be refused"
        );
        assert!(
            try_hold_gc(&locks, &name("other")).is_some(),
            "other ledgers are independent"
        );

        let waiter = {
            let locks = Arc::clone(&locks);
            tokio::spawn(async move {
                let _guard = hold_gc(&locks, &name("db")).await;
            })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(
            !waiter.is_finished(),
            "the waiter must block while the pass holds the lock"
        );
        drop(first);
        tokio::time::timeout(Duration::from_secs(5), waiter)
            .await
            .expect("the waiter acquires once the pass releases")
            .unwrap();
    }

    /// A release window keeps every branch of its ledger from building, and
    /// closing it wakes the worker so a deferred build resumes.
    #[tokio::test]
    async fn a_release_window_defers_builds_on_every_branch_of_its_ledger() {
        let locks: GcLocks = Arc::default();
        let maintenance: MaintenanceHolds = Arc::default();
        let (tick, tick_rx) = watch::channel(0u64);
        let gc = try_hold_gc(&locks, &name("db")).expect("free lock");

        let window = open_release_window(&gc, &maintenance, &tick, InFlightBuild::GiveUp)
            .await
            .expect("nothing is building");
        assert!(
            try_begin_build(&locks, &id("db")).is_none(),
            "no branch of the ledger may start a build inside the window"
        );
        assert!(
            try_begin_build(&locks, &id("other")).is_some(),
            "other ledgers are independent"
        );

        let ticks_before = *tick_rx.borrow();
        drop(window);
        assert_ne!(
            *tick_rx.borrow(),
            ticks_before,
            "closing wakes the worker so the deferred build resumes"
        );
        assert!(try_begin_build(&locks, &id("db")).is_some());
    }

    /// The worker's admission path honours the window: queued work on a
    /// sibling branch stays pending instead of starting.
    #[tokio::test]
    async fn the_worker_defers_a_build_while_a_sibling_branch_releases() {
        let (worker, handle) = BackgroundIndexerWorker::new(
            StorageBackend::Managed(Arc::new(MemoryStorage::new())),
            Arc::new(MemoryNameService::new()),
            IndexerConfig::small(),
        );
        let gc = handle.hold_gc(&name("db")).await;
        let window = handle.open_release_window(&gc).await.expect("quiet");

        let _completion = handle.trigger(&id("db:dev"), 1).await;
        worker.process_ledger(&id("db:dev")).await;
        let status = handle
            .status(&id("db:dev"))
            .await
            .expect("ledger is tracked");
        assert_eq!(
            status.phase,
            IndexPhase::Pending,
            "the build must not start while db:main's pass releases"
        );

        // With the window closed the build is admitted; this ledger does not
        // exist, so admission shows as the work being resolved.
        drop(window);
        worker.process_ledger(&id("db:dev")).await;
        let status = handle
            .status(&id("db:dev"))
            .await
            .expect("ledger is tracked");
        assert_eq!(status.phase, IndexPhase::Idle);
    }

    /// The window opens only once a build already in flight has ended —
    /// the build may have uploaded a blob the pass is about to release — and
    /// holds new builds off while it waits. The periodic pass gives up instead.
    #[tokio::test]
    async fn a_release_window_waits_out_a_build_in_flight() {
        let locks: GcLocks = Arc::default();
        let maintenance: MaintenanceHolds = Arc::default();
        let (tick, _tick_rx) = watch::channel(0u64);
        let gc = try_hold_gc(&locks, &name("db")).expect("free lock");
        let build = try_begin_build(&locks, &id("db")).expect("no window open");

        assert!(
            open_release_window(&gc, &maintenance, &tick, InFlightBuild::GiveUp)
                .await
                .is_none(),
            "the periodic pass does not wait behind a build"
        );
        assert!(
            try_begin_build(&locks, &id("db")).is_some(),
            "a window given up must not leave builds deferred"
        );

        let waiter = {
            let (maintenance, tick) = (Arc::clone(&maintenance), tick.clone());
            tokio::spawn(async move {
                open_release_window(&gc, &maintenance, &tick, InFlightBuild::WaitOut)
                    .await
                    .is_some()
            })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(
            !waiter.is_finished(),
            "the window must not open while a build is in flight"
        );
        assert!(
            try_begin_build(&locks, &id("db")).is_none(),
            "a second build must not start while the window waits"
        );
        drop(build);
        let opened = tokio::time::timeout(Duration::from_secs(5), waiter)
            .await
            .expect("the window opens once the build ends")
            .unwrap();
        assert!(opened);
    }

    /// A reindex or sweep writes index artifacts outside the worker, so a
    /// hold on any branch refuses the window, and taking a hold waits out a
    /// window already open.
    #[tokio::test]
    async fn release_windows_and_maintenance_holds_exclude_each_other() {
        let (_worker, handle) = BackgroundIndexerWorker::new(
            StorageBackend::Managed(Arc::new(MemoryStorage::new())),
            Arc::new(MemoryNameService::new()),
            IndexerConfig::small(),
        );
        let gc = handle.hold_gc(&name("db")).await;

        let held = handle.acquire_maintenance(&id("db:dev")).expect("free");
        assert!(
            handle.open_release_window(&gc).await.is_none(),
            "a sibling branch under maintenance refuses the window"
        );
        drop(held);

        let window = handle
            .open_release_window(&gc)
            .await
            .expect("nothing holds the ledger");
        let quiesce = {
            let handle = handle.clone();
            tokio::spawn(async move { handle.hold_quiesced(&id("db:main")).await.is_some() })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(
            !quiesce.is_finished(),
            "maintenance must not proceed while a pass is releasing"
        );
        drop(window);
        let held = tokio::time::timeout(Duration::from_secs(5), quiesce)
            .await
            .expect("the hold completes once the window closes")
            .unwrap();
        assert!(held);
    }

    /// A chain past retention on a ledger that never publishes again is
    /// collected by the periodic pass. A ledger under a maintenance hold is
    /// left alone.
    #[tokio::test]
    async fn periodic_pass_collects_a_chain_that_no_publish_will_reach() {
        use crate::gc::test_support::{cid_and_addr_for, minimal_fir6_for};
        use fluree_db_binary_index::{BinaryGarbageRef, BinaryPrevIndexRef};
        use fluree_db_core::{ContentStore, StorageWrite};

        const LEDGER: &str = "idle:main";
        let storage = MemoryStorage::new();
        let dict = ContentId::new(ContentKind::IndexLeaf, b"dict");

        let (cid1, addr1) = cid_and_addr_for(LEDGER, ContentKind::IndexRoot, b"r1");
        let (cid2, addr2) = cid_and_addr_for(LEDGER, ContentKind::IndexRoot, b"r2");
        let (cid3, addr3) = cid_and_addr_for(LEDGER, ContentKind::IndexRoot, b"r3");
        let (garb2, garb2_addr) = cid_and_addr_for(LEDGER, ContentKind::GarbageRecord, b"g2");
        let (leaf, leaf_addr) = cid_and_addr_for(LEDGER, ContentKind::IndexLeaf, b"old leaf");

        let root1 = minimal_fir6_for(LEDGER, 1, None, None, dict.clone());
        let root2 = minimal_fir6_for(
            LEDGER,
            2,
            Some(BinaryPrevIndexRef {
                t: 1,
                id: cid1.clone(),
            }),
            Some(BinaryGarbageRef { id: garb2.clone() }),
            dict.clone(),
        );
        let root3 = minimal_fir6_for(
            LEDGER,
            3,
            Some(BinaryPrevIndexRef {
                t: 2,
                id: cid2.clone(),
            }),
            None,
            dict,
        );
        let garbage2 = format!(
            r#"{{"ledger_id": "{LEDGER}", "t": 2, "garbage": ["{leaf}"], "created_at_ms": 1}}"#
        );
        for (addr, bytes) in [
            (&addr1, root1.as_slice()),
            (&addr2, root2.as_slice()),
            (&addr3, root3.as_slice()),
            (&garb2_addr, garbage2.as_bytes()),
            (&leaf_addr, b"old leaf".as_slice()),
        ] {
            storage.write_bytes(addr, bytes).await.unwrap();
        }

        let mut record = NsRecord::new("idle:main");
        record.index_head_id = Some(cid3.clone());
        record.index_t = 3;

        // The release step reads the head from the nameservice, not the record
        // the tick listed.
        let ns = Arc::new(MemoryNameService::new());
        ns.create_ledger(LEDGER).unwrap();
        ns.publish_index(LEDGER, 3, &cid3).await.unwrap();

        let tick = GcTick {
            ctx: GcPassContext {
                backend: StorageBackend::Managed(Arc::new(storage.clone())),
                nameservice: ns,
                config: IndexerConfig {
                    gc_max_old_indexes: 1,
                    gc_min_time_mins: 0,
                    ..IndexerConfig::default()
                },
                maintenance: Arc::default(),
                tick: watch::channel(0u64).0,
            },
            semaphore: Arc::new(Semaphore::new(1)),
            locks: Arc::default(),
        };
        let store = fluree_db_core::storage::content_store_for(
            storage.clone(),
            &fluree_db_core::StorageNamespace::parse_legacy(LEDGER).unwrap(),
        );

        tick.ctx.maintenance.lock().unwrap().insert(id(LEDGER));
        tick.collect_idle(std::slice::from_ref(&record)).await;
        assert!(
            store.has(&cid1).await.unwrap(),
            "a ledger held for maintenance is not collected"
        );
        tick.ctx.maintenance.lock().unwrap().clear();

        tick.collect_idle(std::slice::from_ref(&record)).await;
        assert!(
            !store.has(&cid1).await.unwrap(),
            "t=1 is past retention and must be released without a publish"
        );
        assert!(
            !store.has(&leaf).await.unwrap(),
            "its replaced leaf goes too"
        );
        assert!(store.has(&cid2).await.unwrap());
        assert!(store.has(&cid3).await.unwrap());
    }

    /// The in-memory nameservice, counting how a pass lists branches and
    /// leaving some out of every listing, as an eventually consistent index
    /// does for a branch created a moment ago. Lookups still find them.
    #[derive(Debug)]
    struct ListingNs {
        inner: Arc<MemoryNameService>,
        unlisted: Vec<LedgerId>,
        all_records_calls: std::sync::atomic::AtomicUsize,
        branch_records_calls: std::sync::atomic::AtomicUsize,
    }

    impl ListingNs {
        fn new(inner: Arc<MemoryNameService>, unlisted: &[&str]) -> Self {
            Self {
                inner,
                unlisted: unlisted.iter().map(|s| id(s)).collect(),
                all_records_calls: Default::default(),
                branch_records_calls: Default::default(),
            }
        }

        fn listed(&self, records: Vec<NsRecord>) -> Vec<NsRecord> {
            records
                .into_iter()
                .filter(|r| !self.unlisted.contains(&r.ledger_id))
                .collect()
        }

        /// `(all_records, branch_records)` calls so far.
        fn calls(&self) -> (usize, usize) {
            use std::sync::atomic::Ordering::SeqCst;
            (
                self.all_records_calls.load(SeqCst),
                self.branch_records_calls.load(SeqCst),
            )
        }
    }

    mod listing_ns_impls {
        use super::ListingNs;
        use async_trait::async_trait;
        use fluree_db_core::ContentId;
        use fluree_db_nameservice::{
            BranchLifecycle, ConfigLookup, ConfigValue, GraphSourceLookup, GraphSourceRecord,
            IndexPublisher, NameServiceLookup, NsLookupResult, NsRecord, NsRecordSnapshot, RefKind,
            RefLookup, RefValue, Result, StatusLookup, StatusValue,
        };
        use std::sync::atomic::Ordering::SeqCst;

        #[async_trait]
        impl fluree_db_nameservice::ReasoningIndexesLookup for ListingNs {
            async fn get_reasoning_indexes(
                &self,
                ledger_id: &str,
            ) -> Result<Option<fluree_db_nameservice::ReasoningIndexes>> {
                self.inner.get_reasoning_indexes(ledger_id).await
            }
        }

        #[async_trait]
        impl NameServiceLookup for ListingNs {
            async fn lookup(&self, ledger_id: &str) -> Result<Option<NsRecord>> {
                self.inner.lookup(ledger_id).await
            }
            async fn all_records(&self) -> Result<Vec<NsRecord>> {
                self.all_records_calls.fetch_add(1, SeqCst);
                Ok(self.listed(self.inner.all_records().await?))
            }
            async fn branch_records(&self, ledger_name: &str) -> Result<Vec<NsRecord>> {
                self.branch_records_calls.fetch_add(1, SeqCst);
                Ok(self.listed(self.inner.branch_records(ledger_name).await?))
            }
        }

        #[async_trait]
        impl GraphSourceLookup for ListingNs {
            async fn lookup_graph_source(&self, id: &str) -> Result<Option<GraphSourceRecord>> {
                self.inner.lookup_graph_source(id).await
            }
            async fn lookup_any(&self, id: &str) -> Result<NsLookupResult> {
                self.inner.lookup_any(id).await
            }
            async fn all_graph_source_records(&self) -> Result<Vec<GraphSourceRecord>> {
                self.inner.all_graph_source_records().await
            }
        }

        #[async_trait]
        impl RefLookup for ListingNs {
            async fn get_ref(&self, id: &str, kind: RefKind) -> Result<Option<RefValue>> {
                self.inner.get_ref(id, kind).await
            }
        }

        #[async_trait]
        impl StatusLookup for ListingNs {
            async fn get_status(&self, id: &str) -> Result<Option<StatusValue>> {
                self.inner.get_status(id).await
            }
        }

        #[async_trait]
        impl ConfigLookup for ListingNs {
            async fn get_config(&self, id: &str) -> Result<Option<ConfigValue>> {
                self.inner.get_config(id).await
            }
        }

        #[async_trait]
        impl IndexPublisher for ListingNs {
            async fn publish_index_fenced(
                &self,
                id: &str,
                basis: fluree_db_nameservice::WriteBasis,
                t: i64,
                index_id: &ContentId,
            ) -> Result<()> {
                self.inner
                    .publish_index_fenced(id, basis, t, index_id)
                    .await
            }
        }

        #[async_trait]
        impl BranchLifecycle for ListingNs {
            async fn reset_head_fenced(
                &self,
                id: &str,
                basis: fluree_db_nameservice::WriteBasis,
                snapshot: NsRecordSnapshot,
            ) -> Result<()> {
                self.inner.reset_head_fenced(id, basis, snapshot).await
            }
        }
    }

    /// A branch no listing shows yet is still a sibling once this process
    /// has built it: its head is looked up when the pass releases, and a
    /// dictionary blob it references is deferred. DynamoDB lists through an
    /// eventually consistent index, so a fork created a moment ago can be
    /// missing from a listing taken inside the window.
    #[tokio::test]
    async fn a_branch_no_listing_shows_yet_is_a_sibling_once_built_here() {
        use crate::gc::test_support::{cid_and_addr_for, minimal_fir6_for};
        use fluree_db_binary_index::{BinaryGarbageRef, BinaryPrevIndexRef};
        use fluree_db_core::{ContentStore, DictKind, StorageWrite};

        const MAIN: &str = "db:main";
        const DEV: &str = "db:dev";
        let dict_kind = ContentKind::DictBlob {
            dict: DictKind::Graphs,
        };
        // Seeds unique to this test: the artifact cache is keyed by CID and
        // shared by every test in the process.
        let storage = MemoryStorage::new();
        let (shared, shared_addr) = cid_and_addr_for(MAIN, dict_kind, b"leaf state N");
        let (touched, touched_addr) = cid_and_addr_for(MAIN, dict_kind, b"leaf state N+1");

        let (cid1, addr1) = cid_and_addr_for(MAIN, ContentKind::IndexRoot, b"fork-r1");
        let (cid2, addr2) = cid_and_addr_for(MAIN, ContentKind::IndexRoot, b"fork-r2");
        let (cid3, addr3) = cid_and_addr_for(MAIN, ContentKind::IndexRoot, b"fork-r3");
        let (garb2, garb2_addr) = cid_and_addr_for(MAIN, ContentKind::GarbageRecord, b"fork-g2");
        let (dev1, dev1_addr) = cid_and_addr_for(DEV, ContentKind::IndexRoot, b"fork-d1");
        let prev = |t: i64, id: &ContentId| Some(BinaryPrevIndexRef { t, id: id.clone() });

        let root1 = minimal_fir6_for(MAIN, 1, None, None, shared.clone());
        let root2 = minimal_fir6_for(
            MAIN,
            2,
            prev(1, &cid1),
            Some(BinaryGarbageRef { id: garb2.clone() }),
            touched.clone(),
        );
        let root3 = minimal_fir6_for(MAIN, 3, prev(2, &cid2), None, touched.clone());
        // The fork's own build revived the blob main replaced at t=2.
        let dev_root = minimal_fir6_for(DEV, 4, None, None, shared.clone());
        let garbage2 = format!(
            r#"{{"ledger_id": "{MAIN}", "t": 2, "garbage": ["{shared}"], "created_at_ms": 1}}"#
        );
        for (addr, bytes) in [
            (&addr1, root1.as_slice()),
            (&addr2, root2.as_slice()),
            (&addr3, root3.as_slice()),
            (&dev1_addr, dev_root.as_slice()),
            (&garb2_addr, garbage2.as_bytes()),
            (&shared_addr, b"leaf state N".as_slice()),
            (&touched_addr, b"leaf state N+1".as_slice()),
        ] {
            storage.write_bytes(addr, bytes).await.unwrap();
        }

        let ns = Arc::new(MemoryNameService::new());
        ns.create_ledger(MAIN).unwrap();
        ns.publish_index(MAIN, 3, &cid3).await.unwrap();
        ns.create_ledger(DEV).unwrap();
        ns.publish_index(DEV, 4, &dev1).await.unwrap();

        let ns = Arc::new(ListingNs::new(ns, &[DEV]));
        let ctx = GcPassContext {
            backend: StorageBackend::Managed(Arc::new(storage.clone())),
            nameservice: ns.clone(),
            config: IndexerConfig {
                gc_max_old_indexes: 1,
                ..IndexerConfig::default()
            },
            maintenance: Arc::default(),
            tick: watch::channel(0u64).0,
        };
        let locks: GcLocks = Arc::default();
        drop(try_begin_build(&locks, &id(DEV)).expect("no window open"));

        let gc = try_hold_gc(&locks, &name("db")).expect("free lock");
        let result = ctx
            .run(
                &id(MAIN),
                &StorageNamespace::legacy(&id(MAIN)),
                &cid3,
                &gc,
                InFlightBuild::GiveUp,
            )
            .await
            .unwrap();

        let store = fluree_db_core::storage::content_store_for(
            storage.clone(),
            &fluree_db_core::StorageNamespace::parse_legacy(MAIN).unwrap(),
        );
        assert_eq!(result.indexes_cleaned, 1, "t=1 goes");
        assert_eq!(result.shared_deferred, 1);
        assert!(
            store.has(&shared).await.unwrap(),
            "db:dev's head references the blob; it must survive main's pass"
        );
        assert_eq!(ns.calls(), (0, 1), "one listing of db's branches");
    }

    /// A pass in one worker does not release while another worker on the same
    /// storage builds the ledger, once both share a fence. Each worker's own
    /// locks see only its own builds, so without the fence the pass releases
    /// a blob the other worker's build has produced again, and the root that
    /// build publishes names a blob that is gone.
    #[tokio::test]
    async fn a_pass_does_not_release_while_another_workers_build_is_in_flight() {
        use crate::fence::{IndexFence, LocalIndexFence};
        use crate::gc::test_support::{cid_and_addr_for, minimal_fir6_for};
        use fluree_db_binary_index::{BinaryGarbageRef, BinaryPrevIndexRef};
        use fluree_db_core::{ContentStore, DictKind, StorageWrite};

        const MAIN: &str = "twowk:main";
        let dict_kind = ContentKind::DictBlob {
            dict: DictKind::Graphs,
        };
        let storage = MemoryStorage::new();
        let (shared, shared_addr) = cid_and_addr_for(MAIN, dict_kind, b"twowk leaf N");
        let (touched, touched_addr) = cid_and_addr_for(MAIN, dict_kind, b"twowk leaf N+1");
        let (cid1, addr1) = cid_and_addr_for(MAIN, ContentKind::IndexRoot, b"twowk-r1");
        let (cid2, addr2) = cid_and_addr_for(MAIN, ContentKind::IndexRoot, b"twowk-r2");
        let (cid3, addr3) = cid_and_addr_for(MAIN, ContentKind::IndexRoot, b"twowk-r3");
        let (garb2, garb2_addr) = cid_and_addr_for(MAIN, ContentKind::GarbageRecord, b"twowk-g2");
        let prev = |t: i64, id: &ContentId| Some(BinaryPrevIndexRef { t, id: id.clone() });
        let root1 = minimal_fir6_for(MAIN, 1, None, None, shared.clone());
        let root2 = minimal_fir6_for(
            MAIN,
            2,
            prev(1, &cid1),
            Some(BinaryGarbageRef { id: garb2.clone() }),
            touched.clone(),
        );
        let root3 = minimal_fir6_for(MAIN, 3, prev(2, &cid2), None, touched.clone());
        let garbage2 = format!(
            r#"{{"ledger_id": "{MAIN}", "t": 2, "garbage": ["{shared}"], "created_at_ms": 1}}"#
        );
        for (addr, bytes) in [
            (&addr1, root1.as_slice()),
            (&addr2, root2.as_slice()),
            (&addr3, root3.as_slice()),
            (&garb2_addr, garbage2.as_bytes()),
            (&shared_addr, b"twowk leaf N".as_slice()),
            (&touched_addr, b"twowk leaf N+1".as_slice()),
        ] {
            storage.write_bytes(addr, bytes).await.unwrap();
        }
        let ns = Arc::new(MemoryNameService::new());
        ns.create_ledger(MAIN).unwrap();
        ns.publish_index(MAIN, 3, &cid3).await.unwrap();

        let fence: Arc<dyn IndexFence> = Arc::new(LocalIndexFence::new(ns.clone()));
        let fenced_locks = || -> GcLocks {
            Arc::new(GcLockState {
                fence: Some(Arc::clone(&fence)),
                ..GcLockState::default()
            })
        };

        // The other worker's build: in its own locks, with its fence ticket.
        let builder_locks = fenced_locks();
        let _build = try_begin_build(&builder_locks, &id(MAIN)).expect("no window open");
        let ticket = fence
            .begin_build("twowk")
            .await
            .unwrap()
            .expect("no window open");

        let record_basis = ns.lookup(&id(MAIN)).await.unwrap().unwrap().write_basis();
        let collector_locks = fenced_locks();
        let ctx = GcPassContext {
            backend: StorageBackend::Managed(Arc::new(storage.clone())),
            nameservice: ns.clone(),
            config: IndexerConfig {
                gc_max_old_indexes: 1,
                ..IndexerConfig::default()
            },
            maintenance: Arc::default(),
            tick: watch::channel(0u64).0,
        };
        let gc = try_hold_gc(&collector_locks, &name("twowk")).expect("free lock");
        let result = ctx
            .run(
                &id(MAIN),
                &StorageNamespace::legacy(&id(MAIN)),
                &cid3,
                &gc,
                InFlightBuild::GiveUp,
            )
            .await
            .unwrap();

        let store = fluree_db_core::storage::content_store_for(
            storage.clone(),
            &fluree_db_core::StorageNamespace::parse_legacy(MAIN).unwrap(),
        );
        assert_eq!(result.indexes_cleaned, 0, "the pass gave way to the build");
        assert!(
            store.has(&shared).await.unwrap(),
            "the other worker's build may name the blob; it must survive"
        );
        fence
            .publish_index(ticket, MAIN, record_basis, 4, &cid3)
            .await
            .expect("no release ran while the build was in flight");
    }

    /// A build whose ticket a window has since overtaken is refused at
    /// publish, and the worker reads that as a discard, not a failure.
    #[tokio::test]
    async fn a_build_a_window_overtook_is_refused_at_publish() {
        use crate::fence::{HeldWindow, IndexFence, LocalIndexFence, WindowKind};
        use fluree_db_nameservice::NameServiceLookup;

        let ns = Arc::new(MemoryNameService::new());
        ns.create_ledger("overtaken:main").unwrap();
        let fence: Arc<dyn IndexFence> = Arc::new(LocalIndexFence::new(ns.clone()));
        let ticket = fence.begin_build("overtaken").await.unwrap().unwrap();
        fence.end_build("overtaken", ticket).await;
        let window = HeldWindow::open(&fence, "overtaken", WindowKind::Release, Duration::ZERO)
            .await
            .expect("no build in flight");
        drop(window);

        let root = ContentId::new(ContentKind::IndexRoot, b"overtaken-root");
        let result = IndexResult {
            root_id: root.clone(),
            index_t: 1,
            ledger_id: id("overtaken:main"),
            stats: Default::default(),
            fuel: None,
            basis: fluree_db_nameservice::WriteBasis::default(),
            retention_input_from_t: None,
            handoff: None,
        };
        let store = fluree_db_core::MemoryContentStore::new();
        let outcome = publish_fenced(&store, fence.as_ref(), ticket, &result).await;
        assert!(
            matches!(outcome, Err(crate::error::IndexerError::FenceRefused(_))),
            "{outcome:?}"
        );
        let record = ns.lookup(&id("overtaken:main")).await.unwrap().unwrap();
        assert_eq!(record.index_head_id, None, "nothing published");
    }

    /// A pass lists its ledger's branches afresh, inside the release window
    /// where the ledger's builds wait on it, and never the whole nameservice.
    /// Under the default settings, a ledger publishing faster than the age
    /// guard keeps ten old versions: the eleventh goes although its garbage is
    /// fresh, and the listing finds the fork that still reads its blob.
    #[tokio::test]
    async fn a_pass_lists_its_ledgers_branches_afresh() {
        use crate::gc::test_support::{cid_and_addr_for, minimal_fir6_for};
        use fluree_db_binary_index::{BinaryGarbageRef, BinaryPrevIndexRef};
        use fluree_db_core::{ContentStore, DictKind, StorageWrite};

        const MAIN: &str = "ceil:main";
        const DEV: &str = "ceil:dev";
        const VERSIONS: i64 = 12;
        let dict_kind = ContentKind::DictBlob {
            dict: DictKind::Graphs,
        };
        let storage = MemoryStorage::new();
        let (shared, shared_addr) = cid_and_addr_for(MAIN, dict_kind, b"ceil leaf N");
        let (touched, touched_addr) = cid_and_addr_for(MAIN, dict_kind, b"ceil leaf N+1");
        storage
            .write_bytes(&shared_addr, b"ceil leaf N")
            .await
            .unwrap();
        storage
            .write_bytes(&touched_addr, b"ceil leaf N+1")
            .await
            .unwrap();

        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        let mut roots: Vec<ContentId> = Vec::new();
        for t in 1..=VERSIONS {
            let (root, root_addr) = cid_and_addr_for(
                MAIN,
                ContentKind::IndexRoot,
                format!("ceil-r{t}").as_bytes(),
            );
            let (garbage, prev) = match roots.last() {
                None => (None, None),
                Some(prev) => {
                    let (g, g_addr) = cid_and_addr_for(
                        MAIN,
                        ContentKind::GarbageRecord,
                        format!("ceil-g{t}").as_bytes(),
                    );
                    // Version 2 replaced the blob version 1 read.
                    let named = if t == 2 {
                        format!(r#""{shared}""#)
                    } else {
                        String::new()
                    };
                    let body = format!(
                        r#"{{"ledger_id": "{MAIN}", "t": {t}, "garbage": [{named}], "created_at_ms": {now_ms}}}"#
                    );
                    storage.write_bytes(&g_addr, body.as_bytes()).await.unwrap();
                    (
                        Some(BinaryGarbageRef { id: g }),
                        Some(BinaryPrevIndexRef {
                            t: t - 1,
                            id: prev.clone(),
                        }),
                    )
                }
            };
            let reads = if t == 1 { &shared } else { &touched };
            let bytes = minimal_fir6_for(MAIN, t, prev, garbage, reads.clone());
            storage.write_bytes(&root_addr, &bytes).await.unwrap();
            roots.push(root);
        }
        let head = roots.last().unwrap().clone();
        // A fork of version 1.
        let (dev1, dev1_addr) = cid_and_addr_for(DEV, ContentKind::IndexRoot, b"ceil-d1");
        let dev_root = minimal_fir6_for(DEV, 1, None, None, shared.clone());
        storage.write_bytes(&dev1_addr, &dev_root).await.unwrap();

        let ns = Arc::new(MemoryNameService::new());
        ns.create_ledger(MAIN).unwrap();
        ns.publish_index(MAIN, VERSIONS, &head).await.unwrap();
        ns.create_ledger(DEV).unwrap();
        ns.publish_index(DEV, 1, &dev1).await.unwrap();

        // A ledger the pass has no business listing.
        ns.create_ledger("other:main").unwrap();
        let ns = Arc::new(ListingNs::new(ns, &[]));
        let ctx = GcPassContext {
            backend: StorageBackend::Managed(Arc::new(storage.clone())),
            nameservice: ns.clone(),
            config: IndexerConfig::default(),
            maintenance: Arc::default(),
            tick: watch::channel(0u64).0,
        };
        let locks: GcLocks = Arc::default();
        let gc = try_hold_gc(&locks, &name("ceil")).expect("free lock");
        let result = ctx
            .run(
                &id(MAIN),
                &StorageNamespace::legacy(&id(MAIN)),
                &head,
                &gc,
                InFlightBuild::GiveUp,
            )
            .await
            .unwrap();

        let store = fluree_db_core::storage::content_store_for(
            storage.clone(),
            &fluree_db_core::StorageNamespace::parse_legacy(MAIN).unwrap(),
        );
        assert_eq!(
            (result.indexes_cleaned, result.age_guard_overridden),
            (1, 1),
            "the eleventh old version goes, inside the age guard"
        );
        assert_eq!(result.retained, 11);
        assert!(!store.has(&roots[0]).await.unwrap());
        assert_eq!(result.shared_deferred, 1);
        assert!(
            store.has(&shared).await.unwrap(),
            "ceil:dev's head reads the blob"
        );
        assert_eq!(
            ns.calls(),
            (0, 1),
            "the pass lists ceil's branches once and never the whole nameservice"
        );
    }

    #[tokio::test]
    async fn test_orchestrator_index_and_publish() {
        let storage = MemoryStorage::new();
        let ns = Arc::new(MemoryNameService::new());

        // Setup a commit
        let commit = Commit {
            id: None,
            t: 1,
            time: None,
            flakes: vec![make_flake(1, "ex:alice", 1, "ex:age", 30, 1)],
            parents: Vec::new(),
            txn: None,
            namespace_delta: HashMap::from([(1, "ex:".to_string())]),
            txn_signature: None,
            commit_signatures: Vec::new(),
            redaction: None,
            txn_meta: Vec::new(),
            graph_delta: HashMap::new(),
            ns_split_mode: None,
            graph_drops: Vec::new(),
            num_big_typing: fluree_db_core::NumBigTyping::Declared,
        };
        let cid = store_commit(&storage, &commit).await;
        fluree_db_nameservice::testing::create_at_name_root(&ns, "test:main")
            .await
            .unwrap();
        ns.publish_commit("test:main", 1, &cid).await.unwrap();

        let config = IndexerConfig::small()
            .with_data_dir(std::env::temp_dir().join("fluree-test-orch-idx-publish"));
        let orchestrator = IndexerOrchestrator::new(
            StorageBackend::Managed(Arc::new(storage.clone())),
            ns.clone(),
            config,
        );

        let result = orchestrator
            .index_and_publish(&id("test:main"))
            .await
            .unwrap();
        assert_eq!(result.index_t, 1);

        // Verify the index was published
        let record = ns.lookup("test:main").await.unwrap().unwrap();
        assert_eq!(record.index_t, 1);
        assert!(record.index_head_id.is_some());
    }

    #[tokio::test]
    async fn test_orchestrator_returns_existing_when_current() {
        let storage = MemoryStorage::new();
        let ns = Arc::new(MemoryNameService::new());

        // Setup a commit
        let commit = Commit {
            id: None,
            t: 1,
            time: None,
            flakes: vec![make_flake(1, "ex:alice", 1, "ex:age", 30, 1)],
            parents: Vec::new(),
            txn: None,
            namespace_delta: HashMap::from([(1, "ex:".to_string())]),
            txn_signature: None,
            commit_signatures: Vec::new(),
            redaction: None,
            txn_meta: Vec::new(),
            graph_delta: HashMap::new(),
            ns_split_mode: None,
            graph_drops: Vec::new(),
            num_big_typing: fluree_db_core::NumBigTyping::Declared,
        };
        let cid = store_commit(&storage, &commit).await;
        fluree_db_nameservice::testing::create_at_name_root(&ns, "test:main")
            .await
            .unwrap();
        ns.publish_commit("test:main", 1, &cid).await.unwrap();

        let config = IndexerConfig::small()
            .with_data_dir(std::env::temp_dir().join("fluree-test-orch-existing"));
        let orchestrator = IndexerOrchestrator::new(
            StorageBackend::Managed(Arc::new(storage.clone())),
            ns.clone(),
            config,
        );

        // First index
        let result1 = orchestrator
            .index_and_publish(&id("test:main"))
            .await
            .unwrap();

        // Second index - should return existing
        let result2 = orchestrator.index_ledger(&id("test:main")).await.unwrap();

        assert_eq!(result1.root_id, result2.root_id);
        assert_eq!(result2.stats.flake_count, 0); // No work done
    }

    #[tokio::test]
    async fn test_orchestrator_ledger_not_found() {
        let storage = MemoryStorage::new();
        let ns = Arc::new(MemoryNameService::new());

        let orchestrator = IndexerOrchestrator::new(
            StorageBackend::Managed(Arc::new(storage)),
            ns.clone(),
            IndexerConfig::small(),
        );

        let result = orchestrator.index_ledger(&id("nonexistent:main")).await;
        assert!(result.is_err());
    }

    // =========================================================================
    // Tests for IndexerHandle and completion tracking
    // =========================================================================

    #[tokio::test]
    async fn test_handle_trigger_returns_completion() {
        let storage = MemoryStorage::new();
        let ns = Arc::new(MemoryNameService::new());
        let (worker, handle) = BackgroundIndexerWorker::new(
            StorageBackend::Managed(Arc::new(storage)),
            ns,
            IndexerConfig::small(),
        );

        // Trigger without starting worker - completion should be pending
        let mut completion = handle.trigger(&id("test:main"), 1).await;

        // Should not be ready yet (worker not running)
        assert!(completion.try_get().is_none());

        // Drop worker to cancel
        drop(worker);
        drop(handle);

        // Now completion should resolve as cancelled
        let outcome = completion.wait().await;
        assert!(matches!(outcome, IndexOutcome::Cancelled));
    }

    /// Dropping a ledger (`cancel`) clears its halt; a maintenance hold on a
    /// ledger that goes on keeps it.
    #[tokio::test]
    async fn cancel_clears_a_halt_and_a_maintenance_hold_keeps_it() {
        let handle = maintenance_test_handle();
        let ledger = id("halted:main");

        handle
            .halt_for_test(&ledger, 1, "commit x: bad value")
            .await;
        let guard = handle.hold_quiesced(&ledger).await.expect("hold");
        drop(guard);
        let status = handle.status(&ledger).await.expect("state is kept");
        assert!(status.halted, "a maintenance hold keeps the halt");

        handle.cancel(&ledger).await;
        let status = handle.status(&ledger).await;
        assert!(status.as_ref().is_none_or(|s| !s.halted), "{status:?}");
        assert!(status.is_none_or(|s| s.last_error.is_none()));
    }

    fn maintenance_test_handle() -> IndexerHandle {
        let (_worker, handle) = BackgroundIndexerWorker::new(
            StorageBackend::Managed(Arc::new(MemoryStorage::new())),
            Arc::new(MemoryNameService::new()),
            IndexerConfig::small(),
        );
        handle
    }

    /// Maintenance is exclusive per ledger. A second acquire is refused rather
    /// than queued, so an admin operation reports the conflict instead of
    /// blocking behind a build of unbounded length.
    #[test]
    fn maintenance_is_exclusive_per_ledger() {
        let handle = maintenance_test_handle();

        let held = handle
            .acquire_maintenance(&id("test:main"))
            .expect("first acquire succeeds");
        assert!(
            handle.acquire_maintenance(&id("test:main")).is_none(),
            "a second acquire on the same ledger is refused"
        );

        drop(held);
        assert!(
            handle.acquire_maintenance(&id("test:main")).is_some(),
            "releasing frees the ledger for the next operation"
        );
    }

    /// The hold is scoped to one ledger — maintenance on one must not stall
    /// indexing for any other.
    #[test]
    fn maintenance_on_one_ledger_leaves_others_free() {
        let handle = maintenance_test_handle();

        let _held = handle
            .acquire_maintenance(&id("test:main"))
            .expect("first acquire succeeds");
        assert!(
            handle.acquire_maintenance(&id("other:main")).is_some(),
            "a different ledger is unaffected"
        );
    }

    /// A build queued while maintenance is held stays pending rather than
    /// starting, and the guard's release wakes the worker so it resumes
    /// without waiting for the next commit.
    #[tokio::test]
    async fn a_held_ledger_defers_rather_than_starts_a_build() {
        let (worker, handle) = BackgroundIndexerWorker::new(
            StorageBackend::Managed(Arc::new(MemoryStorage::new())),
            Arc::new(MemoryNameService::new()),
            IndexerConfig::small(),
        );

        let guard = handle
            .acquire_maintenance(&id("test:main"))
            .expect("acquire succeeds");
        assert!(
            worker.maintenance_held(&id("test:main")),
            "the worker sees the hold and defers admission"
        );

        let _completion = handle.trigger(&id("test:main"), 1).await;
        let status = handle
            .status(&id("test:main"))
            .await
            .expect("ledger is tracked");
        assert_eq!(
            status.phase,
            IndexPhase::Pending,
            "queued work stays pending while the ledger is held"
        );

        let ticks_before = *worker.tick_rx.borrow();
        drop(guard);
        assert!(
            !worker.maintenance_held(&id("test:main")),
            "releasing clears the hold"
        );
        assert_ne!(
            *worker.tick_rx.borrow(),
            ticks_before,
            "releasing wakes the worker so deferred work resumes"
        );
    }

    #[tokio::test]
    async fn test_handle_cancel_resolves_waiters_as_cancelled() {
        let storage = MemoryStorage::new();
        let ns = Arc::new(MemoryNameService::new());
        let (_worker, handle) = BackgroundIndexerWorker::new(
            StorageBackend::Managed(Arc::new(storage)),
            ns,
            IndexerConfig::small(),
        );

        // Trigger and get completion
        let completion = handle.trigger(&id("test:main"), 1).await;

        // Cancel the ledger
        let had_work = handle.cancel(&id("test:main")).await;
        assert!(had_work);

        // Completion should be cancelled
        let outcome = completion.wait().await;
        assert!(matches!(outcome, IndexOutcome::Cancelled));
    }

    #[tokio::test]
    async fn test_handle_cancel_all() {
        let storage = MemoryStorage::new();
        let ns = Arc::new(MemoryNameService::new());
        let (_worker, handle) = BackgroundIndexerWorker::new(
            StorageBackend::Managed(Arc::new(storage)),
            ns,
            IndexerConfig::small(),
        );

        // Trigger multiple ledgers
        let c1 = handle.trigger(&id("test:one"), 1).await;
        let c2 = handle.trigger(&id("test:two"), 2).await;

        // Cancel all
        handle.cancel_all().await;

        // Both should be cancelled
        assert!(matches!(c1.wait().await, IndexOutcome::Cancelled));
        assert!(matches!(c2.wait().await, IndexOutcome::Cancelled));
    }

    #[tokio::test]
    async fn test_handle_status() {
        let storage = MemoryStorage::new();
        let ns = Arc::new(MemoryNameService::new());
        let (_worker, handle) = BackgroundIndexerWorker::new(
            StorageBackend::Managed(Arc::new(storage)),
            ns,
            IndexerConfig::small(),
        );

        // No status for unknown ledger
        assert!(handle.status(&id("unknown")).await.is_none());

        // Trigger a ledger
        let _completion = handle.trigger(&id("test:main"), 5).await;

        // Should have status now
        let status = handle.status(&id("test:main")).await.unwrap();
        assert_eq!(status.phase, IndexPhase::Pending);
        assert_eq!(status.pending_min_t, Some(5));
        assert_eq!(status.waiter_count, 1);
    }

    #[tokio::test]
    async fn test_handle_is_pending() {
        let storage = MemoryStorage::new();
        let ns = Arc::new(MemoryNameService::new());
        let (_worker, handle) = BackgroundIndexerWorker::new(
            StorageBackend::Managed(Arc::new(storage)),
            ns,
            IndexerConfig::small(),
        );

        assert!(!handle.is_pending(&id("test:main")).await);

        let _completion = handle.trigger(&id("test:main"), 1).await;

        assert!(handle.is_pending(&id("test:main")).await);
    }

    #[tokio::test]
    async fn test_handle_pending_ledgers() {
        let storage = MemoryStorage::new();
        let ns = Arc::new(MemoryNameService::new());
        let (_worker, handle) = BackgroundIndexerWorker::new(
            StorageBackend::Managed(Arc::new(storage)),
            ns,
            IndexerConfig::small(),
        );

        assert!(handle.pending_ledgers().await.is_empty());

        let _c1 = handle.trigger(&id("test:one"), 1).await;
        let _c2 = handle.trigger(&id("test:two"), 2).await;

        let pending = handle.pending_ledgers().await;
        assert_eq!(pending.len(), 2);
        assert!(pending.contains(&id("test:one")));
        assert!(pending.contains(&id("test:two")));
    }

    #[tokio::test]
    async fn test_handle_multiple_triggers_coalesce_min_t() {
        let storage = MemoryStorage::new();
        let ns = Arc::new(MemoryNameService::new());
        let (_worker, handle) = BackgroundIndexerWorker::new(
            StorageBackend::Managed(Arc::new(storage)),
            ns,
            IndexerConfig::small(),
        );

        // First trigger with min_t=5
        let _c1 = handle.trigger(&id("test:main"), 5).await;
        // Second trigger with min_t=3 (lower)
        let _c2 = handle.trigger(&id("test:main"), 3).await;

        // Status should show coalesced min_t = 3 (the minimum)
        let status = handle.status(&id("test:main")).await.unwrap();
        assert_eq!(status.pending_min_t, Some(3));
        // Should have 2 waiters
        assert_eq!(status.waiter_count, 2);
    }

    #[tokio::test]
    async fn test_handle_trigger_clears_backoff() {
        let storage = MemoryStorage::new();
        let ns = Arc::new(MemoryNameService::new());
        let (worker, handle) = BackgroundIndexerWorker::new(
            StorageBackend::Managed(Arc::new(storage)),
            ns,
            IndexerConfig::small(),
        );

        // Ensure ledger state exists.
        let _c1 = handle.trigger(&id("test:main"), 1).await;

        // Put it into backoff.
        worker.schedule_retry(&id("test:main"), "boom").await;
        {
            let states = handle.trigger.states.lock().await;
            let state = states.get(&id("test:main")).expect("state exists");
            assert!(state.next_retry_at.is_some());
            assert!(state.retry_count > 0);
        }

        // New trigger should clear backoff.
        let _c2 = handle.trigger(&id("test:main"), 2).await;
        {
            let states = handle.trigger.states.lock().await;
            let state = states.get(&id("test:main")).expect("state exists");
            assert!(state.next_retry_at.is_none());
            assert_eq!(state.retry_count, 0);
        }
    }

    /// A build whose task was cancelled (runtime shutdown) is not a failed
    /// build: no backoff, no `last_error`, waiters resolve `Cancelled`.
    #[tokio::test]
    async fn cancelled_build_does_not_schedule_retry() {
        let storage = MemoryStorage::new();
        let ns = Arc::new(MemoryNameService::new());
        let (worker, handle) = BackgroundIndexerWorker::new(
            StorageBackend::Managed(Arc::new(storage)),
            ns,
            IndexerConfig::small(),
        );
        let completion = handle.trigger(&id("test:main"), 1).await;

        // Shutdown can cancel a ledger that already failed once and is sitting
        // in backoff; without this the assertions below hold vacuously.
        {
            let mut states = handle.trigger.states.lock().await;
            let state = states.get_mut(&id("test:main")).expect("state exists");
            state.last_error = Some("earlier failure".to_string());
            state.next_retry_at = Some(tokio::time::Instant::now() + Duration::from_secs(30));
        }

        worker
            .on_build_error(
                &id("test:main"),
                crate::error::IndexerError::Cancelled("index build task".into()),
                None,
            )
            .await;

        {
            let states = handle.trigger.states.lock().await;
            let state = states.get(&id("test:main")).expect("state exists");
            assert_eq!(state.retry_count, 0);
            assert!(state.next_retry_at.is_none());
            assert!(state.last_error.is_none());
            assert!(state.pending_min_t.is_none());
            assert_eq!(state.phase, IndexPhase::Idle);
        }
        assert!(matches!(completion.wait().await, IndexOutcome::Cancelled));
    }

    /// Counterpart: any other build error still goes through backoff.
    #[tokio::test]
    async fn failed_build_schedules_retry() {
        let storage = MemoryStorage::new();
        let ns = Arc::new(MemoryNameService::new());
        let (worker, handle) = BackgroundIndexerWorker::new(
            StorageBackend::Managed(Arc::new(storage)),
            ns,
            IndexerConfig::small(),
        );
        let _completion = handle.trigger(&id("test:main"), 1).await;

        worker
            .on_build_error(
                &id("test:main"),
                crate::error::IndexerError::StorageWrite("boom".into()),
                None,
            )
            .await;

        let states = handle.trigger.states.lock().await;
        let state = states.get(&id("test:main")).expect("state exists");
        assert_eq!(state.retry_count, 1);
        assert!(state.next_retry_at.is_some());
        assert_eq!(
            state.last_error.as_deref(),
            Some("Storage write error: boom")
        );
        assert_eq!(state.phase, IndexPhase::Pending);
        assert!(state.halted.is_none());
    }

    /// A build that stops on committed data it cannot index halts the ledger:
    /// no backoff is scheduled, waiters resolve `Failed`, and the status
    /// reports the halt. The periodic sweep and implicit triggers leave it
    /// halted; an explicit trigger queues a build.
    #[tokio::test]
    async fn unindexable_build_halts_the_ledger() {
        let storage = MemoryStorage::new();
        let ns = Arc::new(MemoryNameService::new());
        let (worker, handle) = BackgroundIndexerWorker::new(
            StorageBackend::Managed(Arc::new(storage)),
            ns,
            IndexerConfig::small(),
        );
        let ledger = id("test:main");
        let mut completion = handle.trigger(&ledger, 1).await;

        worker
            .on_build_error(
                &ledger,
                crate::error::IndexerError::Unindexable("commit x: bad value".into()),
                None,
            )
            .await;

        // Resolved by the failure itself, not by a later retry.
        let failed = completion.try_get().expect("the waiter is resolved");
        assert!(
            matches!(&failed, IndexOutcome::Failed(msg) if msg.contains("bad value")),
            "{failed:?}"
        );
        let status = handle.status(&ledger).await.expect("halted state is kept");
        assert!(status.halted);
        assert_eq!(status.phase, IndexPhase::Idle);
        assert!(status.pending_min_t.is_none());
        assert_eq!(
            status.last_error.as_deref(),
            Some("Committed data cannot be indexed: commit x: bad value")
        );
        {
            let states = handle.trigger.states.lock().await;
            let state = states.get(&ledger).expect("state exists");
            assert!(state.next_retry_at.is_none());
            assert_eq!(state.retry_count, 0);
            assert!(!state.is_prunable());
        }

        // The periodic stalled-ledger sweep does not restart it.
        assert!(!handle.trigger_if_idle(&ledger, 2).await);
        assert!(handle
            .status(&ledger)
            .await
            .unwrap()
            .pending_min_t
            .is_none());

        // Neither does an implicit trigger: its waiter resolves at once.
        let mut implicit = handle.trigger(&ledger, 2).await;
        assert!(matches!(
            implicit.try_get(),
            Some(IndexOutcome::Failed(msg)) if msg.contains("bad value")
        ));
        let status = handle.status(&ledger).await.unwrap();
        assert!(status.halted);
        assert_eq!(status.phase, IndexPhase::Idle);
        assert!(status.pending_min_t.is_none());

        // An explicit trigger does.
        let _retry = handle.trigger_explicit(&ledger, 2).await;
        let status = handle.status(&ledger).await.unwrap();
        assert!(!status.halted);
        assert_eq!(status.phase, IndexPhase::Pending);
        assert_eq!(status.pending_min_t, Some(2));
    }

    /// A halt holds only while the ledger's index stays where the failed build
    /// found it. Once any process publishes a newer index, the periodic
    /// re-sweep lifts the halt.
    #[tokio::test]
    async fn a_newer_index_lifts_a_halt() {
        let backend = StorageBackend::Managed(Arc::new(MemoryStorage::new()));
        let ns = Arc::new(MemoryNameService::new());
        let ns_dyn: Arc<dyn IndexingNameService> = Arc::clone(&ns) as _;
        ns.create_ledger("moved:main").unwrap();
        ns.publish_commit("moved:main", 2, &test_commit_cid(2))
            .await
            .unwrap();
        let config = IndexerConfig::default().with_catchup_interval(Duration::from_millis(20));
        let (worker, handle) = BackgroundIndexerWorker::new(backend, ns_dyn, config);
        let ledger = id("moved:main");
        let _first = handle.trigger(&ledger, 2).await;
        worker
            .on_build_error(
                &ledger,
                crate::error::IndexerError::Unindexable("commit x: bad value".into()),
                None,
            )
            .await;
        let run_task = tokio::spawn(worker.run());

        // Sweeps while the index has not moved leave the halt in place.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(handle.status(&ledger).await.unwrap().halted);

        let root = ContentId::new(ContentKind::IndexRoot, b"built elsewhere");
        ns.publish_index("moved:main", 1, &root).await.unwrap();
        let lifted = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if handle.status(&ledger).await.is_none_or(|s| !s.halted) {
                    return true;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or(false);
        run_task.abort();
        assert!(lifted, "a newer index must lift the halt");
    }

    /// With the worker running, implicit triggers on a halted ledger start
    /// no build: the start-up sweep and five commit-style triggers leave its
    /// index where it was. One explicit trigger builds it.
    #[tokio::test]
    async fn only_an_explicit_trigger_builds_a_halted_ledger() {
        let storage = MemoryStorage::new();
        let ns = Arc::new(MemoryNameService::new());
        let commit = Commit {
            id: None,
            t: 1,
            time: None,
            flakes: vec![make_flake(1, "ex:alice", 1, "ex:age", 30, 1)],
            parents: Vec::new(),
            txn: None,
            namespace_delta: HashMap::from([(1, "ex:".to_string())]),
            txn_signature: None,
            commit_signatures: Vec::new(),
            redaction: None,
            txn_meta: Vec::new(),
            graph_delta: HashMap::new(),
            ns_split_mode: None,
            graph_drops: Vec::new(),
            num_big_typing: fluree_db_core::NumBigTyping::Declared,
        };
        let cid = store_commit(&storage, &commit).await;
        fluree_db_nameservice::testing::create_at_name_root(&ns, "test:main")
            .await
            .unwrap();
        ns.publish_commit("test:main", 1, &cid).await.unwrap();
        let index_t = || async { ns.lookup("test:main").await.unwrap().unwrap().index_t };

        let config = IndexerConfig::small()
            .with_data_dir(std::env::temp_dir().join("fluree-test-orch-halted-explicit"));
        let (worker, handle) = BackgroundIndexerWorker::new(
            StorageBackend::Managed(Arc::new(storage)),
            Arc::clone(&ns) as Arc<dyn IndexingNameService>,
            config,
        );
        let ledger = id("test:main");
        let _first = handle.trigger(&ledger, 1).await;
        worker
            .on_build_error(
                &ledger,
                crate::error::IndexerError::Unindexable("commit x: bad value".into()),
                None,
            )
            .await;
        let run = tokio::spawn(worker.run());

        for _ in 0..5 {
            let outcome = handle.trigger(&ledger, 1).await.wait().await;
            assert!(matches!(outcome, IndexOutcome::Failed(_)), "{outcome:?}");
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(index_t().await, 0, "no implicit trigger may build");
        assert!(handle.status(&ledger).await.unwrap().halted);

        let outcome = tokio::time::timeout(
            Duration::from_secs(30),
            handle.trigger_explicit(&ledger, 1).await.wait(),
        )
        .await
        .expect("the explicit build finishes");
        assert!(
            matches!(outcome, IndexOutcome::Completed { .. }),
            "{outcome:?}"
        );
        assert_eq!(index_t().await, 1);
        // Idle and halt-free, the entry may already be pruned.
        assert!(handle.status(&ledger).await.is_none_or(|s| !s.halted));
        run.abort();
    }

    /// The build reports the earliest commit carrying retention input to the
    /// observer before publishing, and a refusal there leaves the root
    /// unpublished.
    #[tokio::test]
    async fn a_refused_publish_hook_leaves_the_build_unpublished() {
        struct Refusing(std::sync::Mutex<Vec<Option<i64>>>);
        #[async_trait::async_trait]
        impl BuildObserver for Refusing {
            async fn before_build(
                &self,
                _: &NsRecord,
            ) -> std::result::Result<BuildDirectives, String> {
                Ok(BuildDirectives::default())
            }
            async fn before_publish(
                &self,
                _: &NsRecord,
                built: &IndexResult,
            ) -> std::result::Result<(), String> {
                self.0.lock().unwrap().push(built.retention_input_from_t);
                Err("refused".into())
            }
        }

        let storage = MemoryStorage::new();
        let ns = Arc::new(MemoryNameService::new());
        let commit = |t: i64, parents: Vec<ContentId>, marked: bool| Commit {
            id: None,
            t,
            time: None,
            flakes: vec![make_flake(1, "ex:alice", 1, "ex:age", t, t)],
            parents,
            txn: None,
            namespace_delta: HashMap::from([(1, "ex:".to_string())]),
            txn_signature: None,
            commit_signatures: Vec::new(),
            redaction: None,
            txn_meta: if marked {
                vec![fluree_db_core::TxnMetaEntry::new(
                    fluree_vocab::namespaces::FLUREE_DB,
                    fluree_vocab::db::RETENTION_CONTROL,
                    fluree_db_core::TxnMetaValue::Boolean(true),
                )]
            } else {
                Vec::new()
            },
            graph_delta: HashMap::new(),
            ns_split_mode: None,
            graph_drops: Vec::new(),
            num_big_typing: fluree_db_core::NumBigTyping::Declared,
        };
        let first = store_commit(&storage, &commit(1, Vec::new(), false)).await;
        let second = store_commit(&storage, &commit(2, vec![first], true)).await;
        let third = store_commit(&storage, &commit(3, vec![second.clone()], true)).await;
        fluree_db_nameservice::testing::create_at_name_root(&ns, "test:main")
            .await
            .unwrap();
        ns.publish_commit("test:main", 3, &third).await.unwrap();

        let config = IndexerConfig::small()
            .with_data_dir(std::env::temp_dir().join("fluree-test-orch-publish-hook"));
        let (worker, handle) = BackgroundIndexerWorker::new(
            StorageBackend::Managed(Arc::new(storage)),
            Arc::clone(&ns) as Arc<dyn IndexingNameService>,
            config,
        );
        let observer = Arc::new(Refusing(std::sync::Mutex::default()));
        handle.set_build_observer(observer.clone());
        let ledger = id("test:main");
        let _waiter = handle.trigger(&ledger, 3).await;
        worker.process_ledger(&ledger).await;

        assert_eq!(*observer.0.lock().unwrap(), vec![Some(2)]);
        let record = ns.lookup("test:main").await.unwrap().unwrap();
        assert_eq!(record.index_t, 0, "a refused hook publishes nothing");
        let states = handle.trigger.states.lock().await;
        let state = states.get(&ledger).expect("state exists");
        assert_eq!(state.retry_count, 1);
        assert_eq!(state.last_error.as_deref(), Some("refused"));
    }

    #[tokio::test]
    async fn test_cancel_clears_retry_deadline() {
        // Regression: a ledger put into backoff and then cancelled must not
        // keep a `next_retry_at`. A leftover (past) deadline would wake the
        // worker loop to a tick where the cancelled ledger is filtered out of
        // `ledgers_to_process`, then — being in the past — `sleep_until` would
        // return immediately on every subsequent iteration, hot-spinning the
        // worker.
        let storage = MemoryStorage::new();
        let ns = Arc::new(MemoryNameService::new());
        let (worker, handle) = BackgroundIndexerWorker::new(
            StorageBackend::Managed(Arc::new(storage)),
            ns,
            IndexerConfig::small(),
        );

        let _c1 = handle.trigger(&id("test:main"), 1).await;
        worker.schedule_retry(&id("test:main"), "boom").await;
        {
            let states = handle.trigger.states.lock().await;
            assert!(states
                .get(&id("test:main"))
                .unwrap()
                .next_retry_at
                .is_some());
        }

        // Cancelling must drop the retry deadline and leave the ledger
        // un-processable (so it contributes no wake).
        assert!(handle.cancel(&id("test:main")).await);
        {
            let states = handle.trigger.states.lock().await;
            let state = states.get(&id("test:main")).unwrap();
            assert!(state.next_retry_at.is_none());
            assert!(!state.is_processable());
        }
    }

    #[tokio::test]
    async fn test_retry_deadline_ignores_unprocessable_states() {
        use std::time::Duration;

        // Guards the run-loop deadline computation: only processable states
        // (pending work, not cancelled) may contribute a retry deadline.
        // Mirrors the exact expression used in `run()`.
        let storage = MemoryStorage::new();
        let ns = Arc::new(MemoryNameService::new());
        let (_worker, handle) = BackgroundIndexerWorker::new(
            StorageBackend::Managed(Arc::new(storage)),
            ns,
            IndexerConfig::small(),
        );

        let now = tokio::time::Instant::now();
        let past = now - Duration::from_secs(60);
        let future = now + Duration::from_secs(60);

        {
            let mut states = handle.trigger.states.lock().await;

            // Cancelled with a stale (past) deadline — must be ignored.
            states.insert(
                id("cancelled"),
                LedgerIndexState {
                    pending_min_t: Some(5),
                    cancelled: true,
                    next_retry_at: Some(past),
                    ..Default::default()
                },
            );
            // Idle leftover: no pending work, stale deadline — must be ignored.
            states.insert(
                id("idle"),
                LedgerIndexState {
                    pending_min_t: None,
                    cancelled: false,
                    next_retry_at: Some(past),
                    ..Default::default()
                },
            );
            // Genuinely processable, retry in the future — the only contributor.
            states.insert(
                id("live"),
                LedgerIndexState {
                    pending_min_t: Some(3),
                    cancelled: false,
                    next_retry_at: Some(future),
                    ..Default::default()
                },
            );

            assert!(!states[&id("cancelled")].is_processable());
            assert!(!states[&id("idle")].is_processable());
            assert!(states[&id("live")].is_processable());

            let deadline = states
                .values()
                .filter(|s| s.is_processable())
                .filter_map(|s| s.next_retry_at)
                .min();
            assert_eq!(
                deadline,
                Some(future),
                "only the processable state's future deadline should be selected"
            );
        }
    }

    #[test]
    fn test_normalize_orphaned_inprogress() {
        // Not InProgress → no-op.
        let mut idle = LedgerIndexState::default();
        assert_eq!(idle.normalize_orphaned_inprogress(), None);
        assert_eq!(idle.phase, IndexPhase::Idle);

        // Orphaned InProgress with pending work → demote to Pending so it
        // gets re-dispatched.
        let mut busy_pending = LedgerIndexState {
            phase: IndexPhase::InProgress,
            pending_min_t: Some(7),
            ..Default::default()
        };
        assert_eq!(
            busy_pending.normalize_orphaned_inprogress(),
            Some(IndexPhase::Pending)
        );
        assert_eq!(busy_pending.phase, IndexPhase::Pending);

        // Orphaned InProgress with no pending work → demote to Idle.
        let mut busy_empty = LedgerIndexState {
            phase: IndexPhase::InProgress,
            pending_min_t: None,
            ..Default::default()
        };
        assert_eq!(
            busy_empty.normalize_orphaned_inprogress(),
            Some(IndexPhase::Idle)
        );
        assert_eq!(busy_empty.phase, IndexPhase::Idle);

        // Cancelled InProgress is not processable → Idle.
        let mut busy_cancelled = LedgerIndexState {
            phase: IndexPhase::InProgress,
            pending_min_t: Some(3),
            cancelled: true,
            ..Default::default()
        };
        assert_eq!(
            busy_cancelled.normalize_orphaned_inprogress(),
            Some(IndexPhase::Idle)
        );
    }

    #[test]
    fn test_is_prunable() {
        use std::time::Duration;

        // Fully terminal idle entry → prunable.
        assert!(LedgerIndexState::default().is_prunable());

        // Pending work → keep.
        assert!(!LedgerIndexState {
            phase: IndexPhase::Pending,
            pending_min_t: Some(1),
            ..Default::default()
        }
        .is_prunable());

        // InProgress → keep.
        assert!(!LedgerIndexState {
            phase: IndexPhase::InProgress,
            ..Default::default()
        }
        .is_prunable());

        // Idle but in backoff (deadline set) → keep, so the retry isn't lost.
        let now = tokio::time::Instant::now();
        assert!(!LedgerIndexState {
            phase: IndexPhase::Idle,
            next_retry_at: Some(now + Duration::from_secs(1)),
            ..Default::default()
        }
        .is_prunable());

        // Cancelled flag still set → keep until the run loop clears it.
        assert!(!LedgerIndexState {
            phase: IndexPhase::Idle,
            cancelled: true,
            ..Default::default()
        }
        .is_prunable());
    }

    #[tokio::test]
    async fn test_run_loop_prunes_idle_and_keeps_active() {
        // End-to-end: a fully-idle entry is pruned on a tick while an entry
        // with pending work survives. Drives the real `run()` loop.
        let storage = MemoryStorage::new();
        let ns = Arc::new(MemoryNameService::new());
        let (worker, handle) = BackgroundIndexerWorker::new(
            StorageBackend::Managed(Arc::new(storage)),
            ns,
            IndexerConfig::small(),
        );

        // Seed a prunable idle entry directly.
        {
            let mut states = handle.trigger.states.lock().await;
            states.insert(id("idle:ledger"), LedgerIndexState::default());
        }

        let run_handle = tokio::spawn(worker.run());

        // A trigger for a ledger that does not exist in the (empty) nameservice
        // resolves its waiter as Failed and the entry settles to Idle, while
        // also ticking the loop so the seeded idle entry is pruned.
        let completion = handle.trigger(&id("missing:ledger"), 1).await;
        let _ = completion.wait().await;

        // Give the post-processing prune a moment to run on a subsequent tick.
        handle.trigger(&id("missing:ledger"), 1).await;

        // Poll until the idle entry is pruned (bounded).
        let mut pruned = false;
        for _ in 0..50 {
            {
                let states = handle.trigger.states.lock().await;
                if !states.contains_key(&id("idle:ledger")) {
                    pruned = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(pruned, "fully-idle seeded entry should have been pruned");

        run_handle.abort();
    }

    #[tokio::test]
    async fn test_run_loop_clears_and_prunes_terminal_cancelled_state() {
        // Mirrors the cancel-races-InProgress aftermath: a cancelled build
        // completes, `recalculate_pending_min_t()` sets Idle, but `cancelled`
        // stays true. The run-loop cleanup must clear the flag on this terminal
        // idle entry so `is_prunable()` lets the states map reclaim it.
        let storage = MemoryStorage::new();
        let ns = Arc::new(MemoryNameService::new());
        let (worker, handle) = BackgroundIndexerWorker::new(
            StorageBackend::Managed(Arc::new(storage)),
            ns,
            IndexerConfig::small(),
        );

        {
            let mut states = handle.trigger.states.lock().await;
            states.insert(
                id("cancelled:done"),
                LedgerIndexState {
                    phase: IndexPhase::Idle,
                    cancelled: true,
                    ..Default::default()
                },
            );
        }

        let run_handle = tokio::spawn(worker.run());

        // Tick the loop (a missing ledger settles to Idle and is also pruned).
        let _ = handle.trigger(&id("missing:ledger"), 1).await.wait().await;
        handle.trigger(&id("missing:ledger"), 1).await;

        let mut pruned = false;
        for _ in 0..50 {
            {
                let states = handle.trigger.states.lock().await;
                if !states.contains_key(&id("cancelled:done")) {
                    pruned = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            pruned,
            "terminal cancelled idle entry should have its flag cleared and be pruned"
        );

        run_handle.abort();
    }

    #[tokio::test]
    async fn test_handle_wait_for_idle_immediate_return() {
        let storage = MemoryStorage::new();
        let ns = Arc::new(MemoryNameService::new());
        let (_worker, handle) = BackgroundIndexerWorker::new(
            StorageBackend::Managed(Arc::new(storage)),
            ns,
            IndexerConfig::small(),
        );

        // Should return immediately for unknown ledger
        handle.wait_for_idle(&id("unknown")).await;
    }

    #[tokio::test]
    async fn test_handle_wait_all_idle_immediate_return() {
        let storage = MemoryStorage::new();
        let ns = Arc::new(MemoryNameService::new());
        let (_worker, handle) = BackgroundIndexerWorker::new(
            StorageBackend::Managed(Arc::new(storage)),
            ns,
            IndexerConfig::small(),
        );

        // Should return immediately when nothing pending
        handle.wait_all_idle().await;
    }

    #[tokio::test]
    async fn test_index_completion_debug() {
        let storage = MemoryStorage::new();
        let ns = Arc::new(MemoryNameService::new());
        let (_worker, handle) = BackgroundIndexerWorker::new(
            StorageBackend::Managed(Arc::new(storage)),
            ns,
            IndexerConfig::small(),
        );

        let completion = handle.trigger(&id("test:main"), 1).await;
        // Should not panic
        let debug_str = format!("{completion:?}");
        assert!(debug_str.contains("IndexCompletion"));
    }

    #[tokio::test]
    async fn test_index_outcome_clone() {
        let outcome = IndexOutcome::Completed {
            index_t: 5,
            root_id: None,
            fuel: Some(0.0),
        };
        let cloned = outcome.clone();
        assert!(matches!(cloned, IndexOutcome::Completed { index_t: 5, .. }));

        let failed = IndexOutcome::Failed("error".to_string());
        let cloned_failed = failed.clone();
        assert!(matches!(cloned_failed, IndexOutcome::Failed(_)));

        let cancelled = IndexOutcome::Cancelled;
        let cloned_cancelled = cancelled.clone();
        assert!(matches!(cloned_cancelled, IndexOutcome::Cancelled));
    }

    #[tokio::test]
    async fn test_index_status_snapshot_clone() {
        let snapshot = IndexStatusSnapshot {
            phase: IndexPhase::Pending,
            pending_min_t: Some(5),
            last_index_t: 3,
            last_error: Some("test error".to_string()),
            waiter_count: 2,
            halted: false,
        };
        let cloned = snapshot.clone();
        assert_eq!(cloned.phase, IndexPhase::Pending);
        assert_eq!(cloned.pending_min_t, Some(5));
        assert_eq!(cloned.last_index_t, 3);
        assert_eq!(cloned.last_error, Some("test error".to_string()));
        assert_eq!(cloned.waiter_count, 2);
    }

    // ----------------------------------------------------------------
    // Event-bus subscriber & catch-up sweep
    // ----------------------------------------------------------------

    fn test_commit_cid(seed: u8) -> ContentId {
        ContentId::new(ContentKind::Commit, &[seed])
    }

    #[tokio::test]
    async fn subscriber_translates_commit_published_into_trigger() {
        let backend = StorageBackend::Managed(Arc::new(MemoryStorage::new()));
        let ns: Arc<dyn IndexingNameService> = Arc::new(MemoryNameService::new());
        let (_worker, handle) =
            BackgroundIndexerWorker::new(backend, Arc::clone(&ns), IndexerConfig::default());

        let bus = Arc::new(LedgerEventBus::new(16));
        // Subscribing here rather than inside the task is what `run` does, and
        // it is what makes this test deterministic: the receiver exists before
        // `notify`, so the event is buffered no matter when the task is polled.
        let subscription = bus.subscribe(SubscriptionScope::All);
        let sub_task = tokio::spawn({
            let handle = handle.clone();
            let ns = Arc::clone(&ns);
            async move {
                run_event_subscriber(subscription, handle.trigger.clone(), ns).await;
            }
        });

        bus.notify(NameServiceEvent::LedgerCommitPublished {
            ledger_id: id("test:main"),
            commit_id: test_commit_cid(1),
            commit_t: 5,
        });

        tokio::time::timeout(Duration::from_secs(2), async {
            while !handle.is_pending(&id("test:main")).await {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("subscriber should trigger handle within 2s");

        sub_task.abort();
    }

    /// A worker that does not own catch-up must not sweep — neither at start-up
    /// nor on the timer. Raft is why: every node runs a node-scope worker built
    /// by the api layer, and the leader runs a second, bus-wired one. Two
    /// sweeping workers hold independent `states` maps, so `trigger_if_idle`
    /// cannot see the other's claim and the same ledger is queued and built
    /// twice; on followers, sweeping means initiating builds whose publish
    /// cannot land — `RaftNameService::publish_index` swallows the
    /// `ForwardToLeader` a non-leader gets back as `Ok(())`, so the build pays
    /// its full cost, reports success, and advances no index head.
    ///
    /// The handle must still work: this turns off automatic catch-up, not the
    /// indexer. Admin reindex, post-commit triggers and the max-novelty nudge
    /// all route through `IndexerHandle` and are unaffected.
    #[tokio::test]
    async fn a_worker_that_does_not_own_catchup_never_sweeps() {
        let backend = StorageBackend::Managed(Arc::new(MemoryStorage::new()));
        let ns = Arc::new(MemoryNameService::new());
        let ns_dyn: Arc<dyn IndexingNameService> = Arc::clone(&ns) as _;

        // Behind before the worker starts: a sweeping worker would find this.
        ns.create_ledger("behind:main").unwrap();
        ns.publish_commit("behind:main", 7, &test_commit_cid(7))
            .await
            .unwrap();

        let config = IndexerConfig::default()
            .with_catchup_sweeps(false)
            // Short enough that a periodic sweep would have fired many times
            // over inside the window this test waits.
            .with_catchup_interval(Duration::from_millis(10));
        let (worker, handle) = BackgroundIndexerWorker::new(backend, Arc::clone(&ns_dyn), config);
        let worker_task = tokio::spawn(worker.run());

        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;

        assert!(
            !handle.is_pending(&id("behind:main")).await,
            "a worker that does not own catch-up must not queue a behind ledger"
        );

        // The handle is still live: an explicit request is honoured.
        assert!(
            handle.trigger_if_idle(&id("behind:main"), 7).await,
            "disabling the sweeps must not disable the indexer itself"
        );

        worker_task.abort();
    }

    #[tokio::test]
    async fn catch_up_sweep_triggers_only_behind_ledgers() {
        let backend = StorageBackend::Managed(Arc::new(MemoryStorage::new()));
        let ns = Arc::new(MemoryNameService::new());
        let ns_dyn: Arc<dyn IndexingNameService> = Arc::clone(&ns) as _;
        let (_worker, handle) =
            BackgroundIndexerWorker::new(backend, Arc::clone(&ns_dyn), IndexerConfig::default());

        // Two ledgers exist on the nameservice; only one has novelty
        // (commit_t > index_t). The other has never advanced past its
        // initial state, so the sweep should skip it.
        ns.create_ledger("behind:main").unwrap();
        ns.publish_commit("behind:main", 7, &test_commit_cid(7))
            .await
            .unwrap();
        ns.create_ledger("current:main").unwrap();

        catch_up_sweep(&handle.trigger, ns_dyn.as_ref()).await;

        assert!(
            handle.is_pending(&id("behind:main")).await,
            "behind ledger should be triggered"
        );
        assert!(
            !handle.is_pending(&id("current:main")).await,
            "current ledger should be skipped"
        );
    }

    /// **The deadlock this exists to break.** The catch-up sweep used to run
    /// only from `run_event_subscriber`, which is spawned only when a caller
    /// supplied an event bus — and in this repo only the raft leader task did.
    /// So every embedded and standalone deployment started with no sweep, and a
    /// ledger whose backlog already exceeded `reindex_max_bytes` rejected every
    /// write, published no commit, and therefore never triggered the indexer
    /// that was the only thing able to drain it.
    ///
    /// The property: a worker with NO event bus must still catch up a ledger
    /// that is behind when it starts. `catch_up_sweep_triggers_only_behind_ledgers`
    /// covers the sweep as a function; nothing asserted that `run()` calls it,
    /// which is exactly where the bug lived.
    ///
    /// Observed in production: ledgers at commit_t 597 / index_t 251 with no
    /// index build ever attempted across a fresh process, freezing 13
    /// materialize source tables behind them.
    #[tokio::test]
    async fn run_sweeps_behind_ledgers_without_an_event_bus() {
        let backend = StorageBackend::Managed(Arc::new(MemoryStorage::new()));
        let ns = Arc::new(MemoryNameService::new());
        let ns_dyn: Arc<dyn IndexingNameService> = Arc::clone(&ns) as _;

        // Both ledgers exist before the worker starts, so the sweep is the only
        // thing that can find them: no commit is published afterwards, and
        // there is no bus to carry an event even if one were.
        ns.create_ledger("behind:main").unwrap();
        ns.publish_commit("behind:main", 7, &test_commit_cid(7))
            .await
            .unwrap();
        ns.create_ledger("current:main").unwrap();

        let (worker, handle) =
            BackgroundIndexerWorker::new(backend, Arc::clone(&ns_dyn), IndexerConfig::default());
        assert!(
            worker.event_bus.is_none(),
            "this test is only meaningful without a bus — that is the deployment shape that wedged"
        );
        let run_task = tokio::spawn(worker.run());

        let triggered = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if handle.is_pending(&id("behind:main")).await {
                    return true;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap_or(false);

        // Read this before aborting: `current:main` is caught up, so the sweep
        // must leave it alone. Asserting it against a ledger that exists (rather
        // than one absent from the nameservice) is what makes the assertion able
        // to fail at all.
        let current_pending = handle.is_pending(&id("current:main")).await;
        run_task.abort();

        assert!(
            triggered,
            "a ledger behind at startup must be swept even with no event bus; \
             without this the only escape is a manual reindex"
        );
        assert!(!current_pending, "a caught-up ledger must not be triggered");
    }

    fn ns_record(name: &str, commit_t: i64, index_t: i64, retracted: bool) -> NsRecord {
        let mut record = NsRecord::new(format!("{name}:main").as_str());
        record.commit_t = commit_t;
        record.index_t = index_t;
        record.retracted = retracted;
        record
    }

    /// The predicate that makes a *periodic* sweep affordable. Sweeping on
    /// "behind" alone would re-index every actively-committing ledger once per
    /// interval, because `process_ledger` has no byte gate.
    #[test]
    fn stalled_ledgers_wants_frozen_ledgers_only() {
        let records = vec![
            ns_record("frozen", 100, 40, false),
            ns_record("advancing", 100, 40, false),
            ns_record("firstsight", 100, 40, false),
            ns_record("current", 100, 100, false),
            ns_record("retracted", 100, 40, true),
        ];
        let last_seen = HashMap::from([
            (id("frozen:main"), 100),
            // Committed since the previous sweep: the post-commit trigger owns it.
            (id("advancing:main"), 90),
            (id("current:main"), 100),
            (id("retracted:main"), 100),
        ]);

        let stalled = stalled_ledgers(&records, &last_seen);

        assert_eq!(
            stalled,
            vec![(id("frozen:main"), 100)],
            "only a behind ledger whose commit_t has not moved since the previous \
             sweep is stalled; an advancing one, a caught-up one, a retracted one, \
             and one seen for the first time are all left alone"
        );
    }

    #[test]
    fn stalled_ledgers_queues_the_most_behind_first() {
        let records = vec![
            ns_record("small", 100, 95, false),
            ns_record("huge", 100, 10, false),
            ns_record("mid", 100, 60, false),
        ];
        let last_seen = HashMap::from([
            (id("small:main"), 100),
            (id("huge:main"), 100),
            (id("mid:main"), 100),
        ]);

        let ids: Vec<LedgerId> = stalled_ledgers(&records, &last_seen)
            .into_iter()
            .map(|(id, _)| id)
            .collect();

        assert_eq!(
            ids,
            vec!["huge:main", "mid:main", "small:main"],
            "the ledger most likely to be blocking writes goes first"
        );
    }

    /// `trigger` clears `cancelled` and zeroes the retry backoff, which is right
    /// for an explicit request and wrong for one a timer made: on a timer it
    /// would resurrect work an operator cancelled, and reset a failing build's
    /// backoff every interval.
    #[tokio::test]
    async fn trigger_if_idle_yields_to_everything_that_already_owns_the_ledger() {
        let backend = StorageBackend::Managed(Arc::new(MemoryStorage::new()));
        let ns: Arc<dyn IndexingNameService> = Arc::new(MemoryNameService::new());
        let (_worker, handle) =
            BackgroundIndexerWorker::new(backend, Arc::clone(&ns), IndexerConfig::default());

        assert!(
            handle.trigger.trigger_if_idle(&id("fresh:main"), 5).await,
            "an untracked ledger is idle, so the sweep may queue it"
        );
        assert!(
            !handle.trigger.trigger_if_idle(&id("fresh:main"), 5).await,
            "already pending — the sweep must not re-queue it"
        );

        // Cancelled work stays cancelled.
        let _ = handle.trigger(&id("cancelled:main"), 5).await;
        handle.cancel(&id("cancelled:main")).await;
        assert!(
            !handle
                .trigger
                .trigger_if_idle(&id("cancelled:main"), 5)
                .await,
            "a deliberately cancelled ledger must not be resurrected on a timer"
        );

        // A maintenance hold means a reindex is writing index artifacts; a build
        // started underneath it would race those writes.
        let _guard = handle
            .trigger
            .acquire_maintenance(&id("held:main"))
            .expect("nothing else holds it");
        assert!(
            !handle.trigger.trigger_if_idle(&id("held:main"), 5).await,
            "a ledger held for maintenance must be left alone"
        );
    }

    /// The residual the start-up sweep cannot cover: a ledger that falls behind
    /// *after* the worker starts and then stops receiving the commits that would
    /// trigger it. It is created after `run()` is spawned, so the start-up sweep
    /// cannot be what finds it, and no event bus is wired, so nothing can carry
    /// a commit event either — only the timer can.
    #[tokio::test]
    async fn periodic_sweep_finds_a_ledger_that_stalls_after_startup() {
        let backend = StorageBackend::Managed(Arc::new(MemoryStorage::new()));
        let ns = Arc::new(MemoryNameService::new());
        let ns_dyn: Arc<dyn IndexingNameService> = Arc::clone(&ns) as _;
        let config = IndexerConfig::default().with_catchup_interval(Duration::from_millis(20));
        let (worker, handle) = BackgroundIndexerWorker::new(backend, Arc::clone(&ns_dyn), config);
        let run_task = tokio::spawn(worker.run());

        // Let the start-up sweep run and find nothing.
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert!(
            !handle.is_pending(&id("late:main")).await,
            "the ledger does not exist yet"
        );

        ns.create_ledger("late:main").unwrap();
        ns.publish_commit("late:main", 11, &test_commit_cid(11))
            .await
            .unwrap();

        // Two ticks minimum: the first records `commit_t`, the second sees it
        // unchanged and calls it stalled.
        let triggered = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if handle.is_pending(&id("late:main")).await {
                    return true;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or(false);
        run_task.abort();

        assert!(
            triggered,
            "a ledger that stalls after start-up must be picked up by the periodic \
             re-sweep; otherwise the only escape is a restart or a manual reindex"
        );
    }

    /// Housekeeping runs on the ticks of the worker that owns catch-up, and
    /// never on one that does not: that is what keeps it to one node.
    #[tokio::test]
    async fn catchup_ticks_run_the_installed_housekeeping() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct Count(AtomicUsize);
        #[async_trait::async_trait]
        impl Housekeeping for Count {
            async fn tick(&self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }

        /// Ticks counted once `want` arrive, or when `within` runs out: a
        /// loaded runner can take far longer than the interval per tick.
        async fn ticks(owns_catchup: bool, want: usize, within: Duration) -> usize {
            let backend = StorageBackend::Managed(Arc::new(MemoryStorage::new()));
            let ns: Arc<dyn IndexingNameService> = Arc::new(MemoryNameService::new());
            let config = IndexerConfig::default()
                .with_catchup_interval(Duration::from_millis(10))
                .with_catchup_sweeps(owns_catchup);
            let (worker, handle) = BackgroundIndexerWorker::new(backend, ns, config);
            let count = Arc::new(Count(AtomicUsize::new(0)));
            let run_task = tokio::spawn(worker.run());
            handle.set_housekeeping(count.clone());
            let deadline = tokio::time::Instant::now() + within;
            while count.0.load(Ordering::SeqCst) < want && tokio::time::Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            run_task.abort();
            count.0.load(Ordering::SeqCst)
        }

        assert!(
            ticks(true, 2, Duration::from_secs(30)).await >= 2,
            "the catch-up owner runs it each tick"
        );
        assert_eq!(
            ticks(false, 1, Duration::from_millis(200)).await,
            0,
            "no other worker runs it"
        );
    }

    #[tokio::test]
    async fn trigger_if_idle_does_not_reset_the_retry_backoff() {
        let backend = StorageBackend::Managed(Arc::new(MemoryStorage::new()));
        let ns: Arc<dyn IndexingNameService> = Arc::new(MemoryNameService::new());
        let (worker, handle) =
            BackgroundIndexerWorker::new(backend, Arc::clone(&ns), IndexerConfig::default());

        {
            let mut states = worker.states.lock().await;
            let state = states.entry(id("failing:main")).or_default();
            state.retry_count = 4;
            state.next_retry_at = Some(tokio::time::Instant::now() + Duration::from_secs(30));
            state.pending_min_t = Some(9);
            state.phase = IndexPhase::Pending;
        }

        assert!(
            !handle.trigger.trigger_if_idle(&id("failing:main"), 9).await,
            "a ledger with pending work is not idle"
        );

        let states = worker.states.lock().await;
        let state = states.get(&id("failing:main")).expect("state kept");
        assert_eq!(
            state.retry_count, 4,
            "the sweep must not reset backoff — on a timer that is a hot retry loop"
        );
        assert!(
            state.next_retry_at.is_some(),
            "the retry deadline must stand"
        );
    }

    #[tokio::test]
    async fn subscriber_aborts_when_run_aborts() {
        // Smoke test for the AbortOnDrop guard: after aborting the
        // outer task, the subscriber's spawn handle should not be
        // alive forever, even though its broadcast receiver is.
        let backend = StorageBackend::Managed(Arc::new(MemoryStorage::new()));
        let ns: Arc<dyn IndexingNameService> = Arc::new(MemoryNameService::new());
        let (worker, _handle) =
            BackgroundIndexerWorker::new(backend, Arc::clone(&ns), IndexerConfig::default());
        let bus = Arc::new(LedgerEventBus::new(16));
        let worker = worker.with_event_bus(Arc::clone(&bus));

        let run_task = tokio::spawn(worker.run());

        for _ in 0..5 {
            tokio::task::yield_now().await;
        }
        run_task.abort();

        // Emitting after abort must not panic and the subscriber must
        // be gone (no observable side effect). We just check the run
        // task aborted cleanly without lingering joins.
        bus.notify(NameServiceEvent::LedgerCommitPublished {
            ledger_id: id("test:main"),
            commit_id: test_commit_cid(1),
            commit_t: 1,
        });
        let join = tokio::time::timeout(Duration::from_secs(2), run_task)
            .await
            .expect("run task should resolve after abort");
        assert!(join.is_err() || join.is_ok(), "join returned");
    }

    /// Dropping the last external [`IndexerHandle`] must fire the
    /// worker's shutdown signal; the run loop exits gracefully and
    /// any registered waiters resolve. Before the fix, the worker
    /// held a clone of `IndexerHandle` internally so the watch
    /// `Sender` count never dropped to zero and the loop ran forever.
    #[tokio::test]
    async fn dropping_last_handle_shuts_down_worker() {
        let backend = StorageBackend::Managed(Arc::new(MemoryStorage::new()));
        let ns: Arc<dyn IndexingNameService> = Arc::new(MemoryNameService::new());
        let (worker, handle) =
            BackgroundIndexerWorker::new(backend, Arc::clone(&ns), IndexerConfig::default());

        let run_task = tokio::spawn(worker.run());

        // Give the worker a moment to subscribe + park on the select.
        for _ in 0..5 {
            tokio::task::yield_now().await;
        }

        // Drop the only external handle. The Arc<ShutdownTrigger>
        // refcount falls to zero, ShutdownTrigger::drop fires the
        // oneshot, the worker's select arm wakes and breaks out.
        drop(handle);

        let join = tokio::time::timeout(Duration::from_millis(500), run_task)
            .await
            .expect("worker did not shut down after the last handle was dropped");
        join.expect("worker run() panicked");
    }

    /// A waiter registered on the handle just before shutdown must
    /// resolve to [`IndexOutcome::Cancelled`] — not hang forever.
    #[tokio::test]
    async fn shutdown_resolves_pending_waiters() {
        let backend = StorageBackend::Managed(Arc::new(MemoryStorage::new()));
        // Empty nameservice: trigger creates a pending state but no
        // commit ever lands, so the waiter would otherwise sit on its
        // oneshot indefinitely.
        let ns: Arc<dyn IndexingNameService> = Arc::new(MemoryNameService::new());
        let (worker, handle) =
            BackgroundIndexerWorker::new(backend, Arc::clone(&ns), IndexerConfig::default());

        let run_task = tokio::spawn(worker.run());

        // Register a waiter for a min_t that will never be reached.
        let completion = handle.trigger(&id("never-published:main"), 10).await;

        // Drop the last handle to signal shutdown.
        drop(handle);

        // Waiter must resolve (with Cancelled) within the shutdown
        // window, not hang forever.
        let outcome = tokio::time::timeout(Duration::from_millis(500), completion.wait())
            .await
            .expect("waiter did not resolve after shutdown");
        assert!(matches!(outcome, IndexOutcome::Cancelled));

        // And the run task itself should exit cleanly.
        let join = tokio::time::timeout(Duration::from_millis(500), run_task)
            .await
            .expect("worker did not shut down");
        join.expect("worker run() panicked");
    }
}

// =============================================================================
// Tests for embedded-orchestrator feature
// =============================================================================

#[cfg(all(test, feature = "embedded-orchestrator"))]
mod embedded_tests {
    use super::*;
    use fluree_db_core::{
        ContentAddressedWrite, ContentId, ContentKind, Flake, FlakeValue, LedgerSnapshot,
        MemoryStorage, Sid,
    };
    use fluree_db_ledger::LedgerState;
    use fluree_db_nameservice::memory::MemoryNameService;
    use fluree_db_nameservice::testing::CurrentFence;
    use fluree_db_novelty::{Commit, Novelty};
    use std::collections::HashMap;

    fn make_flake(s_code: u16, s_name: &str, p_code: u16, p_name: &str, val: i64, t: i64) -> Flake {
        Flake::new(
            Sid::new(s_code, s_name),
            Sid::new(p_code, p_name),
            FlakeValue::Long(val),
            Sid::new(2, "xsd:long"),
            t,
            true,
            None,
        )
    }

    fn make_large_flake(t: i64, size_hint: usize) -> Flake {
        let big_value = "x".repeat(size_hint);
        Flake::new(
            Sid::new(1, "ex:entity"),
            Sid::new(1, "ex:data"),
            FlakeValue::String(big_value),
            Sid::new(2, "xsd:string"),
            t,
            true,
            None,
        )
    }

    async fn store_commit(storage: &MemoryStorage, commit: &Commit) -> ContentId {
        use fluree_db_core::commit::codec::envelope::{encode_envelope_fields, CodecEnvelope};
        use fluree_db_core::commit::codec::format::{
            self, CommitFooter, CommitHeader, FOOTER_LEN, HEADER_LEN,
        };
        use fluree_db_core::commit::codec::op_codec::{encode_op, CommitDicts};

        let mut dicts = CommitDicts::new();
        let mut ops_buf = Vec::new();
        for f in &commit.flakes {
            encode_op(f, &mut dicts, &mut ops_buf).unwrap();
        }

        let envelope = CodecEnvelope {
            t: commit.t,
            parents: commit.parents.clone(),
            namespace_delta: commit
                .namespace_delta
                .iter()
                .map(|(k, v)| (*k, v.clone()))
                .collect::<HashMap<_, _>>(),
            txn: commit.txn.clone(),
            time: commit.time.clone(),
            txn_signature: None,
            txn_meta: Vec::new(),
            graph_delta: HashMap::new(),
            ns_split_mode: None,
            graph_drops: Vec::new(),
        };
        let mut envelope_bytes = Vec::new();
        encode_envelope_fields(&envelope, &mut envelope_bytes).unwrap();

        let dict_bytes: Vec<Vec<u8>> = vec![
            dicts.graph.serialize(),
            dicts.subject.serialize(),
            dicts.predicate.serialize(),
            dicts.datatype.serialize(),
            dicts.object_ref.serialize(),
        ];

        let ops_section_len = ops_buf.len() as u32;
        let envelope_len = envelope_bytes.len() as u32;
        let dict_start = HEADER_LEN + envelope_bytes.len() + ops_buf.len();
        let mut dict_locations = [format::DictLocation::default(); 5];
        let mut offset = dict_start as u64;
        for (i, d) in dict_bytes.iter().enumerate() {
            dict_locations[i] = format::DictLocation {
                offset,
                len: d.len() as u32,
            };
            offset += d.len() as u64;
        }

        let footer = CommitFooter {
            dicts: dict_locations,
            ops_section_len,
        };
        let header = CommitHeader {
            version: format::VERSION,
            flags: 0,
            t: commit.t,
            op_count: commit.flakes.len() as u32,
            envelope_len,
            sig_block_len: 0,
        };

        // V4: no embedded hash
        let total_len = HEADER_LEN
            + envelope_bytes.len()
            + ops_buf.len()
            + dict_bytes.iter().map(std::vec::Vec::len).sum::<usize>()
            + FOOTER_LEN;
        let mut blob = vec![0u8; total_len];

        let mut pos = 0;
        header.write_to(&mut blob[pos..]);
        pos += HEADER_LEN;
        blob[pos..pos + envelope_bytes.len()].copy_from_slice(&envelope_bytes);
        pos += envelope_bytes.len();
        blob[pos..pos + ops_buf.len()].copy_from_slice(&ops_buf);
        pos += ops_buf.len();
        for d in &dict_bytes {
            blob[pos..pos + d.len()].copy_from_slice(d);
            pos += d.len();
        }
        footer.write_to(&mut blob[pos..]);

        // Write via content_write_bytes (CID = SHA-256 of full blob)
        storage
            .content_write_bytes(
                ContentKind::Commit,
                &fluree_db_core::StorageNamespace::parse_legacy("test:main").unwrap(),
                &blob,
            )
            .await
            .unwrap();

        ContentId::new(ContentKind::Commit, &blob)
    }

    #[tokio::test]
    async fn test_maybe_refresh_below_threshold_returns_not_attempted() {
        let storage = MemoryStorage::new();
        let db = LedgerSnapshot::genesis("test:main");
        let novelty = Novelty::new(0);
        let ledger = LedgerState::new(db, novelty);

        let ns = MemoryNameService::new();
        let index_config = IndexConfig {
            reindex_min_bytes: 100_000,
            reindex_max_bytes: 1_000_000_000,
        }; // High threshold
        let indexer_config = IndexerConfig::small();

        let (returned_ledger, result) =
            maybe_refresh_after_commit(&storage, &ns, ledger, &index_config, indexer_config, 1)
                .await;

        // Should not have attempted since threshold not met (default is high)
        assert!(!result.attempted);
        assert!(!result.refreshed);
        assert!(!result.published);
        assert!(!result.applied);
        assert!(result.refresh.is_none());
        assert!(result.error.is_none());
        assert_eq!(returned_ledger.t(), 0);
    }

    #[tokio::test]
    async fn test_maybe_refresh_empty_novelty_returns_not_attempted() {
        let storage = MemoryStorage::new();
        let db = LedgerSnapshot::genesis("test:main");
        let novelty = Novelty::new(0); // empty
        let ledger = LedgerState::new(db, novelty);

        let ns = MemoryNameService::new();
        // Low threshold, but novelty is empty so the early-return should trigger
        let index_config = IndexConfig {
            reindex_min_bytes: 1,
            reindex_max_bytes: 10000,
        };
        let indexer_config = IndexerConfig::small();

        let (_returned_ledger, result) =
            maybe_refresh_after_commit(&storage, &ns, ledger, &index_config, indexer_config, 0)
                .await;

        assert!(!result.attempted);
    }

    #[tokio::test]
    async fn test_maybe_refresh_above_threshold_attempts_refresh() {
        let storage = MemoryStorage::new();
        let ns = MemoryNameService::new();

        // Store a commit-v2 blob
        let commit = Commit {
            id: None,
            t: 1,
            time: None,
            flakes: vec![make_flake(1, "ex:alice", 1, "ex:age", 30, 1)],
            parents: Vec::new(),
            txn: None,
            namespace_delta: HashMap::from([(1, "ex:".to_string())]),
            txn_signature: None,
            commit_signatures: Vec::new(),
            redaction: None,
            txn_meta: Vec::new(),
            graph_delta: HashMap::new(),
            ns_split_mode: None,
            graph_drops: Vec::new(),
            num_big_typing: fluree_db_core::NumBigTyping::Declared,
        };
        let cid = store_commit(&storage, &commit).await;
        fluree_db_nameservice::testing::create_at_name_root(&ns, "test:main")
            .await
            .unwrap();
        ns.publish_commit("test:main", 1, &cid).await.unwrap();

        // Create a LedgerState with enough novelty to trigger threshold
        let db = LedgerSnapshot::genesis("test:main");
        let mut novelty = Novelty::new(0);
        let large_flake = make_large_flake(2, 2000);
        novelty
            .apply_commit(vec![large_flake], 2, &HashMap::new())
            .unwrap();
        let ledger = LedgerState::new(db, novelty);

        let index_config = IndexConfig {
            reindex_min_bytes: 100,
            reindex_max_bytes: 10000,
        };
        let indexer_config = IndexerConfig::small()
            .with_data_dir(std::env::temp_dir().join("fluree-test-emb-refresh"));

        let (_returned_ledger, result) =
            maybe_refresh_after_commit(&storage, &ns, ledger, &index_config, indexer_config, 2)
                .await;

        assert!(result.attempted, "expected attempted");
        assert!(
            result.refreshed,
            "expected refreshed, error: {:?}",
            result.error
        );
        assert!(result.refresh.is_some(), "expected refresh result");
        assert!(result.published, "expected published");
    }

    #[tokio::test]
    async fn test_require_refresh_success_path() {
        let storage = MemoryStorage::new();
        let ns = MemoryNameService::new();

        // Store a commit-v2 blob
        let commit = Commit {
            id: None,
            t: 1,
            time: None,
            flakes: vec![make_flake(1, "ex:alice", 1, "ex:age", 30, 1)],
            parents: Vec::new(),
            txn: None,
            namespace_delta: HashMap::from([(1, "ex:".to_string())]),
            txn_signature: None,
            commit_signatures: Vec::new(),
            redaction: None,
            txn_meta: Vec::new(),
            graph_delta: HashMap::new(),
            ns_split_mode: None,
            graph_drops: Vec::new(),
            num_big_typing: fluree_db_core::NumBigTyping::Declared,
        };
        let cid = store_commit(&storage, &commit).await;
        fluree_db_nameservice::testing::create_at_name_root(&ns, "test:main")
            .await
            .unwrap();
        ns.publish_commit("test:main", 1, &cid).await.unwrap();

        let db = LedgerSnapshot::genesis("test:main");
        let mut novelty = Novelty::new(0);
        let flake = make_flake(1, "ex:bob", 1, "ex:age", 25, 2);
        novelty
            .apply_commit(vec![flake], 2, &HashMap::new())
            .unwrap();
        let ledger = LedgerState::new(db, novelty);

        let indexer_config = IndexerConfig::small()
            .with_data_dir(std::env::temp_dir().join("fluree-test-emb-require"));

        let result = require_refresh_before_commit(&storage, &ns, ledger, indexer_config, 2).await;

        // Phase 4.3-4.5 is complete: apply_index now succeeds with v2 roots.
        let updated_ledger = result.expect("require_refresh should succeed");
        assert!(
            updated_ledger.t() > 0,
            "ledger should have advanced past genesis"
        );
    }

    #[tokio::test]
    async fn test_require_refresh_no_commits_returns_error() {
        let storage = MemoryStorage::new();
        let db = LedgerSnapshot::genesis("test:main");
        let novelty = Novelty::new(0);
        let ledger = LedgerState::new(db, novelty);

        let ns = MemoryNameService::new();
        let indexer_config = IndexerConfig::small();

        // Ledger not in nameservice → should return LedgerNotFound
        let result = require_refresh_before_commit(&storage, &ns, ledger, indexer_config, 0).await;

        assert!(result.is_err());
    }
}
