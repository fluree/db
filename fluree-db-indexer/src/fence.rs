//! Keeps index builds and collector releases on one ledger from overlapping
//! across processes.
//!
//! A collector pass releases blobs no retained root references. A build can
//! produce a blob byte-identical to one of them (see
//! `gc::collector::retained_refs`), and if the release lands after its upload,
//! the root it publishes names a blob that is gone. Inside one worker the
//! [`ReleaseWindow`](crate::ReleaseWindow) rules that out. When several
//! workers share one storage, as the members of a Raft cluster do, an
//! [`IndexFence`] does the same across them, through one arbiter:
//!
//! - A build takes a [`BuildTicket`] before it starts, and publishes with it.
//!   No ticket is issued while a window is open on the ledger.
//! - A window — a collector's release, or maintenance such as a sweep — opens
//!   only once no ticketed build is outstanding, unless its holder chose not
//!   to wait, and moves the ledger's generation on.
//! - The arbiter refuses a publish whose ticket predates the generation, or
//!   arrives while a window is open. That build is discarded and rebuilt.
//! - A window is a lease: its holder renews it, and stops releasing once it
//!   can no longer confirm it ([`HeldWindow::held`]). An arbiter that takes
//!   over from another issues no ticket until any lease the previous one
//!   granted has run out.
//!
//! Windows and tickets are keyed by ledger **name**: dictionary blobs are
//! shared by every branch of a ledger.

use async_trait::async_trait;
use fluree_db_core::ContentId;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::Instant;

/// How long a window stays open past its holder's last confirmation.
pub const DEFAULT_LEASE_TTL: Duration = Duration::from_secs(10);

/// How long a ticket counts as a build in flight. A window that waits for
/// builds stops waiting for one older than this; if that build publishes
/// later, its ticket is refused.
pub const DEFAULT_BUILD_BOUND: Duration = Duration::from_secs(300);

/// Permission for one build of a branch of a ledger, from the arbiter.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BuildTicket {
    /// The arbiter's term when it issued the ticket.
    pub term: u64,
    /// The ledger's generation when it issued the ticket.
    pub generation: u64,
    pub id: u64,
}

/// A window the arbiter granted.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WindowLease {
    pub term: u64,
    pub id: u64,
}

/// What a window is for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WindowKind {
    /// A collector's release. Refused while maintenance holds the ledger.
    Release,
    /// An operation that writes or deletes index artifacts outside a build,
    /// such as a sweep or a reindex. Waits for release windows to close.
    Maintenance,
}

#[derive(Debug, thiserror::Error)]
pub enum FenceError {
    /// The arbiter could not be reached or could not confirm it arbitrates.
    #[error("index fence unavailable: {0}")]
    Unavailable(String),
    /// The arbiter refused a publish: a window opened since the build's
    /// ticket was issued, or the ticket is from an earlier term.
    #[error("index publish refused: {0}")]
    Refused(String),
    /// The publish reached the nameservice and failed there.
    #[error("{0}")]
    Publish(fluree_db_nameservice::NameServiceError),
}

/// Cross-process exclusion between builds and releases. See the module docs.
#[async_trait]
pub trait IndexFence: Send + Sync + std::fmt::Debug {
    /// A ticket for a build of a branch of `ledger_name` starting now, or
    /// `None` while a window is open on the ledger.
    async fn begin_build(&self, ledger_name: &str) -> Result<Option<BuildTicket>, FenceError>;

    /// A ticketed build that will not publish. Best effort: an unreported
    /// ticket only delays windows until [`DEFAULT_BUILD_BOUND`].
    async fn end_build(&self, ledger_name: &str, ticket: BuildTicket);

    /// Publish a ticketed build's index head, presenting `basis` as the
    /// build loaded the branch.
    async fn publish_index(
        &self,
        ticket: BuildTicket,
        ledger_id: &str,
        basis: fluree_db_nameservice::WriteBasis,
        index_t: i64,
        index_id: &ContentId,
    ) -> Result<(), FenceError>;

    /// Open a window on `ledger_name`, waiting up to `wait` for builds in
    /// flight (and, for maintenance, release windows) to finish. `None` when
    /// it could not open in that time, or a release meets maintenance.
    async fn open_window(
        &self,
        ledger_name: &str,
        kind: WindowKind,
        wait: Duration,
    ) -> Result<Option<(WindowLease, Duration)>, FenceError>;

    /// Extend a window by its lease time from now. `false` once it is gone.
    async fn renew_window(&self, ledger_name: &str, lease: WindowLease)
        -> Result<bool, FenceError>;

    async fn close_window(&self, ledger_name: &str, lease: WindowLease);

    /// Admit a ticketed build that publishes some other way than
    /// [`publish_index`](Self::publish_index), such as a reasoning index's
    /// generation. Hold the permit until that publish has applied: windows
    /// wait for it. Refused as `publish_index` would refuse.
    async fn admit_publish(
        &self,
        ledger_name: &str,
        ticket: BuildTicket,
    ) -> Result<PublishPermit, FenceError>;
}

/// An admitted publish in progress; see [`IndexFence::admit_publish`].
pub struct PublishPermit(#[allow(dead_code)] OwnedPublishGuard);

impl std::fmt::Debug for PublishPermit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PublishPermit").finish_non_exhaustive()
    }
}

// =============================================================================
// Holder side
// =============================================================================

struct HeldState {
    fence: Arc<dyn IndexFence>,
    ledger_name: String,
    lease: WindowLease,
    /// Past this, the holder may no longer act under the window.
    deadline: Mutex<Instant>,
    lost: AtomicBool,
}

impl HeldState {
    fn held(&self) -> bool {
        if self.lost.load(Ordering::Acquire) {
            return false;
        }
        let in_time = self
            .deadline
            .lock()
            .map(|d| Instant::now() < *d)
            .unwrap_or(false);
        if !in_time {
            self.lost.store(true, Ordering::Release);
        }
        in_time
    }
}

/// The time a holder keeps back from its lease, for a delete it issues just
/// before the deadline to land before the arbiter's copy expires.
fn safety_margin(ttl: Duration) -> Duration {
    ttl / 4
}

/// A window this process holds, renewed in the background until dropped.
pub struct HeldWindow {
    state: Arc<HeldState>,
    renewer: tokio::task::JoinHandle<()>,
}

impl std::fmt::Debug for HeldWindow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HeldWindow")
            .field("ledger_name", &self.state.ledger_name)
            .field("lease", &self.state.lease)
            .finish()
    }
}

impl HeldWindow {
    /// Open a window and keep it renewed. `None` when the arbiter refused or
    /// could not be reached: the caller acts as if the ledger were busy.
    pub async fn open(
        fence: &Arc<dyn IndexFence>,
        ledger_name: &str,
        kind: WindowKind,
        wait: Duration,
    ) -> Option<Self> {
        // Measured before the request, so the holder's deadline falls no later
        // than the arbiter's.
        let asked = Instant::now();
        let (lease, ttl) = match fence.open_window(ledger_name, kind, wait).await {
            Ok(Some(granted)) => granted,
            Ok(None) => return None,
            Err(e) => {
                tracing::debug!(ledger_name, error = %e, "index fence window not granted");
                return None;
            }
        };
        let state = Arc::new(HeldState {
            fence: Arc::clone(fence),
            ledger_name: ledger_name.to_string(),
            lease,
            deadline: Mutex::new(asked + ttl - safety_margin(ttl)),
            lost: AtomicBool::new(false),
        });
        let renewer = tokio::spawn(renew_until_lost(Arc::clone(&state), ttl));
        Some(Self { state, renewer })
    }

    /// Whether the holder may still act under the window. Once `false`, it
    /// stays `false`.
    pub fn held(&self) -> bool {
        self.state.held()
    }
}

async fn renew_until_lost(state: Arc<HeldState>, ttl: Duration) {
    loop {
        tokio::time::sleep(ttl / 3).await;
        if state.lost.load(Ordering::Acquire) {
            return;
        }
        let asked = Instant::now();
        match state
            .fence
            .renew_window(&state.ledger_name, state.lease)
            .await
        {
            Ok(true) => {
                if let Ok(mut deadline) = state.deadline.lock() {
                    *deadline = asked + ttl - safety_margin(ttl);
                }
            }
            outcome => {
                tracing::warn!(
                    ledger_name = %state.ledger_name,
                    outcome = ?outcome.map_err(|e| e.to_string()),
                    "index fence window could not be renewed; stopping under it"
                );
                state.lost.store(true, Ordering::Release);
                return;
            }
        }
    }
}

impl Drop for HeldWindow {
    fn drop(&mut self) {
        self.renewer.abort();
        self.state.lost.store(true, Ordering::Release);
        let state = Arc::clone(&self.state);
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                state
                    .fence
                    .close_window(&state.ledger_name, state.lease)
                    .await;
            });
        }
    }
}

/// A content store whose releases stop once `window` is no longer held: a
/// release refused this way reports as failed, which the collector already
/// treats as "leave it for a later pass".
#[derive(Debug)]
pub struct GatedStore<'a> {
    inner: &'a dyn fluree_db_core::ContentStore,
    window: &'a HeldWindow,
}

impl<'a> GatedStore<'a> {
    pub fn new(inner: &'a dyn fluree_db_core::ContentStore, window: &'a HeldWindow) -> Self {
        Self { inner, window }
    }

    fn lapsed() -> fluree_db_core::Error {
        fluree_db_core::Error::io(
            "the index fence window lapsed; leaving the release for a later pass".to_string(),
        )
    }
}

#[async_trait]
impl fluree_db_core::ContentStore for GatedStore<'_> {
    async fn has(&self, id: &ContentId) -> fluree_db_core::Result<bool> {
        self.inner.has(id).await
    }

    async fn get(&self, id: &ContentId) -> fluree_db_core::Result<fluree_db_core::ContentBytes> {
        self.inner.get(id).await
    }

    async fn put(
        &self,
        kind: fluree_db_core::ContentKind,
        bytes: &[u8],
    ) -> fluree_db_core::Result<ContentId> {
        self.inner.put(kind, bytes).await
    }

    async fn put_with_id(&self, id: &ContentId, bytes: &[u8]) -> fluree_db_core::Result<()> {
        self.inner.put_with_id(id, bytes).await
    }

    async fn put_hashed(
        &self,
        alg: fluree_db_core::HashAlgorithm,
        kind: fluree_db_core::ContentKind,
        bytes: &[u8],
    ) -> fluree_db_core::Result<ContentId> {
        self.inner.put_hashed(alg, kind, bytes).await
    }

    async fn put_minted(&self, id: &ContentId, bytes: &[u8]) -> fluree_db_core::Result<()> {
        self.inner.put_minted(id, bytes).await
    }

    fn blob_pinner(&self) -> Option<fluree_db_core::storage::pins::BlobPinner> {
        self.inner.blob_pinner()
    }

    fn intents_loaded(&self) -> Option<u64> {
        self.inner.intents_loaded()
    }

    fn get_local(
        &self,
        id: &ContentId,
    ) -> fluree_db_core::Result<Option<fluree_db_core::ContentBytes>> {
        self.inner.get_local(id)
    }

    fn get_local_ranged(
        &self,
        id: &ContentId,
    ) -> fluree_db_core::Result<Option<Arc<dyn fluree_db_core::storage::RangeSource>>> {
        self.inner.get_local_ranged(id)
    }

    fn miss_register(&self) -> Option<&fluree_db_core::storage::residency::MissRegister> {
        self.inner.miss_register()
    }

    fn query_guard(&self) -> Option<fluree_db_core::storage::residency::InFlightGuard> {
        self.inner.query_guard()
    }

    async fn release(&self, id: &ContentId) -> fluree_db_core::Result<()> {
        if !self.window.held() {
            return Err(Self::lapsed());
        }
        self.inner.release(id).await
    }

    async fn release_many(&self, ids: &[ContentId]) -> Vec<(ContentId, fluree_db_core::Error)> {
        if !self.window.held() {
            return ids.iter().map(|id| (id.clone(), Self::lapsed())).collect();
        }
        self.inner.release_many(ids).await
    }

    async fn get_range(
        &self,
        id: &ContentId,
        range: std::ops::Range<u64>,
    ) -> fluree_db_core::Result<Vec<u8>> {
        self.inner.get_range(id, range).await
    }

    async fn prefetch(&self, id: &ContentId) -> fluree_db_core::Result<()> {
        self.inner.prefetch(id).await
    }

    fn keep_local(&self, id: &ContentId, bytes: &[u8]) {
        self.inner.keep_local(id, bytes);
    }

    fn supports_ranged_reads(&self) -> bool {
        self.inner.supports_ranged_reads()
    }

    fn costly_local_reads(&self) -> bool {
        self.inner.costly_local_reads()
    }

    async fn sync(&self) -> fluree_db_core::Result<()> {
        self.inner.sync().await
    }
}

// =============================================================================
// Arbiter
// =============================================================================

#[derive(Default)]
struct LedgerFence {
    generation: u64,
    windows: HashMap<u64, (WindowKind, Instant)>,
    /// Outstanding tickets, by id, with when each was issued.
    builds: HashMap<u64, Instant>,
    /// Ticketed publishes being proposed.
    publishing: usize,
    /// Windows waiting for builds to finish. No ticket is issued meanwhile,
    /// so a busy ledger cannot keep a window waiting forever.
    waiting: usize,
}

impl LedgerFence {
    fn purge(&mut self, now: Instant, build_bound: Duration) {
        self.windows.retain(|_, (_, expires)| *expires > now);
        self.builds.retain(|_, issued| *issued + build_bound > now);
    }

    fn has(&self, kind: WindowKind) -> bool {
        self.windows.values().any(|(k, _)| *k == kind)
    }
}

struct ArbiterState {
    term: u64,
    /// No ticket before this: a lease the previous term granted may still run.
    tickets_from: Instant,
    next_id: u64,
    ledgers: HashMap<String, LedgerFence>,
}

/// The arbitration an [`IndexFence`] defers to, for one arbiter at a time.
///
/// Every call names the caller's `term`. A new term discards what an earlier
/// one recorded: its tickets are refused, and none is issued until the lease
/// time has passed, by which any window an earlier term granted has expired.
/// Term 1 has no predecessor, so it issues tickets at once.
pub struct FenceArbiter {
    ttl: Duration,
    build_bound: Duration,
    state: Mutex<ArbiterState>,
    changed: Notify,
}

impl std::fmt::Debug for FenceArbiter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FenceArbiter")
            .field("ttl", &self.ttl)
            .finish_non_exhaustive()
    }
}

impl Default for FenceArbiter {
    fn default() -> Self {
        Self::new(DEFAULT_LEASE_TTL, DEFAULT_BUILD_BOUND)
    }
}

/// A ticketed publish being proposed. Windows wait for it to drop.
pub struct PublishGuard<'a> {
    arbiter: &'a FenceArbiter,
    ledger_name: String,
}

impl Drop for PublishGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut state) = self.arbiter.state.lock() {
            if let Some(ledger) = state.ledgers.get_mut(&self.ledger_name) {
                ledger.publishing = ledger.publishing.saturating_sub(1);
            }
        }
        self.arbiter.changed.notify_waiters();
    }
}

/// [`PublishGuard`] holding its arbiter.
pub struct OwnedPublishGuard {
    arbiter: Arc<FenceArbiter>,
    ledger_name: String,
}

impl Drop for OwnedPublishGuard {
    fn drop(&mut self) {
        if let Ok(mut state) = self.arbiter.state.lock() {
            if let Some(ledger) = state.ledgers.get_mut(&self.ledger_name) {
                ledger.publishing = ledger.publishing.saturating_sub(1);
            }
        }
        self.arbiter.changed.notify_waiters();
    }
}

struct WaitingGuard<'a> {
    arbiter: &'a FenceArbiter,
    ledger_name: String,
    term: u64,
}

impl Drop for WaitingGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut state) = self.arbiter.state.lock() {
            if state.term == self.term {
                if let Some(ledger) = state.ledgers.get_mut(&self.ledger_name) {
                    ledger.waiting = ledger.waiting.saturating_sub(1);
                }
            }
        }
        self.arbiter.changed.notify_waiters();
    }
}

/// How often a waiting window re-reads the clock for tickets that aged out.
const WAIT_POLL: Duration = Duration::from_millis(200);

impl FenceArbiter {
    pub fn new(ttl: Duration, build_bound: Duration) -> Self {
        Self {
            ttl,
            build_bound,
            state: Mutex::new(ArbiterState {
                term: 0,
                tickets_from: Instant::now(),
                next_id: 0,
                ledgers: HashMap::new(),
            }),
            changed: Notify::new(),
        }
    }

    pub fn ttl(&self) -> Duration {
        self.ttl
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, ArbiterState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn enter_term(&self, state: &mut ArbiterState, term: u64, now: Instant) {
        if state.term != term {
            state.term = term;
            state.tickets_from = if term <= 1 { now } else { now + self.ttl };
            state.ledgers.clear();
        }
    }

    pub fn begin_build(&self, term: u64, ledger_name: &str) -> Option<BuildTicket> {
        let now = Instant::now();
        let mut state = self.lock();
        self.enter_term(&mut state, term, now);
        if now < state.tickets_from {
            return None;
        }
        state.next_id += 1;
        let id = state.next_id;
        let ledger = state.ledgers.entry(ledger_name.to_string()).or_default();
        ledger.purge(now, self.build_bound);
        if !ledger.windows.is_empty() || ledger.waiting > 0 {
            return None;
        }
        ledger.builds.insert(id, now);
        Some(BuildTicket {
            term,
            generation: ledger.generation,
            id,
        })
    }

    pub fn end_build(&self, term: u64, ledger_name: &str, ticket: BuildTicket) {
        {
            let mut state = self.lock();
            if state.term != term || ticket.term != term {
                return;
            }
            if let Some(ledger) = state.ledgers.get_mut(ledger_name) {
                ledger.builds.remove(&ticket.id);
            }
        }
        self.changed.notify_waiters();
    }

    /// Admit a ticketed publish, or say why not. Hold the guard until the
    /// publish has applied.
    pub fn begin_publish(
        &self,
        term: u64,
        ledger_name: &str,
        ticket: BuildTicket,
    ) -> Result<PublishGuard<'_>, String> {
        self.admit(term, ledger_name, ticket)?;
        Ok(PublishGuard {
            arbiter: self,
            ledger_name: ledger_name.to_string(),
        })
    }

    /// [`Self::begin_publish`], for a guard that outlives the borrow.
    pub fn begin_publish_owned(
        self: &Arc<Self>,
        term: u64,
        ledger_name: &str,
        ticket: BuildTicket,
    ) -> Result<PublishPermit, String> {
        self.admit(term, ledger_name, ticket)?;
        Ok(PublishPermit(OwnedPublishGuard {
            arbiter: Arc::clone(self),
            ledger_name: ledger_name.to_string(),
        }))
    }

    fn admit(&self, term: u64, ledger_name: &str, ticket: BuildTicket) -> Result<(), String> {
        let now = Instant::now();
        let mut state = self.lock();
        self.enter_term(&mut state, term, now);
        if ticket.term != term {
            return Err(format!(
                "the build's ticket is from term {}, and the arbiter is in term {term}",
                ticket.term
            ));
        }
        let ledger = state.ledgers.entry(ledger_name.to_string()).or_default();
        ledger.purge(now, self.build_bound);
        ledger.builds.remove(&ticket.id);
        if !ledger.windows.is_empty() {
            return Err(format!("a window is open on {ledger_name}"));
        }
        if ledger.generation != ticket.generation {
            return Err(format!(
                "a window opened on {ledger_name} since the build began"
            ));
        }
        ledger.publishing += 1;
        Ok(())
    }

    /// Open a window whose holder confirmed, at `confirmed_at`, that this
    /// arbiter arbitrates for `term`.
    pub async fn open_window(
        &self,
        term: u64,
        ledger_name: &str,
        kind: WindowKind,
        wait: Duration,
        confirmed_at: Instant,
    ) -> Option<WindowLease> {
        let give_up_at = Instant::now() + wait;
        let mut waiting: Option<WaitingGuard<'_>> = None;
        loop {
            let changed = self.changed.notified();
            {
                let now = Instant::now();
                let mut state = self.lock();
                self.enter_term(&mut state, term, now);
                if state.term != term {
                    return None;
                }
                let ttl = self.ttl;
                let next_id = state.next_id + 1;
                let ledger = state.ledgers.entry(ledger_name.to_string()).or_default();
                ledger.purge(now, self.build_bound);
                if kind == WindowKind::Release && ledger.has(WindowKind::Maintenance) {
                    return None;
                }
                let blocked = !ledger.builds.is_empty()
                    || ledger.publishing > 0
                    || (kind == WindowKind::Maintenance && ledger.has(WindowKind::Release));
                if !blocked {
                    ledger.generation += 1;
                    ledger.windows.insert(next_id, (kind, confirmed_at + ttl));
                    state.next_id = next_id;
                    return Some(WindowLease { term, id: next_id });
                }
                if now >= give_up_at {
                    return None;
                }
                if waiting.is_none() {
                    ledger.waiting += 1;
                    waiting = Some(WaitingGuard {
                        arbiter: self,
                        ledger_name: ledger_name.to_string(),
                        term,
                    });
                }
            }
            let remaining = give_up_at.saturating_duration_since(Instant::now());
            let _ = tokio::time::timeout(remaining.min(WAIT_POLL), changed).await;
        }
    }

    pub fn renew_window(
        &self,
        term: u64,
        ledger_name: &str,
        lease: WindowLease,
        confirmed_at: Instant,
    ) -> bool {
        let now = Instant::now();
        let mut state = self.lock();
        if state.term != term || lease.term != term {
            return false;
        }
        let ttl = self.ttl;
        let Some(ledger) = state.ledgers.get_mut(ledger_name) else {
            return false;
        };
        match ledger.windows.get_mut(&lease.id) {
            Some((_, expires)) if *expires > now => {
                *expires = confirmed_at + ttl;
                true
            }
            _ => false,
        }
    }

    pub fn close_window(&self, term: u64, ledger_name: &str, lease: WindowLease) {
        {
            let mut state = self.lock();
            if state.term != term || lease.term != term {
                return;
            }
            if let Some(ledger) = state.ledgers.get_mut(ledger_name) {
                ledger.windows.remove(&lease.id);
            }
        }
        self.changed.notify_waiters();
    }
}

// =============================================================================
// In-process fence
// =============================================================================

/// An [`IndexFence`] for workers in one process that share a storage: the
/// arbiter is local, and its term never changes.
pub struct LocalIndexFence {
    arbiter: Arc<FenceArbiter>,
    publisher: Arc<dyn fluree_db_nameservice::IndexPublisher>,
}

impl std::fmt::Debug for LocalIndexFence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalIndexFence").finish_non_exhaustive()
    }
}

impl LocalIndexFence {
    const TERM: u64 = 1;

    pub fn new(publisher: Arc<dyn fluree_db_nameservice::IndexPublisher>) -> Self {
        Self::with_arbiter(publisher, FenceArbiter::default())
    }

    pub fn with_arbiter(
        publisher: Arc<dyn fluree_db_nameservice::IndexPublisher>,
        arbiter: FenceArbiter,
    ) -> Self {
        Self {
            arbiter: Arc::new(arbiter),
            publisher,
        }
    }
}

#[async_trait]
impl IndexFence for LocalIndexFence {
    async fn begin_build(&self, ledger_name: &str) -> Result<Option<BuildTicket>, FenceError> {
        Ok(self.arbiter.begin_build(Self::TERM, ledger_name))
    }

    async fn end_build(&self, ledger_name: &str, ticket: BuildTicket) {
        self.arbiter.end_build(Self::TERM, ledger_name, ticket);
    }

    async fn publish_index(
        &self,
        ticket: BuildTicket,
        ledger_id: &str,
        basis: fluree_db_nameservice::WriteBasis,
        index_t: i64,
        index_id: &ContentId,
    ) -> Result<(), FenceError> {
        let ledger_name = fluree_db_core::ledger_id::split_ledger_id(ledger_id)
            .map(|(name, _)| name)
            .unwrap_or_else(|_| ledger_id.to_string());
        let _guard = self
            .arbiter
            .begin_publish(Self::TERM, &ledger_name, ticket)
            .map_err(FenceError::Refused)?;
        self.publisher
            .publish_index_fenced(ledger_id, basis, index_t, index_id)
            .await
            .map_err(FenceError::Publish)
    }

    async fn open_window(
        &self,
        ledger_name: &str,
        kind: WindowKind,
        wait: Duration,
    ) -> Result<Option<(WindowLease, Duration)>, FenceError> {
        Ok(self
            .arbiter
            .open_window(Self::TERM, ledger_name, kind, wait, Instant::now())
            .await
            .map(|lease| (lease, self.arbiter.ttl())))
    }

    async fn renew_window(
        &self,
        ledger_name: &str,
        lease: WindowLease,
    ) -> Result<bool, FenceError> {
        Ok(self
            .arbiter
            .renew_window(Self::TERM, ledger_name, lease, Instant::now()))
    }

    async fn close_window(&self, ledger_name: &str, lease: WindowLease) {
        self.arbiter.close_window(Self::TERM, ledger_name, lease);
    }

    async fn admit_publish(
        &self,
        ledger_name: &str,
        ticket: BuildTicket,
    ) -> Result<PublishPermit, FenceError> {
        self.arbiter
            .begin_publish_owned(Self::TERM, ledger_name, ticket)
            .map_err(FenceError::Refused)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const L: &str = "db";

    fn arbiter() -> FenceArbiter {
        FenceArbiter::new(Duration::from_secs(10), Duration::from_secs(300))
    }

    #[tokio::test]
    async fn a_window_refuses_the_publish_of_a_build_ticketed_before_it() {
        let a = arbiter();
        let ticket = a.begin_build(1, L).expect("no window");
        a.end_build(1, L, ticket);
        let lease = a
            .open_window(1, L, WindowKind::Release, Duration::ZERO, Instant::now())
            .await
            .expect("no build in flight");
        assert!(
            a.begin_build(1, L).is_none(),
            "no ticket while the window is open"
        );
        a.close_window(1, L, lease);
        assert!(
            a.begin_publish(1, L, ticket).is_err(),
            "the window moved the generation past the ticket"
        );
        let fresh = a.begin_build(1, L).expect("window closed");
        assert!(a.begin_publish(1, L, fresh).is_ok());
    }

    #[tokio::test]
    async fn a_window_that_will_not_wait_gives_up_on_a_build_in_flight() {
        let a = arbiter();
        let ticket = a.begin_build(1, L).expect("no window");
        assert!(a
            .open_window(1, L, WindowKind::Release, Duration::ZERO, Instant::now())
            .await
            .is_none());
        assert!(a.begin_publish(1, L, ticket).is_ok(), "nothing opened");
        assert!(
            a.begin_build(1, "other").is_some(),
            "another ledger is not held"
        );
    }

    #[tokio::test]
    async fn a_waiting_window_opens_once_the_build_publishes_and_holds_new_builds_off() {
        let a = Arc::new(arbiter());
        let ticket = a.begin_build(1, L).expect("no window");
        let waiter = {
            let a = Arc::clone(&a);
            tokio::spawn(async move {
                a.open_window(
                    1,
                    L,
                    WindowKind::Release,
                    Duration::from_secs(5),
                    Instant::now(),
                )
                .await
            })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            a.begin_build(1, L).is_none(),
            "a waiting window holds new builds off"
        );
        drop(a.begin_publish(1, L, ticket).expect("no window opened yet"));
        let lease = waiter.await.unwrap().expect("the build finished");
        a.close_window(1, L, lease);
    }

    #[tokio::test]
    async fn maintenance_refuses_releases_and_waits_for_them() {
        let a = arbiter();
        let release = a
            .open_window(1, L, WindowKind::Release, Duration::ZERO, Instant::now())
            .await
            .unwrap();
        assert!(a
            .open_window(
                1,
                L,
                WindowKind::Maintenance,
                Duration::ZERO,
                Instant::now()
            )
            .await
            .is_none());
        a.close_window(1, L, release);
        let maintenance = a
            .open_window(
                1,
                L,
                WindowKind::Maintenance,
                Duration::ZERO,
                Instant::now(),
            )
            .await
            .unwrap();
        assert!(a
            .open_window(
                1,
                L,
                WindowKind::Release,
                Duration::from_secs(1),
                Instant::now()
            )
            .await
            .is_none());
        a.close_window(1, L, maintenance);
    }

    #[tokio::test(start_paused = true)]
    async fn a_new_term_refuses_old_tickets_and_issues_none_until_old_leases_expire() {
        let a = arbiter();
        let old = a.begin_build(2, L).is_none();
        assert!(old, "term 2 waits out term 1's leases");
        tokio::time::advance(Duration::from_secs(11)).await;
        let ticket = a.begin_build(2, L).expect("leases expired");
        assert!(a.begin_build(3, L).is_none(), "term 3 waits too");
        assert!(a.begin_publish(3, L, ticket).is_err(), "a term-2 ticket");
    }

    #[tokio::test(start_paused = true)]
    async fn an_expired_window_no_longer_holds_builds_off_or_renews() {
        let a = arbiter();
        let lease = a
            .open_window(1, L, WindowKind::Release, Duration::ZERO, Instant::now())
            .await
            .unwrap();
        tokio::time::advance(Duration::from_secs(5)).await;
        assert!(a.renew_window(1, L, lease, Instant::now()));
        tokio::time::advance(Duration::from_secs(9)).await;
        assert!(
            a.begin_build(1, L).is_none(),
            "renewed past the first expiry"
        );
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(!a.renew_window(1, L, lease, Instant::now()));
        assert!(a.begin_build(1, L).is_some());
    }
}
