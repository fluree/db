//! Attaching a `Fluree` engine to a bootstrapped Raft node.
//!
//! [`RaftIntegration::bootstrap`] gives you the consensus half: the
//! Raft handle, the replicated nameservice, the channels. This module
//! is the other half — wiring an engine to it and starting the
//! per-node tasks — packaged so a process embedding the engine does
//! the same thing `fluree-db-server` does, rather than re-deriving it
//! from the server's source.
//!
//! ## The write seam
//!
//! The engine handle does not know a committer exists: `fluree-db-api`
//! sits below this crate and cannot name the [`Committer`] trait. So
//! `Fluree::transact()` on a Raft-mode engine still writes *locally*,
//! bypassing the queue. Every write the host performs must go through
//! [`EmbeddedRaftNode::committer`] instead. This is the one thing an
//! embedder has to get right; everything else here is wiring.
//!
//! ## What runs where
//!
//! - **Every node**: the worker supervisor (branches are assigned by
//!   rendezvous hash, so a follower routinely stages commits and writes
//!   their blobs to the shared store, ferrying only the head advance to
//!   the leader) and the release task (followers see the same applies
//!   as the leader, so envelope reclamation runs everywhere).
//! - **Leader only**: the idempotency evictor, the liveness monitor, and
//!   whatever the host adds through
//!   [`EmbeddedRaftConfig::extra_leader_tasks`] — the background indexer
//!   lives there, because this crate does not depend on
//!   `fluree-db-indexer`. Omit it and nothing indexes, anywhere.
//!
//! ## Shutdown order is load-bearing
//!
//! [`EmbeddedRaftNode::shutdown`] stops things in a fixed order:
//! workers, then leader tasks, then the Raft core, then the release
//! drain. Workers go first because their final publishes touch the same
//! shared state the leader-only tasks read. The core stops before the
//! release drain because a live core keeps applying entries, and an
//! apply that lands after the drain pushes releases into a closed
//! channel — a leak with no path to GC.

use crate::raft::commit_worker::{
    PublishingChannel, QueueOutcomePublisher, StagingContext, WorkerSupervisor,
};
use crate::raft::contact::PeerContact;
use crate::raft::eviction_scheduler::EvictionScheduler;
use crate::raft::integration::{
    spawn_leader_watcher, spawn_worker_supervisor, CancellableTaskHandle, RaftIntegration,
};
use crate::raft::liveness_monitor::{LivenessConfig, LivenessMonitor};
use crate::raft::queued_transactor::QueuedTransactor;
use crate::raft::state_machine::RefKey;
use crate::{CachingCommitter, SubmittingCommitter};
use fluree_db_api::{Fluree, IndexConfig};
use fluree_db_core::ContentId;
use fluree_db_nameservice::CommitPublisher;
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// Bound on how long a wedged Raft core may hold up the rest of
/// teardown — specifically the release drain it is ordered before.
pub const SHUTDOWN_GRACE: Duration = Duration::from_secs(10);

/// Bound on handing this member's branches over as it stops. Past it the
/// others take them over as they would a dead member's.
const HAND_OVER_GRACE: Duration = Duration::from_secs(2);

/// Leader-only tasks the host contributes, spawned on each leadership
/// gain and abort-and-awaited on loss. The background indexer goes
/// here.
pub type LeaderTaskFactory = Box<dyn Fn() -> Vec<JoinHandle<()>> + Send + Sync + 'static>;

/// What [`EmbeddedRaftNode::attach`] needs beyond the integration and
/// the engine.
pub struct EmbeddedRaftConfig {
    /// Thresholds the commit workers stage against. Must match the
    /// engine's — take them from
    /// [`Fluree::default_index_config`] rather than constructing
    /// independently, or staging backpressure and novelty backpressure
    /// drift apart.
    pub index_config: IndexConfig,
    pub liveness: LivenessConfig,
    /// See [`LeaderTaskFactory`]. Defaults to none, which means
    /// **nothing indexes**.
    pub extra_leader_tasks: Option<LeaderTaskFactory>,
    /// Waiter probe interval and retry-attempt count for queued
    /// submissions (`None` = the transactor's defaults, 8 s × 3). A
    /// probe that finds the entry still queued keeps waiting without
    /// spending an attempt, so these bound leader-transition recovery,
    /// not commit latency — see `QueuedTransactor`.
    pub submit_wait: Option<(Duration, usize)>,
    /// Ceiling on total time a submission may stay parked on a live
    /// queue entry (`None` = the transactor's default, 10 minutes)
    /// before its outcome is reported unknown.
    pub submit_max_wait: Option<Duration>,
}

impl EmbeddedRaftConfig {
    /// Thresholds from the engine, default liveness, no extra tasks.
    pub fn for_engine(fluree: &Fluree) -> Self {
        Self {
            index_config: fluree.default_index_config(),
            liveness: LivenessConfig::default(),
            extra_leader_tasks: None,
            submit_wait: None,
            submit_max_wait: None,
        }
    }

    /// Override the queued transactor's probe interval and attempt
    /// count — see [`Self::submit_wait`].
    pub fn with_submit_wait(mut self, timeout: Duration, max_retries: usize) -> Self {
        self.submit_wait = Some((timeout, max_retries));
        self
    }

    /// Override the ceiling on total parked time — see
    /// [`Self::submit_max_wait`].
    pub fn with_submit_max_wait(mut self, max_wait: Duration) -> Self {
        self.submit_max_wait = Some(max_wait);
        self
    }

    pub fn with_liveness(mut self, liveness: LivenessConfig) -> Self {
        self.liveness = liveness;
        self
    }

    pub fn with_leader_tasks(
        mut self,
        factory: impl Fn() -> Vec<JoinHandle<()>> + Send + Sync + 'static,
    ) -> Self {
        self.extra_leader_tasks = Some(Box::new(factory));
        self
    }
}

/// A Raft node with an engine attached and its tasks running.
pub struct EmbeddedRaftNode {
    pub integration: Arc<RaftIntegration>,
    /// The write seam. Route every write here, never through the
    /// engine handle — see the module docs.
    pub committer: Arc<dyn SubmittingCommitter>,
    worker_supervisor: CancellableTaskHandle,
    peer_contact: (JoinHandle<()>, CancellationToken),
    liveness_watcher: CancellableTaskHandle,
    leader_watcher: CancellableTaskHandle,
    release_task: Option<(JoinHandle<()>, CancellationToken)>,
    erasure_installer: (JoinHandle<()>, CancellationToken),
    collect_loader: Option<(JoinHandle<()>, CancellationToken)>,
}

impl EmbeddedRaftNode {
    /// Wire `fluree` to `integration` and start the per-node tasks.
    ///
    /// `fluree` must have been built with
    /// `FlureeBuilder::with_event_bus(integration.event_bus.clone())`
    /// and `build_client_with_nameservice(NameServiceMode::ReadWrite(
    /// integration.nameservice()))` — one bus, one nameservice — or
    /// the engine's subscribers and the adapter's events are on
    /// different channels and followers never hear about applies.
    ///
    /// On file storage, also build with
    /// `FlureeBuilder::with_storage_wal_owner(<node id>)`, as
    /// `fluree-db-server` does with `node-{id}`. Each node then journals
    /// the shared payload store under a log of its own, which flushes a
    /// payload before its reference is proposed, and takes no lock on the
    /// store. Without it the engine locks the store, and a second node on
    /// it is refused with `ApiError::StorageInUse`.
    /// For this member to index the branches it owns, build it with
    /// indexing configured and
    /// `FlureeBuilder::with_index_fence(integration.index_fence())`, and give
    /// any other indexer worker in the process the same fence: it keeps
    /// every member's builds and collector releases on a ledger apart.
    pub async fn attach(
        integration: Arc<RaftIntegration>,
        fluree: Arc<Fluree>,
        config: EmbeddedRaftConfig,
    ) -> Self {
        // The adapter reports commit-head advances into the engine's
        // ledger cache synchronously during apply — the lossless path
        // that keeps a cache hit from serving a head the replicated
        // state has moved past. The bus is the lossy reconciler on top.
        if let Some(manager) = fluree.ledger_manager() {
            integration.attach_ledger_manager(Arc::clone(manager));
        }
        if let Some(store) = fluree.backend().admin_storage_cloned() {
            integration.attach_store(store);
        }
        // Its garbage is collected through the cluster, by its leader: set
        // before releases replayed at startup reach the release task, which
        // then deletes nothing.
        fluree.set_collector(integration.nameservice() as _);

        // `QueuedTransactor` routes all five `Committer` methods
        // through `EnqueueCommand` plus the per-process waiter and
        // staged-receipt maps; `CachingCommitter` on top dedupes keyed
        // retries before the queue propose.
        let mut queued = QueuedTransactor::new(
            Arc::clone(&integration.raft),
            Arc::clone(&fluree),
            Arc::clone(&integration.waiter_map),
            integration.shared_state.clone(),
        );
        if let Some((timeout, max_retries)) = config.submit_wait {
            queued = queued
                .with_wait_timeout(timeout)
                .with_max_retries(max_retries);
        }
        if let Some(max_wait) = config.submit_max_wait {
            queued = queued.with_max_wait(max_wait);
        }
        let committer: Arc<dyn SubmittingCommitter> = Arc::new(CachingCommitter::wrapping(queued));

        let release_task = integration
            .take_release_receiver()
            .await
            .map(|rx| spawn_release_task(Arc::clone(&fluree), rx));

        let nameservice = integration.nameservice();
        // A cluster writes and admits SHA2-256 only: another hash needs
        // every member, present and future, to read it, which membership
        // does not yet record or enforce.
        if fluree.configured_content_hash() != fluree_db_core::HashAlgorithm::Sha2_256 {
            tracing::warn!(
                configured = %fluree.configured_content_hash(),
                "cluster nodes mint SHA2-256 content IDs; the configured content hash is not used"
            );
        }
        fluree.set_content_hash_readers_confirmed(false);
        // Historical reads confirm this replica's removal journal is
        // current, and that it has installed the erasures it has applied.
        fluree.set_retention_replicas(Arc::new(
            crate::raft::nameservice::read_index::RaftReplicaSync(Arc::clone(&nameservice)),
        ));
        // This member's publications of erasures activate through the
        // cluster.
        fluree.set_erasure_activator(Arc::clone(&nameservice) as _);
        // As leader it has steps proved on other members; as a member it
        // proves those its leader hands it.
        fluree.set_proving_members(Arc::clone(&nameservice) as _);
        nameservice.prove_with(&fluree);
        let erasure_installer = {
            let cancel = CancellationToken::new();
            let task = tokio::spawn(crate::raft::erasure::run_installer(
                Arc::clone(&integration.erasure),
                integration.shared_state.clone(),
                Arc::new(EngineInstall(Arc::clone(&fluree))),
                Arc::clone(&nameservice),
                cancel.clone(),
            ));
            (task, cancel)
        };
        // This member's writes check what the cluster's collection
        // condemned, sparing through the leader.
        let collect_loader = fluree.condemned().map(|condemned| {
            condemned.activate(Arc::clone(&nameservice) as _);
            nameservice.checks_writes_from_now();
            let cancel = CancellationToken::new();
            let task = tokio::spawn(crate::raft::collect::run_loader(
                Arc::clone(&fluree),
                condemned,
                integration.shared_state.clone(),
                cancel.clone(),
            ));
            (task, cancel)
        });
        let commits: Arc<dyn CommitPublisher> = Arc::clone(&nameservice) as _;
        // Same Arc upcast again so a follower-owned worker can ferry a
        // deterministic poison to the leader rather than spin on
        // `client_write` returning `ForwardToLeader`.
        let outcomes: Arc<dyn QueueOutcomePublisher> = Arc::clone(&nameservice) as _;
        let worker_supervisor = spawn_worker_supervisor(WorkerSupervisor::new(
            integration.id,
            Arc::clone(&integration.raft),
            integration.shared_state.clone(),
            PublishingChannel {
                commits,
                outcomes,
                staged_receipts: Arc::clone(&integration.staged_receipts),
            },
            StagingContext {
                fluree: Arc::clone(&fluree),
                index_config: config.index_config,
            },
        ));

        let eviction = EvictionScheduler::new(Arc::clone(&integration.raft));
        // On every member, so that whichever leads next already knows which
        // of its peers are gone.
        let contact = Arc::new(PeerContact::default());
        let peer_contact = {
            let cancel = CancellationToken::new();
            let task = integration.runtime().spawn(Arc::clone(&contact).run(
                Arc::clone(&integration.raft),
                integration.id,
                config.liveness.contact_interval,
                cancel.clone(),
            ));
            (task, cancel)
        };
        let liveness = LivenessMonitor::new(
            Arc::clone(&integration.raft),
            integration.shared_state.clone(),
            contact,
        )
        .with_config(config.liveness);
        // Apart from the other leader tasks, which run where transactions do:
        // a new leader busy with those must still replace the one before it.
        let liveness_watcher = {
            let _on = integration.runtime().enter();
            spawn_leader_watcher(Arc::clone(&integration.raft), integration.id, move || {
                vec![tokio::spawn(liveness.clone().run())]
            })
        };
        let extra = config.extra_leader_tasks;
        let raft_ns = integration.nameservice();
        let leader_watcher =
            spawn_leader_watcher(Arc::clone(&integration.raft), integration.id, move || {
                let mut tasks = vec![
                    tokio::spawn(eviction.clone().run()),
                    tokio::spawn(migrate_nameservice(Arc::clone(&raft_ns))),
                ];
                if let Some(extra) = extra.as_ref() {
                    tasks.extend(extra());
                }
                tasks
            });

        Self {
            integration,
            committer,
            worker_supervisor,
            peer_contact,
            liveness_watcher,
            leader_watcher,
            release_task,
            erasure_installer,
            collect_loader,
        }
    }

    /// Stop everything, in the order the module docs explain.
    pub async fn shutdown(self) {
        // Its branches first, so that the others are on them while this
        // member still stops.
        let nameservice = self.integration.nameservice();
        let outcome = tokio::time::timeout(HAND_OVER_GRACE, nameservice.hand_over_work())
            .await
            .unwrap_or_else(|_| Err("timed out".to_string()));
        if let Err(error) = outcome {
            tracing::warn!(
                %error,
                "could not hand this member's branches over; the others take them over \
                 once it is gone"
            );
        }
        // Then its workers: their final publishes go through shared state
        // the leader-only tasks also read. Returns once every
        // per-branch worker has actually stopped.
        self.worker_supervisor.shutdown().await;
        // Then the leader tasks. Resolves only after each in-flight one
        // has been abort-and-awaited, not merely signalled.
        self.leader_watcher.shutdown().await;
        self.liveness_watcher.shutdown().await;
        let (contact, cancel) = self.peer_contact;
        cancel.cancel();
        let _ = contact.await;
        let (installer, cancel) = self.erasure_installer;
        cancel.cancel();
        let _ = installer.await;
        if let Some((loader, cancel)) = self.collect_loader {
            cancel.cancel();
            let _ = loader.await;
        }
        // Then the core, so no further apply can push releases into the
        // channel the drain below is about to close. Bounded: a wedged
        // core must not hold the drain hostage.
        match tokio::time::timeout(SHUTDOWN_GRACE, self.integration.raft.shutdown()).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => tracing::warn!(error = %e, "raft core shutdown failed"),
            Err(_) => tracing::warn!(
                grace_secs = SHUTDOWN_GRACE.as_secs(),
                "raft core shutdown timed out; proceeding with teardown"
            ),
        }
        // Finally the drain. Cancel, then await: a bare abort would skip
        // the buffered releases and leak them.
        if let Some((task, cancel)) = self.release_task {
            cancel.cancel();
            let _ = task.await;
        }
    }
}

/// The per-node release loop: frees envelope blobs the state machine
/// has finished with, then drains what is still buffered at shutdown.
/// Installs an erasure activation into this node's engine; see
/// [`Fluree::install_erasures`].
struct EngineInstall(Arc<Fluree>);

#[async_trait::async_trait]
impl crate::raft::erasure::ErasureInstall for EngineInstall {
    async fn install(
        &self,
        _number: u64,
        activation: &crate::raft::state_machine::Activation,
    ) -> Result<(), String> {
        let holders: Vec<String> = activation.holders.iter().map(RefKey::ledger_id).collect();
        self.0
            .install_erasures(&activation.manifest, &holders)
            .await
            .map_err(|e| e.to_string())
    }

    async fn clean(&self, holders: &[String]) -> Result<(), String> {
        self.0
            .clean_after_purge(holders)
            .await
            .map_err(|e| e.to_string())
    }
}

fn spawn_release_task(
    fluree: Arc<Fluree>,
    mut rx: tokio::sync::mpsc::UnboundedReceiver<(String, ContentId)>,
) -> (JoinHandle<()>, CancellationToken) {
    let cancel = CancellationToken::new();
    let token = cancel.clone();
    let join = tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                () = token.cancelled() => break,
                msg = rx.recv() => match msg {
                    Some((ledger_id, cid)) => release_one(&fluree, &ledger_id, &cid).await,
                    // Sender gone (adapter dropped): nothing more can arrive.
                    None => return,
                },
            }
        }
        // Between the last recv and the cancel, the adapter may have
        // buffered releases for applies that landed moments before
        // stop. Dropping them leaks the envelopes with no path to GC.
        while let Ok((ledger_id, cid)) = rx.try_recv() {
            release_one(&fluree, &ledger_id, &cid).await;
        }
    });
    (join, cancel)
}

/// One release, with bounded retry. `ContentStore::release` is
/// idempotent, so retrying a transient failure is safe — and without
/// it a single blip leaks the blob permanently, since nothing
/// re-proposes a release.
///
/// Where the cluster collects, the envelope is left to its collection,
/// which alone deletes blobs there: this node may apply the release late,
/// or again when it replays its log. Reconciliation finds it once nothing
/// names it.
pub async fn release_one(fluree: &Fluree, ledger_id: &str, cid: &ContentId) {
    if fluree.collected_by_cluster().await {
        return;
    }
    const ATTEMPTS: u32 = 3;
    const BASE_BACKOFF: Duration = Duration::from_millis(100);

    let namespace = match fluree.storage_namespace(ledger_id).await {
        Ok(namespace) => namespace,
        Err(e) => {
            tracing::warn!(%ledger_id, %cid, error = %e, "no storage root; envelope not released");
            return;
        }
    };
    let store = fluree.content_store(&namespace);
    for attempt in 1..=ATTEMPTS {
        match store.release(cid).await {
            Ok(()) => return,
            Err(err) if attempt < ATTEMPTS => {
                tracing::debug!(%ledger_id, %cid, attempt, error = %err, "release failed; retrying");
                tokio::time::sleep(BASE_BACKOFF * 2u32.pow(attempt - 1)).await;
            }
            Err(err) => {
                tracing::warn!(
                    %ledger_id, %cid, attempts = ATTEMPTS, error = %err,
                    "failed to release envelope from content store; blob will leak"
                );
            }
        }
    }
}

/// Bind the ledgers a cluster from before name bindings left in the
/// replicated state (see
/// [`fluree_db_nameservice::lifecycle::migrate_legacy`]). Runs on each new
/// leader, since only the leader can propose; once bound, a run finds
/// nothing to do.
async fn migrate_nameservice(nameservice: Arc<crate::raft::nameservice::RaftNameService>) {
    match fluree_db_nameservice::lifecycle::migrate_legacy(nameservice.as_ref()).await {
        Ok(report) if report.is_empty() => {}
        Ok(report) => {
            tracing::info!(
                bound = report.bound.len(),
                dropped = report.dropped.len(),
                "bound the ledgers created before name bindings"
            );
            if !report.quarantined.is_empty() {
                tracing::error!(
                    ledgers = ?report.quarantined,
                    "left unbound, and unreachable, ledgers whose ids this release does not \
                     accept ('@' and '#' are reserved); move each to a valid name with the \
                     release that created it"
                );
            }
        }
        Err(e) => {
            tracing::warn!(error = %e, "could not bind the ledgers created before name bindings");
        }
    }
}
