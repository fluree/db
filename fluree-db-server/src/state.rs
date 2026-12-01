//! Application state management
//!
//! # Storage Access Modes
//!
//! Peers can operate in two storage access modes:
//! - **Shared**: Direct access to storage (default, requires storage credentials)
//! - **Proxy**: All storage reads proxied through transaction server (no storage credentials)

use crate::config::{ServerConfig, ServerRole};
use crate::peer::{ForwardingClient, PeerState, ProxyNameService, ProxyReadMode, ProxyStorage};
use crate::registry::LedgerRegistry;
use crate::telemetry::TelemetryConfig;
use dashmap::DashMap;
use fluree_db_api::{Fluree, FlureeBuilder, IndexConfig, NameServiceMode};
use fluree_db_consensus::{CachingCommitter, SubmittingCommitter};
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Application state shared across all request handlers
///
/// Uses `Arc<AppState>` for sharing across handlers via axum's State extractor.
pub struct AppState {
    /// Fluree instance (storage and nameservice mode selected at startup)
    pub fluree: Arc<Fluree>,

    /// Server configuration
    pub config: ServerConfig,

    /// Telemetry configuration
    pub telemetry_config: TelemetryConfig,

    /// Server start time for uptime tracking
    pub start_time: Instant,

    /// Optional index configuration
    pub index_config: Option<IndexConfig>,

    /// Transaction submission interface. Always present; only
    /// meaningful when this node accepts writes (peer-mode nodes
    /// forward writes elsewhere). The concrete committer behind the
    /// trait object is selected at server construction time —
    /// `CachingCommitter` over `LocalCommitter` for single-node /
    /// peer mode, or over `QueuedTransactor` for Raft mode.
    pub committer: Arc<dyn SubmittingCommitter>,

    /// Ledger registry for tracking loaded ledgers and their watermarks
    pub registry: Arc<LedgerRegistry>,

    // === OIDC / JWKS state ===
    /// JWKS cache for OIDC token verification (None if no JWKS issuers configured)
    #[cfg(feature = "oidc")]
    pub jwks_cache: Option<Arc<crate::jwks::JwksCache>>,

    // === Peer mode state ===
    /// Peer state tracking remote watermarks (peer mode only)
    pub peer_state: Option<Arc<PeerState>>,

    /// HTTP client for transaction forwarding (peer mode only)
    pub forwarding_client: Option<Arc<ForwardingClient>>,

    // === Raft mode state ===
    /// Raft consensus integration. `Some` when the server was
    /// constructed with a Raft handle; routes that accept writes get
    /// the follower-forward middleware. `None` for single-node and
    /// peer-mode deployments.
    #[cfg(feature = "raft")]
    pub raft: Option<Arc<crate::raft::RaftIntegration>>,

    /// Counter for ledger refreshes (for testing/metrics)
    /// Incremented when a ledger is actually reloaded (not for coalesced requests)
    pub refresh_counter: AtomicU64,

    /// Last query-time nameservice refresh attempt per canonical ledger id.
    ///
    /// This gates optional DynamoDB nameservice checks on long-running query
    /// servers. It stores attempts, not successes, to prevent bursty failures
    /// from stampeding the nameservice.
    query_refresh_last_checked: DashMap<fluree_db_api::LedgerId, Instant>,

    /// Serving posture memo, keyed by ledger id with value `(t, posture)`.
    ///
    /// The peer raw-read path resolves the serving gate per object; without
    /// this, a cold sync re-resolves the config graph for every leaf/branch/
    /// root/dict/commit at the same `t`. One entry per ledger, overwritten when
    /// `t` advances (a config change bumps `t`), so it stays bounded and
    /// self-invalidating.
    serving_posture_cache: DashMap<String, (i64, crate::routes::serving::EffectiveServing)>,

    /// Handle for the background leaflet cache stats logger task.
    /// Aborted on drop so the `Arc<LeafletCache>` doesn't outlive the server.
    cache_stats_handle: Option<tokio::task::JoinHandle<()>>,

    /// Handle to the R2RML/Iceberg materialization tracking worker for
    /// registering `source → target` jobs. `None` on peer-mode nodes (which
    /// forward writes) or when the worker failed to start.
    #[cfg(feature = "iceberg")]
    pub materialize_worker: Option<fluree_db_api::MaterializeWorkerHandle>,

    /// Join handle for the materialization worker task; aborted on drop.
    #[cfg(feature = "iceberg")]
    materialize_worker_task: Option<tokio::task::JoinHandle<()>>,

    /// Registry of in-flight negotiated-upload import jobs (reference impl of
    /// the presigned `.flpack` upload flow). Empty/unused unless
    /// `config.import_presign_enabled`.
    pub import_jobs: Arc<crate::import_jobs::ImportJobs>,

    /// S3 vend scope for `GET /storage/credentials`, derived from the
    /// connection config at startup. `None` when vending is disabled, the
    /// backing storage isn't S3, or the commit/index buckets are split.
    #[cfg(feature = "aws")]
    pub storage_vend_scope: Option<fluree_db_api::vended_credentials::S3VendScope>,
}

/// Spawn the periodic LeafletCache stats logger task. Returned
/// `JoinHandle` is owned by `AppState` and aborted on drop so the
/// `Arc<LeafletCache>` doesn't outlive the server.
fn spawn_leaflet_cache_stats_logger(fluree: &Arc<Fluree>) -> tokio::task::JoinHandle<()> {
    // Keep logging lightweight and periodic: one line per minute.
    let cache = Arc::clone(fluree.leaflet_cache());
    let budget_mb = fluree.cache_budget_mb();
    let results = Arc::downgrade(fluree);
    let result_budget_mb = fluree.result_cache_budget_mb();
    let budget_bytes = (budget_mb as u64).saturating_mul(1024 * 1024);

    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(60));
        loop {
            interval.tick().await;
            let used = cache.weighted_size_bytes();
            let entries = cache.entry_count();
            let shards = cache.shard_count();

            let used_gib = (used as f64) / (1024.0 * 1024.0 * 1024.0);
            let budget_gib = (budget_bytes as f64) / (1024.0 * 1024.0 * 1024.0);
            let pct = if budget_bytes == 0 {
                0.0
            } else {
                (used as f64) * 100.0 / (budget_bytes as f64)
            };

            tracing::info!(
                cache_entries = entries,
                cache_shards = shards,
                cache_weighted_bytes = used,
                cache_weighted_gib = used_gib,
                cache_budget_mb = budget_mb,
                cache_budget_gib = budget_gib,
                cache_budget_pct = pct,
                "LeafletCache stats"
            );
            // Logged once a request has opted in; until then there is no pool.
            if let Some((entries, bytes)) = results.upgrade().and_then(|f| f.result_cache_usage()) {
                tracing::info!(
                    result_cache_entries = entries,
                    result_cache_weighted_bytes = bytes,
                    result_cache_budget_mb = result_budget_mb,
                    "Query result cache stats"
                );
            }
        }
    })
}

impl AppState {
    /// Serving posture for a ledger, memoized per `(ledger, t)`.
    ///
    /// Resolves the serving gate for the ledger's current head, reusing a
    /// cached posture when nothing has committed since (same `t`). The cheap
    /// work (cached handle + ledger state) still runs each call; the memo skips
    /// the config-graph resolution — the actual per-object cost on the peer
    /// raw-read path. See [`Self::serving_posture_cache`].
    pub(crate) async fn effective_serving_cached(
        &self,
        ledger_id: &str,
    ) -> Result<crate::routes::serving::EffectiveServing, crate::error::ServerError> {
        let handle = self
            .fluree
            .ledger_cached(ledger_id)
            .await
            .map_err(crate::error::ServerError::Api)?;
        // Key on the novelty-inclusive `t` (what the resolver reads via
        // `state.t()`), NOT the indexed base `snapshot.t`: a config change lands
        // in novelty and bumps the effective `t` without touching the base until
        // a reindex, so keying on the base would serve a stale posture.
        let ledger_state = handle.snapshot().await.to_ledger_state();
        let t = ledger_state.t();
        if let Some(entry) = self.serving_posture_cache.get(ledger_id) {
            if entry.0 == t {
                return Ok(entry.1);
            }
        }
        let serving = crate::routes::serving::effective_serving_from_state(&ledger_state).await?;
        self.serving_posture_cache
            .insert(ledger_id.to_string(), (t, serving));
        Ok(serving)
    }

    /// Create new application state from config.
    ///
    /// Convenience shortcut: builds the default `Fluree` instance
    /// from config (file / S3 / proxy, per the storage access mode)
    /// and constructs `AppState` around it. For embedders that need
    /// to build `Fluree` with a non-default nameservice (e.g. the
    /// Raft state machine's `RaftNameService`), build the `Fluree`
    /// externally and call [`with_fluree`](Self::with_fluree).
    pub async fn new(
        config: ServerConfig,
        telemetry_config: TelemetryConfig,
    ) -> Result<Self, fluree_db_api::ApiError> {
        config.validate().map_err(|e| {
            fluree_db_api::ApiError::internal(format!("Invalid configuration: {e}"))
        })?;
        // No external event bus to inject here — Fluree allocates its own.
        let (fluree, cache_stats_handle) = build_default_fluree(&config, None).await?;
        Self::with_fluree(config, telemetry_config, fluree, cache_stats_handle).await
    }

    /// Construct from a pre-built [`Fluree`] instance and its
    /// cache-stats task handle. Use this when the embedder owns
    /// `Fluree` construction — most notably the Raft startup path,
    /// which builds `Fluree` with a `RaftNameService` so every
    /// node's reads observe replicated state.
    pub async fn with_fluree(
        config: ServerConfig,
        telemetry_config: TelemetryConfig,
        fluree: Arc<Fluree>,
        cache_stats_handle: tokio::task::JoinHandle<()>,
    ) -> Result<Self, fluree_db_api::ApiError> {
        config.validate().map_err(|e| {
            fluree_db_api::ApiError::internal(format!("Invalid configuration: {e}"))
        })?;

        // Default idle TTL of 5 minutes for ledger registry
        let registry = Arc::new(LedgerRegistry::new(Duration::from_secs(300)));

        // Initialize peer mode state if in peer role
        let (peer_state, forwarding_client) = if config.server_role == ServerRole::Peer {
            let peer_state = Arc::new(PeerState::new());
            let forwarding_client = Arc::new(ForwardingClient::new(
                config
                    .tx_server_url
                    .clone()
                    .expect("tx_server_url validated in peer mode"),
            ));
            (Some(peer_state), Some(forwarding_client))
        } else {
            (None, None)
        };

        // Create JWKS cache (sync — no fetching yet)
        #[cfg(feature = "oidc")]
        let jwks_cache = {
            match config.jwks_issuer_configs() {
                Ok(configs) if !configs.is_empty() => {
                    let ttl = Some(Duration::from_secs(config.jwks_cache_ttl));
                    Some(Arc::new(crate::jwks::JwksCache::new(configs, ttl)))
                }
                Ok(_) => None,
                Err(e) => {
                    return Err(fluree_db_api::ApiError::internal(format!(
                        "Invalid JWKS configuration: {e}"
                    )));
                }
            }
        };

        // Build IndexConfig from server config (always set, even if indexing is disabled,
        // so that novelty backpressure thresholds are respected for external indexers).
        let index_config = IndexConfig {
            reindex_min_bytes: config.reindex_min_bytes,
            reindex_max_bytes: config
                .reindex_max_bytes
                .unwrap_or_else(fluree_db_api::server_defaults::default_reindex_max_bytes),
        };

        let committer: Arc<dyn SubmittingCommitter> = Arc::new(CachingCommitter::new(
            Arc::clone(&fluree),
            index_config.clone(),
        ));

        #[cfg(feature = "aws")]
        let storage_vend_scope = resolve_storage_vend_scope(&config);

        // Spawn the R2RML/Iceberg materialization tracking worker on write
        // nodes that index locally. Peers forward writes elsewhere, so they
        // don't run it. Nodes with `indexing_enabled = false` (external-indexer
        // mode) don't either: the materializer's chunked commits rely on the
        // LOCAL indexer draining novelty between chunks (see the txn-budget
        // comment in `r2rml_materialize.rs`) — with `.without_indexing()`
        // nothing drains, novelty only grows, and any sync bigger than the
        // ceiling parks on backpressure until it fails. `POST /iceberg/track`
        // on such a node returns the "worker is not running" error. (In Raft
        // mode the worker currently runs on every qualifying node and writes
        // directly via `Fluree::upsert`; gating it to the leader is a follow-up
        // — single-node and peer deployments are correct today.)
        #[cfg(feature = "iceberg")]
        let (materialize_worker, materialize_worker_task) =
            if config.server_role != ServerRole::Peer && config.indexing_enabled {
                let worker = fluree_db_api::MaterializeTrackingWorker::new(Arc::clone(&fluree));
                let handle = worker.handle();
                let task = tokio::spawn(worker.run());
                (Some(handle), Some(task))
            } else {
                (None, None)
            };

        Ok(Self {
            fluree,
            config,
            telemetry_config,
            start_time: Instant::now(),
            index_config: Some(index_config),
            committer,
            registry,
            #[cfg(feature = "oidc")]
            jwks_cache,
            peer_state,
            forwarding_client,
            #[cfg(feature = "raft")]
            raft: None,
            refresh_counter: AtomicU64::new(0),
            query_refresh_last_checked: DashMap::new(),
            serving_posture_cache: DashMap::new(),
            cache_stats_handle: Some(cache_stats_handle),
            #[cfg(feature = "iceberg")]
            materialize_worker,
            #[cfg(feature = "iceberg")]
            materialize_worker_task,
            import_jobs: Arc::new(crate::import_jobs::ImportJobs::default()),
            #[cfg(feature = "aws")]
            storage_vend_scope,
        })
    }

    /// Return true when this query should perform a nameservice refresh check.
    ///
    /// The gate is per process and per canonical ledger id. A TTL of 0 means
    /// "check on every request"; otherwise a request updates the timestamp
    /// before doing I/O so concurrent requests within the same window coalesce.
    pub fn mark_query_refresh_due(&self, ledger_id: &str) -> bool {
        if !self.config.query_refresh_enabled || self.config.is_proxy_storage_mode() {
            return false;
        }

        // An id that does not parse names no ledger to refresh.
        let Ok(canonical) = fluree_db_api::LedgerId::parse(ledger_id) else {
            return false;
        };
        let now = Instant::now();
        let ttl = Duration::from_millis(self.config.query_refresh_ttl_ms);

        match self.query_refresh_last_checked.entry(canonical) {
            dashmap::mapref::entry::Entry::Occupied(mut entry) => {
                if !ttl.is_zero() && entry.get().elapsed() < ttl {
                    false
                } else {
                    entry.insert(now);
                    true
                }
            }
            dashmap::mapref::entry::Entry::Vacant(entry) => {
                entry.insert(now);
                true
            }
        }
    }

    /// Record that a query path has already performed a nameservice refresh.
    pub fn mark_query_refresh_checked(&self, ledger_id: &str) {
        if !self.config.query_refresh_enabled || self.config.is_proxy_storage_mode() {
            return;
        }

        if let Ok(canonical) = fluree_db_api::LedgerId::parse(ledger_id) {
            self.query_refresh_last_checked
                .insert(canonical, Instant::now());
        }
    }

    /// Get server uptime in seconds
    pub fn uptime_secs(&self) -> u64 {
        self.start_time.elapsed().as_secs()
    }

    /// Subscribe to ledger/graph-source change events via the event bus.
    pub fn subscribe_events(
        &self,
        scope: fluree_db_nameservice::SubscriptionScope,
    ) -> fluree_db_nameservice::Subscription {
        self.fluree.event_bus().subscribe(scope)
    }
}

impl Drop for AppState {
    fn drop(&mut self) {
        if let Some(handle) = self.cache_stats_handle.take() {
            handle.abort();
        }
        #[cfg(feature = "iceberg")]
        if let Some(task) = self.materialize_worker_task.take() {
            task.abort();
        }
    }
}

// ============================================================================
// Fluree construction helpers
// ============================================================================
//
// Two paths:
//
// - [`build_default_fluree`] — backend-implied nameservice (memory /
//   file / S3 / proxy). The convenience path for single-node and peer
//   deployments.
// - [`build_fluree_with_nameservice`] — explicit nameservice, for
//   the Raft startup path where every node's reads must observe
//   replicated state. Requires direct (non-proxy) storage.

/// Who owns the background indexer's catch-up sweeps for this build.
///
/// A process can run more than one `BackgroundIndexerWorker` against the same
/// nameservice, and catch-up must have exactly one owner: the workers hold
/// independent `states` maps, so `trigger_if_idle` cannot see the other's
/// claim and both would queue and build the same ledger concurrently.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum CatchupSweeps {
    /// The worker this build spawns is the only one, and sweeps.
    Owned,
    /// Another worker in this process already sweeps this nameservice, so the
    /// worker this build spawns must not. It stays a fully functional indexer
    /// for explicit requests — see
    /// [`FlureeBuilder::without_indexer_catchup_sweeps`](fluree_db_api::FlureeBuilder::without_indexer_catchup_sweeps).
    Delegated,
}

/// Build the default `Fluree` instance from server config — picks
/// proxy or direct mode based on `config.is_proxy_storage_mode()`.
///
/// `event_bus` is threaded into `FlureeBuilder::with_event_bus` when
/// provided; `None` lets Fluree allocate its own bus.
pub async fn build_default_fluree(
    config: &ServerConfig,
    event_bus: Option<Arc<fluree_db_nameservice::LedgerEventBus>>,
) -> Result<(Arc<Fluree>, tokio::task::JoinHandle<()>), fluree_db_api::ApiError> {
    if config.is_proxy_storage_mode() {
        build_proxy_fluree(config)
    } else {
        build_direct_fluree(config, None, event_bus, CatchupSweeps::Owned, None, None).await
    }
}

/// Build a `Fluree` instance with a caller-supplied nameservice
/// installed instead of the backend default. Used by the Raft
/// startup path to wire `RaftNameService` so every node's reads
/// observe replicated state.
///
/// Raft mode requires direct storage; passing a proxy-mode config
/// here errors at validation time below.
///
/// `event_bus` is the raft integration's `LedgerEventBus`; passing
/// it here unifies the emitter (state-machine adapter) and the
/// subscribers (events endpoint, Fluree's own cache reconciler)
/// onto the same bus.
#[cfg(feature = "raft")]
pub async fn build_fluree_with_nameservice(
    config: &ServerConfig,
    nameservice: fluree_db_api::NameServiceMode,
    event_bus: Option<Arc<fluree_db_nameservice::LedgerEventBus>>,
    node_id: u64,
    index_fence: Arc<dyn fluree_db_api::IndexFence>,
) -> Result<(Arc<Fluree>, tokio::task::JoinHandle<()>), fluree_db_api::ApiError> {
    if config.is_proxy_storage_mode() {
        return Err(fluree_db_api::ApiError::config(
            "raft mode is incompatible with proxy storage — \
             use direct storage (file or S3) instead",
        ));
    }
    // Each member's own worker builds the branches it owns, when their
    // commit worker finds novelty at `--reindex-min-bytes`, and publishes
    // through the replicated nameservice, which a member that does not lead
    // sends to the leader. Catch-up sweeps are delegated to the leader-scope
    // worker `Server::run` spawns inside `leader_tasks`, started and stopped
    // with leadership, so no two workers sweep at once. Every worker builds
    // and releases through the cluster's index fence, so no two workers'
    // builds and releases on one ledger overlap.
    build_direct_fluree(
        config,
        Some(nameservice),
        event_bus,
        CatchupSweeps::Delegated,
        Some(format!("node-{node_id}")),
        Some(index_fence),
    )
    .await
}

/// Build a direct-storage `Fluree` (memory, file, S3, DynamoDB, etc.) from
/// config. When `nameservice` is `Some`, it replaces the
/// backend-implied nameservice. When `event_bus` is `Some`, it
/// replaces Fluree's default per-instance bus.
/// `wal_owner` names this process's WAL when the storage root is
/// shared with other processes (a Raft cluster's payload store).
async fn build_direct_fluree(
    config: &ServerConfig,
    nameservice: Option<fluree_db_api::NameServiceMode>,
    event_bus: Option<Arc<fluree_db_nameservice::LedgerEventBus>>,
    catchup_sweeps: CatchupSweeps,
    wal_owner: Option<String>,
    index_fence: Option<Arc<dyn fluree_db_api::IndexFence>>,
) -> Result<(Arc<Fluree>, tokio::task::JoinHandle<()>), fluree_db_api::ApiError> {
    let mut builder = if config.memory {
        FlureeBuilder::memory()
    } else if let Some(ref path) = config.connection_config {
        // Connection config: build from JSON-LD (supports S3,
        // DynamoDB, split storage, etc.)
        let json_str = std::fs::read_to_string(path).map_err(|e| {
            fluree_db_api::ApiError::internal(format!(
                "Failed to read connection config file '{}': {}",
                path.display(),
                e
            ))
        })?;
        let json: serde_json::Value = serde_json::from_str(&json_str).map_err(|e| {
            fluree_db_api::ApiError::internal(format!(
                "Failed to parse connection config file '{}': {}",
                path.display(),
                e
            ))
        })?;
        FlureeBuilder::from_json_ld(&json)?
    } else {
        // File-backed: use storage_path or default
        let path = config
            .storage_path
            .clone()
            .unwrap_or_else(|| PathBuf::from(".fluree/storage"));
        let path_str = path.to_string_lossy().to_string();
        let builder = FlureeBuilder::file(&path_str);
        match config.erasure_config() {
            Some(erasure) => builder.with_erasure(erasure),
            None => builder,
        }
    };

    if !config.owns_storage_root() {
        builder = builder.without_storage_lock();
    }
    // A shared-storage peer reads its transaction server's root: the
    // nameservice, WAL, staging files and indexes are the writer's.
    let reader = config.is_peer_mode();
    if reader {
        builder = builder.read_only();
    }
    // Which host identities graph sources may borrow is the operator's call
    // (FLUREE_GRAPH_SOURCE_HOST_IDENTITIES / _AMBIENT_BUCKETS).
    #[cfg(feature = "iceberg")]
    {
        builder = builder.with_host_identity_policy(fluree_db_api::HostIdentityPolicy::from_env());
    }
    // Server-level overrides take precedence over connection config defaults.
    if let Some(owner) = wal_owner {
        // Voters share one payload root, so each node journals it under a
        // log of its own; an owned log flushes every payload before its
        // reference can be proposed.
        builder = builder.with_storage_wal_owner(owner);
    }
    if let Some(dir) = &config.index_staging_dir {
        builder = builder.with_index_staging_dir(dir.clone());
    }
    if let Some(max_mb) = config.cache_max_mb {
        builder = builder.cache_max_mb(max_mb);
    }
    if let Some(max_mb) = config.cache_dictionary_max_mb {
        builder = builder.cache_dictionary_max_mb(max_mb);
    }
    if let Some(max_mb) = config.disk_cache_max_mb {
        builder = builder.disk_cache_max_mb(max_mb);
    }
    if let Some(max_mb) = config.query_result_cache_max_mb {
        builder = builder.query_result_cache_max_mb(max_mb);
    }
    if let Some(bus) = event_bus {
        builder = builder.with_event_bus(bus);
    }
    if config.indexing_enabled && !reader {
        let max_bytes = config
            .reindex_max_bytes
            .unwrap_or_else(fluree_db_api::server_defaults::default_reindex_max_bytes);
        builder = builder
            .with_indexing_thresholds(config.reindex_min_bytes, max_bytes)
            // GC retention only matters when this process runs the indexer.
            .with_gc_settings(
                config.gc_max_old_indexes,
                config.gc_min_time_mins,
                config.gc_hard_max_old_indexes,
            )
            .with_indexer_catchup_interval(std::time::Duration::from_secs(
                config.indexer_catchup_interval_secs,
            ));
        if catchup_sweeps == CatchupSweeps::Delegated {
            builder = builder.without_indexer_catchup_sweeps();
        }
    } else {
        // Peer / external-indexer mode: skip spawning a background
        // indexer, but still set novelty thresholds so backpressure
        // works.
        let max_bytes = config
            .reindex_max_bytes
            .unwrap_or_else(fluree_db_api::server_defaults::default_reindex_max_bytes);
        builder = builder
            .without_indexing()
            .with_novelty_thresholds(config.reindex_min_bytes, max_bytes);
    }

    if let Some(fence) = index_fence {
        builder = builder.with_index_fence(fence);
    }
    let fluree = match nameservice {
        Some(ns) => Arc::new(builder.build_client_with_nameservice(ns).await?),
        None => Arc::new(builder.build_client().await?),
    };
    // Only the worker that owns catch-up runs its ticks. Under Raft that is
    // the leader-scope worker, which `Server::run` gives its own.
    if config.indexing_enabled && catchup_sweeps == CatchupSweeps::Owned {
        fluree.start_maintenance(
            config.housekeeping_options(),
            Some(config.retention_options()),
        );
    } else if config.indexing_enabled {
        // A Raft member's worker builds the branches it owns, so its builds
        // apply what retention removed and register a branch before an index
        // covers its first retention input, as the leader's do. Expiration
        // itself runs on the leader.
        fluree.install_retention_build_hook();
    }

    tracing::info!(
        storage_type = config.storage_type_str(),
        "Initialized direct backend"
    );

    let handle = spawn_leaflet_cache_stats_logger(&fluree);
    Ok((fluree, handle))
}

/// Derive the S3 vend scope from the server's connection config, when
/// credential vending is enabled and the backing storage is S3.
///
/// Failures are downgraded to `None` with a log: the endpoint then answers
/// 404 (consumers fall back to proxied block reads) instead of the server
/// refusing to start.
#[cfg(feature = "aws")]
fn resolve_storage_vend_scope(
    config: &ServerConfig,
) -> Option<fluree_db_api::vended_credentials::S3VendScope> {
    if !config.storage_vend_enabled {
        return None;
    }
    if config.storage_vend_role_arn.is_none() {
        tracing::error!(
            "--storage-vend-enabled requires --storage-vend-role-arn; credential vending disabled"
        );
        return None;
    }
    let Some(path) = &config.connection_config else {
        tracing::error!(
            "--storage-vend-enabled requires S3-backed storage (connection config); \
             credential vending disabled"
        );
        return None;
    };

    let json_str = match std::fs::read_to_string(path) {
        Ok(s) => s,
        Err(e) => {
            tracing::error!(error = %e, "vended credentials: cannot read connection config");
            return None;
        }
    };
    let json: serde_json::Value = match serde_json::from_str(&json_str) {
        Ok(v) => v,
        Err(e) => {
            tracing::error!(error = %e, "vended credentials: cannot parse connection config");
            return None;
        }
    };
    let conn = match fluree_db_connection::ConnectionConfig::from_json_ld(&json) {
        Ok(c) => c,
        Err(e) => {
            tracing::error!(error = %e, "vended credentials: invalid connection config");
            return None;
        }
    };

    let scope = fluree_db_api::vended_credentials::S3VendScope::from_connection_config(&conn);
    if scope.is_none() {
        tracing::error!(
            "--storage-vend-enabled requires single-bucket S3 storage; credential vending disabled"
        );
    } else {
        tracing::info!("vended S3 credentials enabled");
    }
    scope
}

/// Build a proxy-backed `Fluree` for peer proxy mode. Reads land
/// against a remote `ProxyNameService`; writes are forwarded to the
/// transaction server.
fn build_proxy_fluree(
    config: &ServerConfig,
) -> Result<(Arc<Fluree>, tokio::task::JoinHandle<()>), fluree_db_api::ApiError> {
    let tx_url = config
        .tx_server_url
        .clone()
        .expect("tx_server_url validated in proxy mode");

    let token = config.load_storage_proxy_token().map_err(|e| {
        fluree_db_api::ApiError::internal(format!("Failed to load storage proxy token: {e}"))
    })?;

    // Raw mode: the peer's `fluree.storage.*` token grants full read access,
    // so it fetches canonical CAS bytes (CID-verified client-side). This is
    // also what lets the binary index reader consume FLI3 leaves directly —
    // the filtered (FLKB) tier has no leaf decoder on the read path.
    let storage = ProxyStorage::new(tx_url.clone(), token.clone(), ProxyReadMode::Raw);
    let nameservice = ProxyNameService::new(tx_url, token);

    let ns_mode = NameServiceMode::ReadOnly(Arc::new(nameservice));
    let mut builder = FlureeBuilder::memory();
    if let Some(max_mb) = config.query_result_cache_max_mb {
        builder = builder.query_result_cache_max_mb(max_mb);
    }
    #[cfg(feature = "iceberg")]
    let builder = builder.with_host_identity_policy(fluree_db_api::HostIdentityPolicy::from_env());
    let fluree = builder.build_with(storage, ns_mode);

    tracing::info!("Initialized peer with proxy storage mode");
    let fluree = Arc::new(fluree);
    let handle = spawn_leaflet_cache_stats_logger(&fluree);
    Ok((fluree, handle))
}
