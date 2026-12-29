//! Server configuration

use clap::{Parser, ValueEnum};
use fluree_db_api::server_defaults;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

/// Server operating mode
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, ValueEnum)]
pub enum ServerRole {
    /// Write-enabled transaction server (current behavior)
    #[default]
    Transaction,
    /// Read-only query peer with SSE subscription + transaction forwarding
    Peer,
}

/// Storage access mode for peer servers
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, ValueEnum)]
pub enum StorageAccessMode {
    /// Direct storage access (shared filesystem/S3 credentials)
    #[default]
    Shared,
    /// Proxy all storage reads through transaction server
    Proxy,
}

/// Peer subscription configuration
#[derive(Debug, Clone, Default)]
pub struct PeerSubscription {
    /// Subscribe to all ledgers and graph sources
    pub all: bool,
    /// Specific ledger aliases
    pub ledgers: Vec<String>,
    /// Specific graph source aliases
    pub graph_sources: Vec<String>,
}

impl PeerSubscription {
    /// Whether the subscription takes in `ledger_id`'s events.
    pub fn covers_ledger(&self, ledger_id: &fluree_db_api::LedgerId) -> bool {
        self.all
            || self
                .ledgers
                .iter()
                .any(|l| fluree_db_api::LedgerId::parse(l).is_ok_and(|l| &l == ledger_id))
    }
}

/// Authentication mode for the events endpoint
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, ValueEnum)]
pub enum EventsAuthMode {
    /// No authentication required (current behavior)
    #[default]
    None,
    /// Accept tokens but don't require them (DEV ONLY - not a security boundary)
    Optional,
    /// Require valid Bearer token (PRODUCTION)
    Required,
}

/// Authentication mode for the data API endpoints (query/update/info/exists).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, ValueEnum)]
pub enum DataAuthMode {
    /// No authentication required (default)
    #[default]
    None,
    /// Accept tokens but don't require them (DEV ONLY - not a security boundary)
    Optional,
    /// Require valid auth (Bearer token or signed request) (PRODUCTION)
    Required,
}

/// Configuration for events endpoint authentication
#[derive(Debug, Clone, Default)]
pub struct EventsAuthConfig {
    /// Authentication mode
    pub mode: EventsAuthMode,
    /// Expected audience claim (optional)
    pub audience: Option<String>,
    /// Trusted issuer did:key identifiers
    pub trusted_issuers: Vec<String>,
    /// DANGEROUS: Accept any valid signature regardless of issuer.
    /// Only for development/testing.
    pub insecure_accept_any_issuer: bool,
    /// Whether JWKS issuers are configured (for validation check)
    pub has_jwks_issuers: bool,
}

/// Configuration for data API endpoint authentication.
#[derive(Debug, Clone, Default)]
pub struct DataAuthConfig {
    /// Authentication mode
    pub mode: DataAuthMode,
    /// Expected audience claim (optional)
    pub audience: Option<String>,
    /// Trusted issuer did:key identifiers for Bearer tokens
    pub trusted_issuers: Vec<String>,
    /// Verified issuers allowed to issue fixed policy selections or controller credentials.
    pub policy_authorities: Vec<String>,
    /// Default policy class IRI for authenticated requests without delegated policies.
    pub default_policy_class: Option<String>,
    /// DANGEROUS: Accept any valid signature regardless of issuer.
    /// Only for development/testing.
    pub insecure_accept_any_issuer: bool,
    /// Whether JWKS issuers are configured (for validation check)
    pub has_jwks_issuers: bool,
}

impl DataAuthConfig {
    /// Validate configuration at startup
    pub fn validate(&self) -> Result<(), String> {
        if !self.policy_authorities.is_empty() && self.audience.as_deref().is_none_or(str::is_empty)
        {
            return Err("data policy authorities require --data-auth-audience".to_string());
        }
        if self.mode == DataAuthMode::Required
            && self.trusted_issuers.is_empty()
            && self.policy_authorities.is_empty()
            && !self.has_jwks_issuers
            && !self.insecure_accept_any_issuer
        {
            return Err(
                "data_auth.mode=required requires --data-auth-trusted-issuer, \
                 --data-auth-policy-authority, --jwks-issuer, or --data-auth-insecure-accept-any-issuer flag"
                    .to_string(),
            );
        }
        Ok(())
    }

    /// Check if an issuer is trusted.
    /// When a token is presented, issuer MUST be trusted (unless insecure flag).
    pub fn is_issuer_trusted(&self, issuer: &str) -> bool {
        if self.insecure_accept_any_issuer {
            return true;
        }
        self.trusted_issuers
            .iter()
            .chain(&self.policy_authorities)
            .any(|i| i == issuer)
    }
}

impl EventsAuthConfig {
    /// Validate configuration at startup
    pub fn validate(&self) -> Result<(), String> {
        if self.mode == EventsAuthMode::Required
            && self.trusted_issuers.is_empty()
            && !self.has_jwks_issuers
            && !self.insecure_accept_any_issuer
        {
            return Err(
                "events_auth.mode=required requires --events-auth-trusted-issuer, \
                 --jwks-issuer, or --events-auth-insecure-accept-any-issuer flag"
                    .to_string(),
            );
        }
        Ok(())
    }

    /// Check if an issuer is trusted.
    /// When a token is presented, issuer MUST be trusted (unless insecure flag).
    pub fn is_issuer_trusted(&self, issuer: &str) -> bool {
        if self.insecure_accept_any_issuer {
            return true;
        }
        // If trusted_issuers is empty and we're checking, reject
        // (This only happens when a token is presented)
        if self.trusted_issuers.is_empty() {
            return false;
        }
        self.trusted_issuers.iter().any(|i| i == issuer)
    }

    /// Whether identity must be present in token (Required mode)
    pub fn requires_identity(&self) -> bool {
        self.mode == EventsAuthMode::Required
    }
}

/// Configuration for storage proxy endpoints
#[derive(Debug, Clone, Default)]
pub struct StorageProxyConfig {
    /// Enable storage proxy endpoints on transaction server
    pub enabled: bool,

    /// Trusted issuers for storage proxy tokens.
    /// If empty, falls back to events_auth.trusted_issuers.
    pub trusted_issuers: Option<Vec<String>>,

    /// Default identity for policy evaluation (optional).
    /// Used when token has no fluree.identity claim.
    pub default_identity: Option<String>,

    /// Default policy class for peer queries (optional).
    /// Applied in addition to identity-based policy.
    pub default_policy_class: Option<String>,

    /// Emit debug headers (X-Fluree-Ledger-Alias, X-Fluree-Flakes-*) in responses.
    /// Default false - these can leak information about ledger structure.
    pub emit_debug_headers: bool,

    /// DANGEROUS: Accept any valid signature regardless of issuer.
    /// Only for development/testing.
    pub insecure_accept_any_issuer: bool,

    /// Whether any JWKS issuers are configured (enables OIDC trust path).
    pub has_jwks_issuers: bool,
}

impl StorageProxyConfig {
    /// Validate configuration at startup
    pub fn validate(&self, events_auth: &EventsAuthConfig) -> Result<(), String> {
        if self.enabled {
            // Must have some trusted issuers (own, from events_auth, JWKS, or insecure)
            let has_trusted = self.trusted_issuers.as_ref().is_some_and(|v| !v.is_empty())
                || !events_auth.trusted_issuers.is_empty()
                || self.has_jwks_issuers
                || self.insecure_accept_any_issuer;

            if !has_trusted {
                return Err(
                    "storage_proxy.enabled requires --storage-proxy-trusted-issuer, \
                     --events-auth-trusted-issuer, --jwks-issuer, \
                     or --storage-proxy-insecure-accept-any-issuer"
                        .to_string(),
                );
            }
        }
        Ok(())
    }

    /// Get effective trusted issuers (own list or fallback to events_auth)
    pub fn effective_trusted_issuers<'a>(
        &'a self,
        events_auth: &'a EventsAuthConfig,
    ) -> &'a [String] {
        self.trusted_issuers
            .as_deref()
            .filter(|v| !v.is_empty())
            .unwrap_or(&events_auth.trusted_issuers)
    }

    /// Check if an issuer is trusted for storage proxy.
    pub fn is_issuer_trusted(&self, issuer: &str, events_auth: &EventsAuthConfig) -> bool {
        if self.insecure_accept_any_issuer {
            return true;
        }
        let trusted = self.effective_trusted_issuers(events_auth);
        if trusted.is_empty() {
            return false;
        }
        trusted.iter().any(|i| i == issuer)
    }
}

/// Configuration for MCP (Model Context Protocol) endpoint authentication
#[derive(Debug, Clone, Default)]
pub struct McpAuthConfig {
    /// Trusted issuer did:key identifiers for MCP tokens
    pub trusted_issuers: Vec<String>,
    /// DANGEROUS: Accept any valid signature regardless of issuer.
    /// Only for development/testing.
    pub insecure_accept_any_issuer: bool,
    /// The data API's auth mode, which decides whether MCP may run tokenless.
    pub data_auth_mode: DataAuthMode,
}

impl McpAuthConfig {
    /// Validate configuration at startup
    pub fn validate(
        &self,
        mcp_enabled: bool,
        events_auth: &EventsAuthConfig,
    ) -> Result<(), String> {
        if mcp_enabled && self.token_required(events_auth) {
            let has_trusted = !self.effective_trusted_issuers(events_auth).is_empty()
                || self.insecure_accept_any_issuer;

            if !has_trusted {
                return Err(
                    "mcp_enabled with --data-auth-mode optional or required needs \
                     --mcp-auth-trusted-issuer, --events-auth-trusted-issuer, or \
                     --mcp-auth-insecure-accept-any-issuer"
                        .to_string(),
                );
            }
        }
        Ok(())
    }

    /// Whether `/mcp` requests must carry a token. Without data auth and without
    /// any MCP issuer configured, `/mcp` is as open as `/query` on the same
    /// server; configuring an issuer turns tokens on regardless of data auth.
    pub fn token_required(&self, events_auth: &EventsAuthConfig) -> bool {
        self.data_auth_mode != DataAuthMode::None
            || self.insecure_accept_any_issuer
            || !self.effective_trusted_issuers(events_auth).is_empty()
    }

    /// Get effective trusted issuers (own list or fallback to events_auth)
    pub fn effective_trusted_issuers<'a>(
        &'a self,
        events_auth: &'a EventsAuthConfig,
    ) -> &'a [String] {
        if !self.trusted_issuers.is_empty() {
            &self.trusted_issuers
        } else {
            &events_auth.trusted_issuers
        }
    }

    /// Check if an issuer is trusted for MCP.
    pub fn is_issuer_trusted(&self, issuer: &str, events_auth: &EventsAuthConfig) -> bool {
        if self.insecure_accept_any_issuer {
            return true;
        }
        let trusted = self.effective_trusted_issuers(events_auth);
        if trusted.is_empty() {
            return false;
        }
        trusted.iter().any(|i| i == issuer)
    }
}

/// Authentication mode for admin endpoints (/fluree/create, /fluree/drop)
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, ValueEnum)]
pub enum AdminAuthMode {
    /// No authentication required (open access - development only)
    #[default]
    None,
    /// Require valid Bearer token from trusted issuer (production)
    Required,
}

/// Configuration for admin endpoint authentication (/fluree/create, /fluree/drop)
#[derive(Debug, Clone, Default)]
pub struct AdminAuthConfig {
    /// Authentication mode
    pub mode: AdminAuthMode,
    /// Trusted issuer did:key identifiers for admin tokens
    pub trusted_issuers: Vec<String>,
    /// DANGEROUS: Accept any valid signature regardless of issuer.
    /// Only for development/testing.
    pub insecure_accept_any_issuer: bool,
    /// Whether JWKS issuers are configured (for validation check)
    pub has_jwks_issuers: bool,
}

impl AdminAuthConfig {
    /// Validate configuration at startup
    pub fn validate(&self, events_auth: &EventsAuthConfig) -> Result<(), String> {
        if self.mode == AdminAuthMode::Required {
            // Must have some trusted issuers (own or from events_auth)
            let has_trusted = !self.trusted_issuers.is_empty()
                || !events_auth.trusted_issuers.is_empty()
                || self.has_jwks_issuers
                || self.insecure_accept_any_issuer;

            if !has_trusted {
                return Err(
                    "admin_auth.mode=required requires --admin-auth-trusted-issuer, \
                     --events-auth-trusted-issuer, --jwks-issuer, or --admin-auth-insecure flag"
                        .to_string(),
                );
            }
        }
        Ok(())
    }

    /// Get effective trusted issuers (own list or fallback to events_auth)
    pub fn effective_trusted_issuers<'a>(
        &'a self,
        events_auth: &'a EventsAuthConfig,
    ) -> &'a [String] {
        if !self.trusted_issuers.is_empty() {
            &self.trusted_issuers
        } else {
            &events_auth.trusted_issuers
        }
    }

    /// Check if an issuer is trusted for admin endpoints.
    pub fn is_issuer_trusted(&self, issuer: &str, events_auth: &EventsAuthConfig) -> bool {
        if self.insecure_accept_any_issuer {
            return true;
        }
        let trusted = self.effective_trusted_issuers(events_auth);
        if trusted.is_empty() {
            return false;
        }
        trusted.iter().any(|i| i == issuer)
    }

    /// Whether authentication is required
    pub fn is_required(&self) -> bool {
        self.mode == AdminAuthMode::Required
    }
}

/// Fluree DB HTTP Server configuration
#[derive(Parser, Debug, Clone)]
#[command(name = "fluree-server")]
#[command(about = "Fluree DB HTTP REST API Server")]
pub struct ServerConfig {
    /// Path to configuration file (default: walks up from cwd looking for .fluree/config.toml)
    #[arg(long, env = "FLUREE_CONFIG")]
    pub config_file: Option<PathBuf>,

    /// Configuration profile to activate (merges [profiles.<name>.server] onto [server])
    #[arg(long, env = "FLUREE_PROFILE")]
    pub profile: Option<String>,

    /// Address to listen on
    #[arg(long, env = "FLUREE_LISTEN_ADDR", default_value = server_defaults::DEFAULT_LISTEN_ADDR)]
    pub listen_addr: SocketAddr,

    /// Storage path for file-based storage (enables file storage mode)
    #[arg(long, env = "FLUREE_STORAGE_PATH")]
    pub storage_path: Option<PathBuf>,

    /// Path to a JSON-LD connection configuration file.
    ///
    /// When provided, the server builds the storage and nameservice backend
    /// from this config (using `FlureeBuilder::from_json_ld().build_client()`).
    /// This supports S3, DynamoDB, split commit/index storage, encryption,
    /// and the full connection config surface.
    ///
    /// Overrides `--storage-path` when set. The file format is the same as the
    /// connection JSON-LD used by the Fluree API (see `FlureeBuilder::from_json_ld`).
    #[arg(long, env = "FLUREE_CONNECTION_CONFIG")]
    pub connection_config: Option<PathBuf>,

    /// Keep all ledgers in memory; they are lost when the server stops.
    /// Takes the place of a storage path or connection config from a
    /// lower-precedence source.
    #[arg(
        long,
        env = "FLUREE_MEMORY_STORAGE",
        default_value_t = false,
        num_args = 0..=1,
        require_equals = true,
        default_missing_value = "true",
        action = clap::ArgAction::Set,
        value_parser = clap::builder::BoolishValueParser::new()
    )]
    pub memory: bool,

    /// The configured storage `--memory` took the place of, recorded while
    /// settling it against other sources so startup can warn. Not an option.
    #[arg(skip)]
    pub memory_displaced: Option<String>,

    /// Enable CORS (Cross-Origin Resource Sharing). On by default;
    /// `--cors-enabled=false` turns it off.
    #[arg(
        long,
        env = "FLUREE_CORS_ENABLED",
        default_value_t = server_defaults::DEFAULT_CORS_ENABLED,
        num_args = 0..=1,
        require_equals = true,
        default_missing_value = "true",
        action = clap::ArgAction::Set,
        value_parser = clap::builder::BoolishValueParser::new()
    )]
    pub cors_enabled: bool,

    /// Enable background indexing. On by default; `--indexing-enabled=false`
    /// turns it off.
    #[arg(
        long,
        env = "FLUREE_INDEXING_ENABLED",
        default_value_t = server_defaults::DEFAULT_INDEXING_ENABLED,
        num_args = 0..=1,
        require_equals = true,
        default_missing_value = "true",
        action = clap::ArgAction::Set,
        value_parser = clap::builder::BoolishValueParser::new()
    )]
    pub indexing_enabled: bool,

    /// Keep BM25 full-text indexes current automatically, syncing each one when
    /// its source ledger commits. Off by default; without it an index only
    /// advances when something calls `POST /v1/fluree/bm25/sync`.
    #[arg(long, env = "FLUREE_BM25_AUTO_SYNC", default_value_t = server_defaults::DEFAULT_BM25_AUTO_SYNC)]
    pub bm25_auto_sync: bool,

    /// Maintain registered reasoning indexes automatically. Without this,
    /// registrations advance only through the explicit refresh endpoint.
    #[arg(
        long,
        env = "FLUREE_REASONING_INDEX_AUTO_REFRESH",
        default_value_t = false
    )]
    pub reasoning_index_auto_refresh: bool,

    /// Novelty size (bytes) that triggers background reindexing (soft threshold)
    #[arg(long, env = "FLUREE_REINDEX_MIN_BYTES", default_value_t = server_defaults::DEFAULT_REINDEX_MIN_BYTES)]
    pub reindex_min_bytes: usize,

    /// Novelty size (bytes) at which new transactions are rejected (503 `err:db/NoveltyAtMax`, retryable) until reindexing completes (hard threshold)
    ///
    /// Default: 20% of system RAM (256 MB fallback). Set explicitly to override.
    #[arg(long, env = "FLUREE_REINDEX_MAX_BYTES")]
    pub reindex_max_bytes: Option<usize>,

    /// Old index versions always retained, whatever their age (default 0)
    #[arg(long, env = "FLUREE_GC_MAX_OLD_INDEXES")]
    pub gc_max_old_indexes: Option<u32>,

    /// Minimum age in minutes before an index version can be GC'd (default 15)
    ///
    /// Protects queries that started against an older version. Decides
    /// retention between `--gc-max-old-indexes` and
    /// `--gc-hard-max-old-indexes`.
    #[arg(long, env = "FLUREE_GC_MIN_TIME_MINS")]
    pub gc_min_time_mins: Option<u32>,

    /// Retained old index versions past which the age guard is overridden and
    /// versions are collected regardless of age (default: 10)
    ///
    /// Bounds the chain of a ledger that publishes faster than the age guard,
    /// which would otherwise keep every version inside it. Past the ceiling GC
    /// releases artifacts a query still reading an older version may need, so
    /// raise it above the number of versions published during your longest
    /// query. It bounds versions, not bytes: size it from observed per-version
    /// disk use.
    #[arg(long, env = "FLUREE_GC_HARD_MAX_OLD_INDEXES")]
    pub gc_hard_max_old_indexes: Option<u32>,

    /// How often to re-sweep for ledgers whose indexing has stalled (seconds)
    ///
    /// A safety net for a ledger that falls behind and then stops receiving the
    /// commits that would trigger it. Only ledgers that are behind AND whose
    /// commit_t has not moved since the previous sweep are queued, so a healthy
    /// deployment pays one nameservice listing per interval and nothing else.
    /// `0` disables the re-sweep; the sweep performed at start-up always runs.
    ///
    /// Both sweeps queue on "behind" alone. `NsRecord` carries no novelty byte
    /// count, so neither can re-apply --reindex-min-bytes: a ledger the soft
    /// threshold deliberately left unindexed is built anyway once a sweep
    /// reaches it. On a deployment with many small, mostly-idle ledgers that
    /// means an index build per behind ledger on every process start, and one
    /// more per ledger that goes idle while behind. Builds are serialized per
    /// worker, so the cost is throughput rather than a stampede.
    #[arg(long, env = "FLUREE_INDEXER_CATCHUP_INTERVAL_SECS", default_value_t = server_defaults::DEFAULT_INDEXER_CATCHUP_INTERVAL_SECS)]
    pub indexer_catchup_interval_secs: u64,

    /// Directory index builds stage in (default: `$TMPDIR/fluree-index`)
    ///
    /// A full rebuild stages sorted commit runs, dictionaries and leaves here
    /// while it runs, and removes them when it ends. They are plaintext even
    /// when storage is encrypted, so put this directory on an encrypted volume
    /// in that case. Applies to every build this server runs: background
    /// indexing, an admin reindex, a bulk import (unless `FLUREE_IMPORT_DIR`
    /// is set), and under Raft the leader's catch-up sweeps.
    #[arg(long, env = "FLUREE_INDEX_STAGING_DIR")]
    pub index_staging_dir: Option<std::path::PathBuf>,

    /// How often to sweep storage for instance folders no ledger or dropped
    /// ledger references (seconds); `0`, the default, never does
    ///
    /// Runs on the indexer's catch-up tick, on the one node that owns it, so
    /// at most once per `--indexer-catchup-interval-secs` and never on a peer.
    /// Each sweep lists the whole store, which on a large object store is slow
    /// and billed per request. `fluree dropped sweep` runs one on demand.
    #[arg(long, env = "FLUREE_ORPHAN_SWEEP_INTERVAL_SECS", default_value_t = 0)]
    pub orphan_sweep_interval_secs: u64,

    /// How often to reconcile each ledger's commit and transaction files in
    /// the background, recording those no branch references as garbage
    /// (seconds); `0`, the default, never does
    ///
    /// A reconciliation lists the ledger's files and reads its references
    /// whole, which on a large ledger runs past the garbage pass's time
    /// budget. Garbage already recorded is collected either way, and an
    /// erasure's purge reconciles what it needs.
    #[arg(
        long,
        env = "FLUREE_GARBAGE_RECONCILE_INTERVAL_SECS",
        default_value_t = 0
    )]
    pub garbage_reconcile_interval_secs: u64,

    /// How often the retention worker runs a pass over TTL-enabled ledgers
    /// (seconds)
    ///
    /// Runs on the node that owns the indexer's catch-up tick, which also
    /// wakes it. Expired values are retracted within about one interval of
    /// their deadline, plus processing time. Ledgers without retention
    /// config or TTL writes are never visited.
    #[arg(long, env = "FLUREE_RETENTION_INTERVAL_SECS", default_value_t = 15)]
    pub retention_interval_secs: u64,

    /// The `fluree-prover` binary that proves permanent erasures (default:
    /// `fluree-prover` beside this binary, else on the PATH)
    ///
    /// File storage (`--storage-path`) only: a single node, or a Raft
    /// cluster whose members share it. Without a prover of this release,
    /// erasure requests are refused.
    #[arg(long, env = "FLUREE_ERASURE_PROVER")]
    pub erasure_prover: Option<PathBuf>,

    /// Refuse permanent erasure requests even where a prover is installed
    #[arg(long, env = "FLUREE_DISABLE_ERASURE")]
    pub disable_erasure: bool,

    /// Directory for the prover's temporary files, which hold the plaintext
    /// of commits being erased (default: a `fluree-erasure` directory under
    /// the system temp directory)
    #[arg(long, env = "FLUREE_ERASURE_SCRATCH_DIR")]
    pub erasure_scratch_dir: Option<PathBuf>,

    /// Threads the prover uses (default: every core); fewer leave the
    /// transaction path its cores
    #[arg(long, env = "FLUREE_ERASURE_PROVER_THREADS")]
    pub erasure_prover_threads: Option<usize>,

    /// A proving step still running after this long is killed and retried
    /// (seconds)
    #[arg(
        long,
        env = "FLUREE_ERASURE_PROVER_TIMEOUT_SECS",
        default_value_t = 14_400
    )]
    pub erasure_prover_timeout_secs: u64,

    /// Global cache budget in MB (default: tiered fraction of system RAM — 30% if <4GB, 40% if 4-8GB, 35% if ≥8GB)
    ///
    /// This controls the shared API-level cache budget used for decoded index artifacts.
    #[arg(long, env = "FLUREE_CACHE_MAX_MB")]
    pub cache_max_mb: Option<usize>,

    /// On encrypted storage, the MB of the cache budget that forward
    /// dictionary packs may hold decrypted whole (default: 60% of it), given
    /// back to the leaflet cache if the data cannot use it.
    #[arg(long, env = "FLUREE_CACHE_DICTIONARY_MAX_MB")]
    pub cache_dictionary_max_mb: Option<usize>,

    /// On-disk cache budget in MB, shared globally across Fluree object storage
    /// and Iceberg data files (default: auto-detect from available disk; `0`
    /// disables). `FLUREE_DISK_CACHE_BUDGET_BYTES` (bytes) still overrides this.
    #[arg(long, env = "FLUREE_DISK_CACHE_MAX_MB")]
    pub disk_cache_max_mb: Option<usize>,

    /// Query-result cache ceiling in MB, in addition to `cache_max_mb`
    /// (default: 10% of `cache_max_mb`; `0` disables). Allocated only once a
    /// request opts in with `Fluree-Cache: true` or `opts.cache`.
    #[arg(long, env = "FLUREE_QUERY_RESULT_CACHE_MAX_MB")]
    pub query_result_cache_max_mb: Option<usize>,

    /// Directories under which catalog-less Iceberg tables may be read from the
    /// local filesystem (colon-separated, absolute).
    ///
    /// Unset (the default) disables local-filesystem Iceberg tables entirely: a
    /// graph source whose `table_location` is a `file://` URI or an absolute
    /// path is refused at creation. When set, such locations are allowed and
    /// every path read — including those a table's own manifests reference — is
    /// confined to these directories. Use `/` to allow the whole filesystem.
    #[arg(long, env = "FLUREE_ICEBERG_LOCAL_ROOTS")]
    pub iceberg_local_roots: Option<String>,

    /// Request body size limit in bytes (default 50MB)
    #[arg(long, env = "FLUREE_BODY_LIMIT", default_value_t = server_defaults::DEFAULT_BODY_LIMIT)]
    pub body_limit: usize,

    /// Query execution timeout in milliseconds (default 15 minutes, 0 disables)
    #[arg(long, env = "FLUREE_QUERY_TIMEOUT_MS", default_value_t = server_defaults::DEFAULT_QUERY_TIMEOUT_MS)]
    pub query_timeout_ms: u64,

    /// Maximum time to wait for HTTP read-after-write min-t freshness checks.
    #[arg(long, env = "FLUREE_QUERY_MIN_T_TIMEOUT_MS", default_value_t = server_defaults::DEFAULT_QUERY_MIN_T_TIMEOUT_MS)]
    pub query_min_t_timeout_ms: u64,

    /// Largest buffered query answer the server writes, in bytes (unset or 0:
    /// no limit). An answer is refused with a 400 (`err:db/ResponseTooLarge`)
    /// as soon as its text passes the limit while it is written. Streamed
    /// answers (`/stream/query`) are not limited.
    #[arg(long, env = "FLUREE_MAX_RESPONSE_BYTES")]
    pub max_response_bytes: Option<usize>,

    /// Largest multi-query response, in bytes (0: no limit). The tighter of
    /// this and `max_response_bytes` applies.
    #[arg(long, env = "FLUREE_MULTI_QUERY_MAX_RESPONSE_BYTES", default_value_t = server_defaults::DEFAULT_MULTI_QUERY_MAX_RESPONSE_BYTES)]
    pub multi_query_max_response_bytes: usize,

    /// Nesting depth a GraphQL document may reach (0 disables the limit).
    #[arg(long, env = "FLUREE_GRAPHQL_MAX_DEPTH", default_value_t = server_defaults::DEFAULT_GRAPHQL_MAX_DEPTH)]
    pub graphql_max_depth: usize,

    /// Fields one GraphQL document may select (0 disables the limit).
    #[arg(long, env = "FLUREE_GRAPHQL_MAX_COMPLEXITY", default_value_t = server_defaults::DEFAULT_GRAPHQL_MAX_COMPLEXITY)]
    pub graphql_max_complexity: usize,

    /// Heartbeat interval (ms) for the streaming query endpoint. Keep-alive
    /// records flush at this cadence during stalls; set below the fronting
    /// proxy's idle timeout. 0 disables heartbeats.
    #[arg(long, env = "FLUREE_STREAM_HEARTBEAT_MS", default_value_t = server_defaults::DEFAULT_STREAM_HEARTBEAT_MS)]
    pub stream_heartbeat_ms: u64,

    /// Enable query-time nameservice refresh checks before current-head reads.
    #[arg(long, env = "FLUREE_QUERY_REFRESH_ENABLED", default_value_t = server_defaults::DEFAULT_QUERY_REFRESH_ENABLED)]
    pub query_refresh_enabled: bool,

    /// Minimum milliseconds between query-time refresh checks per ledger per server process.
    #[arg(long, env = "FLUREE_QUERY_REFRESH_TTL_MS", default_value_t = server_defaults::DEFAULT_QUERY_REFRESH_TTL_MS)]
    pub query_refresh_ttl_ms: u64,

    /// Enable the negotiated presigned-upload import path (for clients that
    /// cannot send a large body to `POST /import`, e.g. behind a payload-capped
    /// gateway). Advertised in discovery; the reference impl stages uploads to
    /// `import_staging_dir` and restores from there.
    #[arg(long, env = "FLUREE_IMPORT_PRESIGN_ENABLED", default_value_t = false)]
    pub import_presign_enabled: bool,

    /// Max body size (bytes) accepted on the direct `POST /import` path,
    /// advertised as `import.direct_max_bytes`. Clients with an archive larger
    /// than this use the negotiated upload flow. Only meaningful when presign
    /// is enabled.
    #[arg(
        long,
        env = "FLUREE_IMPORT_DIRECT_MAX_BYTES",
        default_value_t = 6_291_456
    )]
    pub import_direct_max_bytes: usize,

    /// Directory the reference presigned-upload backend stages archives in
    /// before restoring. Defaults to the system temp dir when unset.
    #[arg(long, env = "FLUREE_IMPORT_STAGING_DIR")]
    pub import_staging_dir: Option<std::path::PathBuf>,

    /// Archive size (bytes) at or above which the negotiated upload switches
    /// from a single presigned PUT to a multipart upload. A single S3 PUT caps
    /// at 5 GiB, so archives larger than that MUST use multipart. Default 5 GiB.
    /// Only meaningful when presign is enabled.
    #[arg(
        long,
        env = "FLUREE_IMPORT_MULTIPART_THRESHOLD_BYTES",
        default_value_t = 5_368_709_120
    )]
    pub import_multipart_threshold_bytes: u64,

    /// Target part size (bytes) for multipart uploads. The server adapts this
    /// upward when an archive would otherwise exceed the 10,000-part S3 ceiling.
    /// Default 256 MiB (~84 parts for a 21 GB archive). Only meaningful when
    /// presign is enabled.
    #[arg(
        long,
        env = "FLUREE_IMPORT_MULTIPART_PART_SIZE_BYTES",
        default_value_t = 268_435_456
    )]
    pub import_multipart_part_size_bytes: u64,

    /// Log level (trace, debug, info, warn, error)
    #[arg(long, env = "FLUREE_LOG_LEVEL", default_value = server_defaults::DEFAULT_LOG_LEVEL)]
    pub log_level: String,

    // Events authentication options
    /// Authentication mode for /fluree/events endpoint
    #[arg(
        long,
        env = "FLUREE_EVENTS_AUTH_MODE",
        default_value = "none",
        value_enum
    )]
    pub events_auth_mode: EventsAuthMode,

    /// Expected audience claim for events tokens
    #[arg(long, env = "FLUREE_EVENTS_AUTH_AUDIENCE")]
    pub events_auth_audience: Option<String>,

    /// Trusted issuer did:key for events tokens (can be specified multiple times)
    #[arg(
        long = "events-auth-trusted-issuer",
        env = "FLUREE_EVENTS_AUTH_TRUSTED_ISSUERS"
    )]
    pub events_auth_trusted_issuers: Vec<String>,

    /// DANGEROUS: Accept any valid signature regardless of issuer (dev only)
    #[arg(long, env = "FLUREE_EVENTS_AUTH_INSECURE", hide = true)]
    pub events_auth_insecure_accept_any_issuer: bool,

    // === Data API authentication options (query/update/info/exists) ===
    /// Authentication mode for data API endpoints (query/update/info/exists)
    #[arg(
        long,
        env = "FLUREE_DATA_AUTH_MODE",
        default_value = "none",
        value_enum
    )]
    pub data_auth_mode: DataAuthMode,

    /// Expected audience claim for data API Bearer tokens (optional)
    #[arg(long, env = "FLUREE_DATA_AUTH_AUDIENCE")]
    pub data_auth_audience: Option<String>,

    /// Trusted issuer did:key for data API Bearer tokens (can be specified multiple times)
    #[arg(
        long = "data-auth-trusted-issuer",
        env = "FLUREE_DATA_AUTH_TRUSTED_ISSUERS"
    )]
    pub data_auth_trusted_issuers: Vec<String>,

    /// Issuer allowed to issue fixed policy selections or controller credentials (repeatable).
    /// Establishes issuer trust and requires --data-auth-audience.
    #[arg(
        long = "data-auth-policy-authority",
        env = "FLUREE_DATA_AUTH_POLICY_AUTHORITIES"
    )]
    pub data_auth_policy_authorities: Vec<String>,

    /// Default policy class IRI for data API requests (optional)
    #[arg(long, env = "FLUREE_DATA_AUTH_DEFAULT_POLICY_CLASS")]
    pub data_auth_default_policy_class: Option<String>,

    /// DANGEROUS: Accept any valid signature regardless of issuer (dev only)
    #[arg(long, env = "FLUREE_DATA_AUTH_INSECURE", hide = true)]
    pub data_auth_insecure_accept_any_issuer: bool,

    // === OIDC / JWKS options (data auth) ===
    /// JWKS issuer mapping: issuer_url=jwks_url (repeatable).
    /// Both the issuer URL and JWKS endpoint URL are required.
    /// Example: --jwks-issuer "https://solo.example.com=https://solo.example.com/.well-known/jwks.json"
    #[cfg(feature = "oidc")]
    #[arg(
        long = "jwks-issuer",
        env = "FLUREE_JWKS_ISSUERS",
        value_delimiter = ','
    )]
    pub jwks_issuers: Vec<String>,

    /// JWKS cache TTL in seconds (default 300 = 5 minutes)
    #[cfg(feature = "oidc")]
    #[arg(long, env = "FLUREE_JWKS_CACHE_TTL", default_value_t = server_defaults::DEFAULT_JWKS_CACHE_TTL)]
    pub jwks_cache_ttl: u64,

    // === Server role (peer mode) ===
    /// Server operating mode: transaction (write-enabled) or peer (read-only with forwarding)
    #[arg(
        long,
        env = "FLUREE_SERVER_ROLE",
        default_value = "transaction",
        value_enum
    )]
    pub server_role: ServerRole,

    /// Transaction server base URL (required in peer mode).
    /// Used for transaction forwarding and default SSE endpoint.
    #[arg(long, env = "FLUREE_TX_SERVER_URL")]
    pub tx_server_url: Option<String>,

    /// Events endpoint URL for peer subscription (defaults to {tx_server_url}/v1/fluree/events)
    #[arg(long, env = "FLUREE_PEER_EVENTS_URL")]
    pub peer_events_url: Option<String>,

    /// Bearer token for peer events authentication (or @filepath to read from file)
    #[arg(long, env = "FLUREE_PEER_EVENTS_TOKEN")]
    pub peer_events_token: Option<String>,

    /// Subscribe to all ledgers and graph sources on transaction server (peer mode)
    #[arg(long)]
    pub peer_subscribe_all: bool,

    /// Subscribe to specific ledgers in peer mode (repeatable)
    #[arg(long = "peer-ledger")]
    pub peer_ledgers: Vec<String>,

    /// Subscribe to specific graph sources in peer mode (repeatable)
    #[arg(long = "peer-graph-source")]
    pub peer_graph_sources: Vec<String>,

    /// Initial reconnect delay in ms for peer SSE subscription
    #[arg(long, default_value_t = server_defaults::DEFAULT_PEER_RECONNECT_INITIAL_MS)]
    pub peer_reconnect_initial_ms: u64,

    /// Maximum reconnect delay in ms for peer SSE subscription
    #[arg(long, default_value_t = server_defaults::DEFAULT_PEER_RECONNECT_MAX_MS)]
    pub peer_reconnect_max_ms: u64,

    /// Reconnect backoff multiplier for peer SSE subscription
    #[arg(long, default_value_t = server_defaults::DEFAULT_PEER_RECONNECT_MULTIPLIER)]
    pub peer_reconnect_multiplier: f64,

    // === Storage proxy options (transaction server) ===
    /// Enable storage proxy endpoints on transaction server
    #[arg(long, env = "FLUREE_STORAGE_PROXY_ENABLED")]
    pub storage_proxy_enabled: bool,

    /// Trusted issuer did:key for storage proxy tokens (can be specified multiple times).
    /// Falls back to events-auth-trusted-issuer if not specified.
    #[arg(
        long = "storage-proxy-trusted-issuer",
        env = "FLUREE_STORAGE_PROXY_TRUSTED_ISSUERS"
    )]
    pub storage_proxy_trusted_issuers: Vec<String>,

    /// Default identity IRI for policy evaluation (when token has no fluree.identity claim)
    #[arg(long, env = "FLUREE_STORAGE_PROXY_DEFAULT_IDENTITY")]
    pub storage_proxy_default_identity: Option<String>,

    /// Default policy class IRI for peer queries
    #[arg(long, env = "FLUREE_STORAGE_PROXY_DEFAULT_POLICY_CLASS")]
    pub storage_proxy_default_policy_class: Option<String>,

    /// Emit debug headers in storage proxy responses (can leak ledger structure info)
    #[arg(long, env = "FLUREE_STORAGE_PROXY_DEBUG_HEADERS")]
    pub storage_proxy_debug_headers: bool,

    /// DANGEROUS: Accept any valid signature for storage proxy (dev only)
    #[arg(long, env = "FLUREE_STORAGE_PROXY_INSECURE", hide = true)]
    pub storage_proxy_insecure_accept_any_issuer: bool,

    // === Vended S3 credentials (transaction server, S3-backed storage) ===
    /// Enable GET /storage/credentials: mint STS credentials scoped to a
    /// ledger's S3 prefix so authorized peers read index content directly
    /// from S3 instead of proxying bytes through this server. Requires
    /// S3-backed storage (connection config) and --storage-vend-role-arn.
    #[arg(long, env = "FLUREE_STORAGE_VEND_ENABLED")]
    pub storage_vend_enabled: bool,

    /// IAM role ARN to assume when minting vended credentials. The role's
    /// permissions are the ceiling; each grant is narrowed to the requested
    /// ledger's prefix by a session policy.
    #[arg(long, env = "FLUREE_STORAGE_VEND_ROLE_ARN")]
    pub storage_vend_role_arn: Option<String>,

    /// Vended credential TTL in seconds (STS minimum 900). Serving-posture
    /// changes and token revocations take effect at grant expiry, so keep
    /// this short.
    #[arg(long, env = "FLUREE_STORAGE_VEND_TTL_SECS", default_value_t = 900)]
    pub storage_vend_ttl_secs: i32,

    // === Peer storage access mode options ===
    /// Storage access mode for peer: shared (direct) or proxy (through tx server)
    #[arg(
        long,
        env = "FLUREE_STORAGE_ACCESS_MODE",
        default_value = "shared",
        value_enum
    )]
    pub storage_access_mode: StorageAccessMode,

    /// Bearer token for storage proxy requests (peer mode + proxy access only).
    /// Supports @filepath syntax for loading from file.
    #[arg(long, env = "FLUREE_STORAGE_PROXY_TOKEN")]
    pub storage_proxy_token: Option<String>,

    /// Path to file containing storage proxy token (alternative to --storage-proxy-token)
    #[arg(long, env = "FLUREE_STORAGE_PROXY_TOKEN_FILE")]
    pub storage_proxy_token_file: Option<PathBuf>,

    // === Bolt protocol options ===
    /// Address for the Bolt protocol listener (Neo4j drivers; conventional
    /// port 7687). Unset disables Bolt. Requires the `bolt` build feature.
    #[arg(long, env = "FLUREE_BOLT_LISTEN_ADDR")]
    pub bolt_listen_addr: Option<SocketAddr>,

    /// Ledger served to Bolt sessions that name no `db` (in HELLO defaults
    /// or per-RUN metadata). Sessions with no `db` and no default fail
    /// their RUNs with a clear error.
    #[arg(long, env = "FLUREE_BOLT_DEFAULT_DB")]
    pub bolt_default_db: Option<String>,

    // === MCP (Model Context Protocol) options ===
    /// Enable MCP (Model Context Protocol) endpoint at /mcp
    #[arg(long, env = "FLUREE_MCP_ENABLED")]
    pub mcp_enabled: bool,

    /// Trusted issuer did:key for MCP tokens (can be specified multiple times).
    /// Falls back to events-auth-trusted-issuer if not specified.
    #[arg(
        long = "mcp-auth-trusted-issuer",
        env = "FLUREE_MCP_AUTH_TRUSTED_ISSUERS"
    )]
    pub mcp_auth_trusted_issuers: Vec<String>,

    /// DANGEROUS: Accept any valid MCP signature regardless of issuer (dev only)
    #[arg(long, env = "FLUREE_MCP_AUTH_INSECURE", hide = true)]
    pub mcp_auth_insecure_accept_any_issuer: bool,

    /// Byte budget for the MCP `sparql_query` Agent JSON envelope.
    ///
    /// Results are truncated once their serialized size exceeds this limit and the envelope
    /// sets `hasMore: true`. MCP tool calls carry no per-request headers (unlike the HTTP
    /// `Fluree-Max-Bytes` header), so the budget is server-configured.
    #[arg(
        long,
        env = "FLUREE_MCP_AGENT_JSON_MAX_BYTES",
        default_value_t = server_defaults::DEFAULT_MCP_AGENT_JSON_MAX_BYTES
    )]
    pub mcp_agent_json_max_bytes: usize,

    /// Query execution timeout for MCP `sparql_query` in milliseconds (default 5 minutes, 0 disables timeout).
    #[arg(
        long,
        env = "FLUREE_MCP_QUERY_TIMEOUT_MS",
        default_value_t = server_defaults::DEFAULT_MCP_QUERY_TIMEOUT_MS
    )]
    pub mcp_query_timeout_ms: u64,

    // === Admin endpoint authentication options ===
    /// Authentication mode for admin endpoints (/fluree/create, /fluree/drop)
    #[arg(
        long,
        env = "FLUREE_ADMIN_AUTH_MODE",
        default_value = "none",
        value_enum
    )]
    pub admin_auth_mode: AdminAuthMode,

    /// Trusted issuer did:key for admin tokens (can be specified multiple times).
    /// Falls back to events-auth-trusted-issuer if not specified.
    #[arg(
        long = "admin-auth-trusted-issuer",
        env = "FLUREE_ADMIN_AUTH_TRUSTED_ISSUERS"
    )]
    pub admin_auth_trusted_issuers: Vec<String>,

    /// DANGEROUS: Accept any valid admin signature regardless of issuer (dev only)
    #[arg(long, env = "FLUREE_ADMIN_AUTH_INSECURE", hide = true)]
    pub admin_auth_insecure_accept_any_issuer: bool,

    // === Raft cluster options (replicated writes) ===
    //
    // When `raft_enabled` is `true`, the server bootstraps an
    // openraft node, mounts the follower-forward middleware over
    // leader-only routes, and exposes the inter-node RPC + cluster
    // admin routers on `raft_listen_addr` (a separate private
    // listener). All four fields below are required when raft is
    // on; validation rejects partial configs.
    /// Replicate writes through a Raft cluster.
    #[cfg(feature = "raft")]
    #[arg(long, env = "FLUREE_RAFT_ENABLED")]
    pub raft_enabled: bool,

    /// This node's id in the Raft cluster. Must be unique and
    /// stable across restarts — the openraft log + snapshots are
    /// keyed by it.
    #[cfg(feature = "raft")]
    #[arg(long, env = "FLUREE_RAFT_NODE_ID")]
    pub raft_node_id: Option<u64>,

    /// Root directory for the Raft log and snapshots. Distinct
    /// from `--storage-path` — losing this directory loses commits.
    #[cfg(feature = "raft")]
    #[arg(long, env = "FLUREE_RAFT_STORAGE_PATH")]
    pub raft_storage_path: Option<PathBuf>,

    /// VPC-internal address for the inter-node Raft RPC + cluster
    /// admin listener. Distinct from `--listen-addr` (the
    /// client-facing port). No auth — operators enforce trust at
    /// the network layer.
    #[cfg(feature = "raft")]
    #[arg(long, env = "FLUREE_RAFT_LISTEN_ADDR")]
    pub raft_listen_addr: Option<SocketAddr>,

    /// Milliseconds a cluster member has to answer another (default 500).
    /// The heartbeat, the time to acknowledge entries and the election
    /// timeout all follow from it. Raise it, on every member alike, when
    /// members are more than about 100 ms apart.
    #[cfg(feature = "raft")]
    #[arg(long, env = "FLUREE_RAFT_RPC_TIMEOUT_MS")]
    pub raft_rpc_timeout_ms: Option<u64>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            config_file: None,
            profile: None,
            listen_addr: server_defaults::DEFAULT_LISTEN_ADDR.parse().unwrap(),
            storage_path: None,
            connection_config: None,
            memory: false,
            memory_displaced: None,
            iceberg_local_roots: None,
            cors_enabled: server_defaults::DEFAULT_CORS_ENABLED,
            indexing_enabled: server_defaults::DEFAULT_INDEXING_ENABLED,
            bm25_auto_sync: server_defaults::DEFAULT_BM25_AUTO_SYNC,
            reasoning_index_auto_refresh: false,
            reindex_min_bytes: server_defaults::DEFAULT_REINDEX_MIN_BYTES,
            reindex_max_bytes: None,
            gc_max_old_indexes: None,
            gc_min_time_mins: None,
            gc_hard_max_old_indexes: None,
            indexer_catchup_interval_secs: server_defaults::DEFAULT_INDEXER_CATCHUP_INTERVAL_SECS,
            index_staging_dir: None,
            orphan_sweep_interval_secs: 0,
            garbage_reconcile_interval_secs: 0,
            retention_interval_secs: 15,
            erasure_prover: None,
            disable_erasure: false,
            erasure_scratch_dir: None,
            erasure_prover_threads: None,
            erasure_prover_timeout_secs: 14_400,
            cache_max_mb: None,
            cache_dictionary_max_mb: None,
            disk_cache_max_mb: None,
            query_result_cache_max_mb: None,
            body_limit: server_defaults::DEFAULT_BODY_LIMIT,
            query_timeout_ms: server_defaults::DEFAULT_QUERY_TIMEOUT_MS,
            graphql_max_depth: server_defaults::DEFAULT_GRAPHQL_MAX_DEPTH,
            graphql_max_complexity: server_defaults::DEFAULT_GRAPHQL_MAX_COMPLEXITY,
            query_min_t_timeout_ms: server_defaults::DEFAULT_QUERY_MIN_T_TIMEOUT_MS,
            max_response_bytes: None,
            multi_query_max_response_bytes: server_defaults::DEFAULT_MULTI_QUERY_MAX_RESPONSE_BYTES,
            stream_heartbeat_ms: server_defaults::DEFAULT_STREAM_HEARTBEAT_MS,
            query_refresh_enabled: server_defaults::DEFAULT_QUERY_REFRESH_ENABLED,
            query_refresh_ttl_ms: server_defaults::DEFAULT_QUERY_REFRESH_TTL_MS,
            import_presign_enabled: false,
            import_direct_max_bytes: 6_291_456,
            import_staging_dir: None,
            import_multipart_threshold_bytes: 5_368_709_120,
            import_multipart_part_size_bytes: 268_435_456,
            log_level: server_defaults::DEFAULT_LOG_LEVEL.to_string(),
            events_auth_mode: EventsAuthMode::None,
            events_auth_audience: None,
            events_auth_trusted_issuers: Vec::new(),
            events_auth_insecure_accept_any_issuer: false,
            // Data auth defaults
            data_auth_mode: DataAuthMode::None,
            data_auth_audience: None,
            data_auth_trusted_issuers: Vec::new(),
            data_auth_policy_authorities: Vec::new(),
            data_auth_default_policy_class: None,
            data_auth_insecure_accept_any_issuer: false,
            // JWKS defaults
            #[cfg(feature = "oidc")]
            jwks_issuers: Vec::new(),
            #[cfg(feature = "oidc")]
            jwks_cache_ttl: server_defaults::DEFAULT_JWKS_CACHE_TTL,
            // Peer mode defaults
            server_role: ServerRole::Transaction,
            tx_server_url: None,
            peer_events_url: None,
            peer_events_token: None,
            peer_subscribe_all: false,
            peer_ledgers: Vec::new(),
            peer_graph_sources: Vec::new(),
            peer_reconnect_initial_ms: server_defaults::DEFAULT_PEER_RECONNECT_INITIAL_MS,
            peer_reconnect_max_ms: server_defaults::DEFAULT_PEER_RECONNECT_MAX_MS,
            peer_reconnect_multiplier: server_defaults::DEFAULT_PEER_RECONNECT_MULTIPLIER,
            // Storage proxy defaults
            storage_proxy_enabled: false,
            storage_proxy_trusted_issuers: Vec::new(),
            storage_proxy_default_identity: None,
            storage_proxy_default_policy_class: None,
            storage_proxy_debug_headers: false,
            storage_proxy_insecure_accept_any_issuer: false,
            // Vended credential defaults
            storage_vend_enabled: false,
            storage_vend_role_arn: None,
            storage_vend_ttl_secs: 900,
            // Peer storage access mode defaults
            storage_access_mode: StorageAccessMode::Shared,
            storage_proxy_token: None,
            storage_proxy_token_file: None,
            // Bolt defaults
            bolt_listen_addr: None,
            bolt_default_db: None,
            // MCP defaults
            mcp_enabled: false,
            mcp_auth_trusted_issuers: Vec::new(),
            mcp_auth_insecure_accept_any_issuer: false,
            mcp_agent_json_max_bytes: server_defaults::DEFAULT_MCP_AGENT_JSON_MAX_BYTES,
            mcp_query_timeout_ms: server_defaults::DEFAULT_MCP_QUERY_TIMEOUT_MS,
            // Admin auth defaults
            admin_auth_mode: AdminAuthMode::None,
            admin_auth_trusted_issuers: Vec::new(),
            admin_auth_insecure_accept_any_issuer: false,
            // Raft defaults
            #[cfg(feature = "raft")]
            raft_enabled: false,
            #[cfg(feature = "raft")]
            raft_node_id: None,
            #[cfg(feature = "raft")]
            raft_storage_path: None,
            #[cfg(feature = "raft")]
            raft_listen_addr: None,
            #[cfg(feature = "raft")]
            raft_rpc_timeout_ms: None,
        }
    }
}

impl ServerConfig {
    /// The retention worker's settings (`--retention-interval-secs`).
    pub fn retention_options(&self) -> fluree_db_api::retention::RetentionOptions {
        fluree_db_api::retention::RetentionOptions {
            interval: std::time::Duration::from_secs(self.retention_interval_secs.max(1)),
            ..Default::default()
        }
    }

    /// How this server proves permanent erasures, if it does: with the
    /// prover `--erasure-prover` names, or one beside this binary or on the
    /// PATH, once it proves an image this release accepts.
    pub fn erasure_config(&self) -> Option<fluree_db_api::retention::erasure::ErasureConfig> {
        use fluree_db_api::retention::erasure::{check_prover, find_prover};
        if self.disable_erasure {
            tracing::info!("permanent erasure disabled (--disable-erasure)");
            return None;
        }
        let Some(command) = find_prover(self.erasure_prover.as_deref()) else {
            tracing::info!(
                "permanent erasure unavailable: no fluree-prover beside this binary or on the \
                 PATH (install it with `fluree prover install`)"
            );
            return None;
        };
        if let Err(why) = check_prover(&command) {
            tracing::warn!("permanent erasure unavailable: {why}");
            return None;
        }
        tracing::info!(prover = %command.display(), "permanent erasure available");
        Some(
            fluree_db_api::retention::erasure::ErasureConfig::subprocess(
                fluree_db_api::retention::erasure::ProverConfig {
                    command,
                    scratch_dir: self
                        .erasure_scratch_dir
                        .clone()
                        .unwrap_or_else(|| std::env::temp_dir().join("fluree-erasure")),
                    threads: self.erasure_prover_threads,
                    niceness: 10,
                    timeout: std::time::Duration::from_secs(self.erasure_prover_timeout_secs),
                },
            ),
        )
    }

    /// `--orphan-sweep-interval-secs`, `None` when off.
    pub fn orphan_sweep_interval(&self) -> Option<std::time::Duration> {
        (self.orphan_sweep_interval_secs > 0)
            .then(|| std::time::Duration::from_secs(self.orphan_sweep_interval_secs))
    }

    /// The background housekeeping these settings ask for.
    pub fn housekeeping_options(&self) -> fluree_db_api::HousekeepingOptions {
        fluree_db_api::HousekeepingOptions {
            orphan_sweep_interval: self.orphan_sweep_interval(),
            reconcile_interval: (self.garbage_reconcile_interval_secs > 0)
                .then(|| std::time::Duration::from_secs(self.garbage_reconcile_interval_secs)),
            ..fluree_db_api::HousekeepingOptions::default()
        }
    }

    /// Create config from CLI args
    pub fn from_args() -> Self {
        Self::parse()
    }

    /// Whether this server is the only process meant to open its storage
    /// root, and so locks it. A shared-storage peer reads its transaction
    /// server's root, and Raft nodes share one payload root, both on
    /// purpose.
    pub fn owns_storage_root(&self) -> bool {
        #[cfg(feature = "raft")]
        if self.raft_enabled {
            return false;
        }
        self.server_role != ServerRole::Peer
    }

    /// The local directory a server it owns would lock: file storage named
    /// by `storage_path`. A connection config's storage is not resolved here.
    pub fn owned_storage_path(&self) -> Option<&Path> {
        if !self.owns_storage_root() || self.memory || self.connection_config.is_some() {
            return None;
        }
        self.storage_path.as_deref()
    }

    /// The storage the server builds from this config, for logs and
    /// `/v1/fluree/stats`. Checked in the order `build_default_fluree` picks.
    pub fn storage_type_str(&self) -> &'static str {
        if self.is_proxy_storage_mode() {
            "proxy"
        } else if self.memory {
            "memory"
        } else if self.connection_config.is_some() {
            "connection-config"
        } else {
            // With no path the server uses `.fluree/storage`.
            "file"
        }
    }

    /// Get the events authentication configuration
    pub fn events_auth(&self) -> EventsAuthConfig {
        EventsAuthConfig {
            mode: self.events_auth_mode,
            audience: self.events_auth_audience.clone(),
            trusted_issuers: self.events_auth_trusted_issuers.clone(),
            insecure_accept_any_issuer: self.events_auth_insecure_accept_any_issuer,
            has_jwks_issuers: self.has_jwks_issuers(),
        }
    }

    /// Whether the data API requires a token while `/events` requires none.
    /// The two are configured separately, so `/events?all=true` then lists
    /// every ledger's nameservice record to anyone. They stay separate on
    /// purpose: query peers subscribe to `/events`, without a token when
    /// events auth is off.
    pub fn events_open_under_data_auth(&self) -> bool {
        self.data_auth_mode == DataAuthMode::Required
            && self.events_auth_mode == EventsAuthMode::None
    }

    /// Get the data API authentication configuration
    pub fn data_auth(&self) -> DataAuthConfig {
        DataAuthConfig {
            mode: self.data_auth_mode,
            audience: self.data_auth_audience.clone(),
            trusted_issuers: self.data_auth_trusted_issuers.clone(),
            policy_authorities: self.data_auth_policy_authorities.clone(),
            default_policy_class: self.data_auth_default_policy_class.clone(),
            insecure_accept_any_issuer: self.data_auth_insecure_accept_any_issuer,
            has_jwks_issuers: self.has_jwks_issuers(),
        }
    }

    /// Check whether any JWKS issuers are configured.
    pub fn has_jwks_issuers(&self) -> bool {
        #[cfg(feature = "oidc")]
        {
            !self.jwks_issuers.is_empty()
        }
        #[cfg(not(feature = "oidc"))]
        {
            false
        }
    }

    /// Parse JWKS issuer configurations from CLI args.
    ///
    /// Each entry is formatted as `issuer_url=jwks_url`.
    /// Returns parsed configs, or an error if any entry is malformed.
    #[cfg(feature = "oidc")]
    pub fn jwks_issuer_configs(&self) -> Result<Vec<crate::jwks::JwksIssuerConfig>, String> {
        let mut configs = Vec::new();
        for entry in &self.jwks_issuers {
            let (issuer, jwks_url) = entry.split_once('=').ok_or_else(|| {
                format!("Invalid --jwks-issuer format: '{entry}'. Expected 'issuer_url=jwks_url'")
            })?;
            if issuer.is_empty() || jwks_url.is_empty() {
                return Err(format!(
                    "Invalid --jwks-issuer format: '{entry}'. Both issuer_url and jwks_url must be non-empty"
                ));
            }
            configs.push(crate::jwks::JwksIssuerConfig {
                issuer: issuer.to_string(),
                jwks_url: jwks_url.to_string(),
            });
        }
        Ok(configs)
    }

    /// Get the storage proxy configuration
    pub fn storage_proxy(&self) -> StorageProxyConfig {
        StorageProxyConfig {
            enabled: self.storage_proxy_enabled,
            trusted_issuers: if self.storage_proxy_trusted_issuers.is_empty() {
                None
            } else {
                Some(self.storage_proxy_trusted_issuers.clone())
            },
            default_identity: self.storage_proxy_default_identity.clone(),
            default_policy_class: self.storage_proxy_default_policy_class.clone(),
            emit_debug_headers: self.storage_proxy_debug_headers,
            insecure_accept_any_issuer: self.storage_proxy_insecure_accept_any_issuer,
            has_jwks_issuers: self.has_jwks_issuers(),
        }
    }

    /// Get the MCP authentication configuration
    pub fn mcp_auth(&self) -> McpAuthConfig {
        McpAuthConfig {
            trusted_issuers: self.mcp_auth_trusted_issuers.clone(),
            insecure_accept_any_issuer: self.mcp_auth_insecure_accept_any_issuer,
            data_auth_mode: self.data_auth_mode,
        }
    }

    /// Get the admin authentication configuration
    pub fn admin_auth(&self) -> AdminAuthConfig {
        AdminAuthConfig {
            mode: self.admin_auth_mode,
            trusted_issuers: self.admin_auth_trusted_issuers.clone(),
            insecure_accept_any_issuer: self.admin_auth_insecure_accept_any_issuer,
            has_jwks_issuers: self.has_jwks_issuers(),
        }
    }

    /// Validate all configuration at startup
    pub fn validate(&self) -> Result<(), String> {
        // Validate JWKS issuer configs (parse early to catch format errors)
        #[cfg(feature = "oidc")]
        {
            self.jwks_issuer_configs()?;
        }

        // Validate events auth
        let events_auth = self.events_auth();
        events_auth.validate()?;

        // Validate data auth
        self.data_auth().validate()?;

        // Validate storage proxy
        self.storage_proxy().validate(&events_auth)?;

        // Validate MCP auth
        self.mcp_auth().validate(self.mcp_enabled, &events_auth)?;

        // Validate admin auth
        self.admin_auth().validate(&events_auth)?;

        // Connection config file must exist if specified
        if let Some(ref path) = self.connection_config {
            if !path.exists() {
                return Err(format!(
                    "connection config file not found: {}",
                    path.display()
                ));
            }
        }

        // `load_and_merge_config` settles `--memory` against a storage path or
        // connection config from other sources; two flags remain a conflict.
        if self.memory && (self.storage_path.is_some() || self.connection_config.is_some()) {
            return Err(
                "--memory cannot be combined with --storage-path or --connection-config"
                    .to_string(),
            );
        }
        // A peer reads the transaction server's storage, which a store local
        // to this process can never be.
        if self.memory && self.server_role == ServerRole::Peer {
            return Err(
                "--memory is not available on a query peer (server_role=peer): a peer \
                 reads the transaction server's storage"
                    .to_string(),
            );
        }

        // Permanent erasure: over file storage, a single node's or a cluster's
        // shared one.
        if self.erasure_prover.is_some() {
            if self.memory || self.connection_config.is_some() || self.is_proxy_storage_mode() {
                return Err(
                    "--erasure-prover needs file storage named by --storage-path".to_string(),
                );
            }
            if self.server_role == ServerRole::Peer {
                return Err("--erasure-prover is not available on a query peer".to_string());
            }
        }

        // Warn if both connection_config and storage_path are set
        if self.connection_config.is_some() && self.storage_path.is_some() {
            tracing::warn!("--storage-path is ignored when --connection-config is set");
        }

        // Storage proxy is only intended for transaction servers (peers consume from it)
        if self.storage_proxy_enabled && self.server_role == ServerRole::Peer {
            return Err(
                "storage_proxy.enabled is only valid for server_role=transaction (not peer)"
                    .to_string(),
            );
        }

        // Raft validation: when enabled, node_id + storage_path +
        // listen_addr must all be set, and proxy storage is
        // incompatible with raft (raft replicates writes via the
        // log; proxy mode forwards to a remote tx server).
        #[cfg(feature = "raft")]
        if self.raft_enabled {
            if self.raft_node_id.is_none() {
                return Err("raft.enabled=true requires --raft-node-id".to_string());
            }
            if self.raft_storage_path.is_none() {
                return Err("raft.enabled=true requires --raft-storage-path".to_string());
            }
            if self.raft_listen_addr.is_none() {
                return Err("raft.enabled=true requires --raft-listen-addr".to_string());
            }
            if let Some(ms) = self.raft_rpc_timeout_ms {
                // Below it a healthy member misses the time while it flushes
                // to disk; above it elections take a minute.
                if !(100..=5000).contains(&ms) {
                    return Err(format!(
                        "--raft-rpc-timeout-ms must be between 100 and 5000, not {ms}"
                    ));
                }
            }
            if self.is_proxy_storage_mode() {
                return Err(
                    "raft.enabled=true is incompatible with storage-access-mode=proxy".to_string(),
                );
            }
            // The log outlives the process; the ledger data it points at
            // would not.
            if self.memory {
                return Err("raft.enabled=true is incompatible with --memory".to_string());
            }
            // Only a cluster member can publish an index: each branch's
            // owner builds its own and publishes it through the leader. A
            // separate indexer process has no way in, so a member that does
            // not index leaves its branches' novelty to grow until writes
            // wait.
            if !self.indexing_enabled {
                return Err(
                    "raft.enabled=true is incompatible with --indexing-enabled=false: \
                     each cluster member indexes the branches it owns, and no process \
                     outside the cluster can publish their indexes"
                        .to_string(),
                );
            }
            // The raft log + snapshot tree (raft_storage_path) and
            // the ledger content store (storage_path) both manage
            // their own directory layouts; overlapping them lets
            // either side blow away the other's files on
            // compaction/eviction, and tends to surface only after a
            // restart corrupts state. Catch the misconfiguration up
            // front rather than mid-recovery. Comparison is lexical
            // (the dirs may not exist yet at validation time, so
            // `canonicalize` would fail); operators using symlink
            // aliasing tricks bypass this knowingly.
            if let (Some(raft_path), Some(storage_path)) =
                (self.raft_storage_path.as_ref(), self.storage_path.as_ref())
            {
                if raft_path == storage_path
                    || raft_path.starts_with(storage_path)
                    || storage_path.starts_with(raft_path)
                {
                    return Err(format!(
                        "raft.storage_path ({}) must not equal or be nested under \
                         storage.path ({}) (or vice versa) — the raft log + state-machine \
                         snapshots and ledger content store need disjoint filesystem subtrees",
                        raft_path.display(),
                        storage_path.display(),
                    ));
                }
            }
        }

        // Peer mode validation
        if self.server_role == ServerRole::Peer {
            // Require transaction server URL
            if self.tx_server_url.is_none() {
                return Err("server_role=peer requires --tx-server-url".to_string());
            }

            // Divergent validation based on storage access mode
            match self.storage_access_mode {
                StorageAccessMode::Shared => {
                    // Shared mode: require either storage path or connection config
                    if self.storage_path.is_none() && self.connection_config.is_none() {
                        return Err(
                            "server_role=peer + storage-access-mode=shared requires --storage-path or --connection-config"
                                .to_string(),
                        );
                    }
                }
                StorageAccessMode::Proxy => {
                    // Proxy mode: require token (inline or file)
                    if self.storage_proxy_token.is_none() && self.storage_proxy_token_file.is_none()
                    {
                        return Err("server_role=peer + storage-access-mode=proxy requires \
                             --storage-proxy-token or --storage-proxy-token-file"
                            .to_string());
                    }
                    // Storage path NOT required in proxy mode (warn if provided)
                    if self.storage_path.is_some() {
                        tracing::warn!("--storage-path is ignored in storage-access-mode=proxy");
                    }
                }
            }

            // Require subscription scope
            if !self.peer_subscribe_all
                && self.peer_ledgers.is_empty()
                && self.peer_graph_sources.is_empty()
            {
                return Err(
                    "server_role=peer requires --peer-subscribe-all or at least one --peer-ledger/--peer-graph-source"
                        .to_string(),
                );
            }

            // Validate reconnect parameters
            if self.peer_reconnect_initial_ms == 0 {
                return Err("peer_reconnect_initial_ms must be > 0".to_string());
            }
            if self.peer_reconnect_max_ms < self.peer_reconnect_initial_ms {
                return Err(
                    "peer_reconnect_max_ms must be >= peer_reconnect_initial_ms".to_string()
                );
            }
            if self.peer_reconnect_multiplier < 1.0 {
                return Err("peer_reconnect_multiplier must be >= 1.0".to_string());
            }
        }

        Ok(())
    }

    /// Get the effective peer events URL
    pub fn peer_events_url(&self) -> Option<String> {
        self.peer_events_url.clone().or_else(|| {
            self.tx_server_url
                .as_ref()
                .map(|base| format!("{base}/v1/fluree/events"))
        })
    }

    /// Load the peer events token, resolving @filepath if needed
    pub fn load_peer_events_token(&self) -> Result<Option<String>, std::io::Error> {
        match &self.peer_events_token {
            Some(token) if token.starts_with('@') => {
                let path = shellexpand(&token[1..]);
                let content = std::fs::read_to_string(path)?;
                Ok(Some(content.trim().to_string()))
            }
            Some(token) => Ok(Some(token.clone())),
            None => Ok(None),
        }
    }

    /// Build peer subscription config
    pub fn peer_subscription(&self) -> PeerSubscription {
        PeerSubscription {
            all: self.peer_subscribe_all,
            ledgers: self.peer_ledgers.clone(),
            graph_sources: self.peer_graph_sources.clone(),
        }
    }

    /// Check if running in peer mode
    pub fn is_peer_mode(&self) -> bool {
        self.server_role == ServerRole::Peer
    }

    /// Check if peer is using proxy storage access mode
    pub fn is_proxy_storage_mode(&self) -> bool {
        self.server_role == ServerRole::Peer && self.storage_access_mode == StorageAccessMode::Proxy
    }

    /// Load the storage proxy token for peer proxy mode.
    ///
    /// Supports:
    /// - Inline token via `--storage-proxy-token`
    /// - Token from file via `--storage-proxy-token-file`
    /// - @filepath syntax in `--storage-proxy-token` (e.g., `@/path/to/token`)
    pub fn load_storage_proxy_token(&self) -> Result<String, std::io::Error> {
        // Try inline token first
        if let Some(token) = &self.storage_proxy_token {
            // Handle @filepath syntax
            if let Some(path) = token.strip_prefix('@') {
                let expanded = shellexpand(path);
                let content = std::fs::read_to_string(&expanded)?;
                return Ok(content.trim().to_string());
            }
            return Ok(token.clone());
        }

        // Try token file
        if let Some(path) = &self.storage_proxy_token_file {
            let content = std::fs::read_to_string(path)?;
            return Ok(content.trim().to_string());
        }

        Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "No storage proxy token configured",
        ))
    }
}

/// Simple shell expansion for ~ in paths
fn shellexpand(path: &str) -> String {
    if path.starts_with("~/") {
        if let Some(home) = std::env::var_os("HOME") {
            return format!("{}{}", home.to_string_lossy(), &path[1..]);
        }
    }
    path.to_string()
}

#[cfg(all(test, feature = "raft"))]
mod raft_validation_tests {
    use super::*;
    use std::net::SocketAddr;
    use std::path::PathBuf;

    fn raft_enabled_base() -> ServerConfig {
        ServerConfig {
            raft_enabled: true,
            raft_node_id: Some(1),
            raft_listen_addr: Some(SocketAddr::from(([127, 0, 0, 1], 9001))),
            ..Default::default()
        }
    }

    /// A cluster's members prove erasures over their shared file storage:
    /// a named prover is taken; one over other storage is not.
    #[test]
    fn a_cluster_member_takes_a_named_prover_over_file_storage() {
        let mut cfg = raft_enabled_base();
        cfg.storage_path = Some(PathBuf::from("/srv/fluree/data"));
        cfg.raft_storage_path = Some(PathBuf::from("/srv/fluree/raft"));
        cfg.erasure_prover = Some(PathBuf::from("/opt/fluree/fluree-prover"));
        cfg.validate().expect("a named prover on a cluster member");
        cfg.memory = true;
        cfg.validate().expect_err("not without file storage");
    }

    #[test]
    fn rejects_an_rpc_timeout_no_cluster_can_run_on() {
        let mut cfg = raft_enabled_base();
        cfg.storage_path = Some(PathBuf::from("/srv/fluree/data"));
        cfg.raft_storage_path = Some(PathBuf::from("/srv/fluree/raft"));
        for (ms, accepted) in [
            (0, false),
            (99, false),
            (100, true),
            (5000, true),
            (5001, false),
        ] {
            cfg.raft_rpc_timeout_ms = Some(ms);
            assert_eq!(cfg.validate().is_ok(), accepted, "{ms} ms");
        }
    }

    #[test]
    fn rejects_equal_raft_and_storage_paths() {
        let mut cfg = raft_enabled_base();
        cfg.storage_path = Some(PathBuf::from("/var/lib/fluree"));
        cfg.raft_storage_path = Some(PathBuf::from("/var/lib/fluree"));
        let err = cfg.validate().expect_err("must reject identical paths");
        assert!(
            err.contains("raft.storage_path") && err.contains("storage.path"),
            "unexpected error message: {err}"
        );
    }

    #[test]
    fn rejects_raft_nested_under_storage() {
        let mut cfg = raft_enabled_base();
        cfg.storage_path = Some(PathBuf::from("/var/lib/fluree"));
        cfg.raft_storage_path = Some(PathBuf::from("/var/lib/fluree/raft"));
        let err = cfg.validate().expect_err("must reject nested raft path");
        assert!(err.contains("disjoint"), "unexpected error message: {err}");
    }

    #[test]
    fn rejects_storage_nested_under_raft() {
        let mut cfg = raft_enabled_base();
        cfg.raft_storage_path = Some(PathBuf::from("/srv/raft"));
        cfg.storage_path = Some(PathBuf::from("/srv/raft/data"));
        let err = cfg.validate().expect_err("must reject nested storage path");
        assert!(err.contains("disjoint"), "unexpected error message: {err}");
    }

    #[test]
    fn accepts_disjoint_paths() {
        let mut cfg = raft_enabled_base();
        cfg.storage_path = Some(PathBuf::from("/var/lib/fluree/data"));
        cfg.raft_storage_path = Some(PathBuf::from("/var/lib/fluree/raft"));
        cfg.validate()
            .expect("sibling dirs should validate cleanly");
    }

    #[test]
    fn rejects_raft_with_memory_storage() {
        let mut cfg = raft_enabled_base();
        cfg.raft_storage_path = Some(PathBuf::from("/srv/raft"));
        cfg.memory = true;
        let err = cfg.validate().expect_err("the log would outlive the data");
        assert!(err.contains("--memory"), "unexpected error message: {err}");
    }

    #[test]
    fn rejects_raft_without_indexing() {
        let mut cfg = raft_enabled_base();
        cfg.raft_storage_path = Some(PathBuf::from("/srv/raft"));
        cfg.indexing_enabled = false;
        let err = cfg
            .validate()
            .expect_err("no process outside the cluster can publish its indexes");
        assert!(
            err.contains("--indexing-enabled=false"),
            "unexpected error message: {err}"
        );
    }

    #[test]
    fn accepts_raft_without_local_storage_path() {
        // Connection-config-driven deployments don't set
        // `storage_path` at all — the disjoint check should noop.
        let mut cfg = raft_enabled_base();
        cfg.raft_storage_path = Some(PathBuf::from("/var/lib/fluree/raft"));
        cfg.storage_path = None;
        cfg.validate()
            .expect("missing storage_path should skip the disjoint check");
    }
}

#[cfg(all(test, unix))]
mod erasure_prover_tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    /// A stand-in prover printing `id` for `--image-id`.
    fn fake(dir: &std::path::Path, id: &str) -> PathBuf {
        let path = dir.join("fluree-prover");
        std::fs::write(&path, format!("#!/bin/sh\necho '{id}'\n")).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    /// The server proves with a prover of this release, and with none when
    /// erasure is disabled, the prover is of another release, or missing.
    #[test]
    fn the_server_proves_only_with_a_prover_of_this_release() {
        let dir = tempfile::tempdir().unwrap();
        let pinned = fluree_db_api::retention::erasure::REDACT_IMAGE_IDS[0]
            .iter()
            .map(|w| format!("{w:#010x}"))
            .collect::<Vec<_>>()
            .join(" ");
        let config = |prover: PathBuf, disable_erasure| ServerConfig {
            erasure_prover: Some(prover),
            disable_erasure,
            ..Default::default()
        };
        let ours = fake(dir.path(), &pinned);
        assert!(config(ours.clone(), false).erasure_config().is_some());
        assert!(config(ours, true).erasure_config().is_none());
        let other = tempfile::tempdir().unwrap();
        assert!(config(fake(other.path(), "0x00000001"), false)
            .erasure_config()
            .is_none());
        assert!(config(dir.path().join("missing"), false)
            .erasure_config()
            .is_none());
    }
}

#[cfg(test)]
mod gc_retention_flag_tests {
    use super::*;
    use clap::CommandFactory;

    /// First hop of the env → `ServerConfig` → `FlureeBuilder` →
    /// `IndexerConfig` path: the flags parse, the ceiling is unset unless
    /// asked for, and each flag carries its documented env name.
    /// The on-by-default switches can be turned off from the command line.
    #[test]
    fn default_on_switches_take_an_explicit_value() {
        let parse = |args: &[&str]| {
            let cfg = ServerConfig::try_parse_from(
                std::iter::once("fluree-server").chain(args.iter().copied()),
            )
            .expect("flags parse");
            (cfg.cors_enabled, cfg.indexing_enabled)
        };
        assert_eq!(parse(&[]), (true, true));
        assert_eq!(
            parse(&["--cors-enabled", "--indexing-enabled"]),
            (true, true)
        );
        assert_eq!(
            parse(&["--cors-enabled=false", "--indexing-enabled=off"]),
            (false, false)
        );
        assert_eq!(
            parse(&["--cors-enabled=0", "--indexing-enabled=true"]),
            (false, true)
        );
        assert!(ServerConfig::try_parse_from(["fluree-server", "--cors-enabled=maybe"]).is_err());
    }

    #[test]
    fn gc_retention_flags_parse_and_name_their_env_vars() {
        let cfg = ServerConfig::try_parse_from([
            "fluree-server",
            "--gc-max-old-indexes",
            "3",
            "--gc-min-time-mins",
            "45",
            "--gc-hard-max-old-indexes",
            "12",
        ])
        .expect("flags parse");
        assert_eq!(cfg.gc_max_old_indexes, Some(3));
        assert_eq!(cfg.gc_min_time_mins, Some(45));
        assert_eq!(cfg.gc_hard_max_old_indexes, Some(12));

        let unset = ServerConfig::try_parse_from(["fluree-server"]).expect("no flags parse");
        assert_eq!(
            unset.gc_hard_max_old_indexes, None,
            "unset leaves the indexer's default"
        );

        let cmd = ServerConfig::command();
        let env_of = |id: &str| {
            cmd.get_arguments()
                .find(|a| a.get_id() == id)
                .unwrap_or_else(|| panic!("{id} is a ServerConfig arg"))
                .get_env()
                .map(|e| e.to_string_lossy().into_owned())
        };
        assert_eq!(
            env_of("gc_max_old_indexes").as_deref(),
            Some("FLUREE_GC_MAX_OLD_INDEXES")
        );
        assert_eq!(
            env_of("gc_min_time_mins").as_deref(),
            Some("FLUREE_GC_MIN_TIME_MINS")
        );
        assert_eq!(
            env_of("gc_hard_max_old_indexes").as_deref(),
            Some("FLUREE_GC_HARD_MAX_OLD_INDEXES")
        );
    }
}

#[cfg(test)]
mod storage_selection_tests {
    use super::*;
    use clap::CommandFactory;

    /// Names the storage `build_default_fluree` builds: memory only with
    /// `--memory`, and file storage when no path is given.
    #[test]
    fn storage_type_str_names_the_built_storage() {
        let with = |set: fn(&mut ServerConfig)| {
            let mut config = ServerConfig::default();
            set(&mut config);
            config.storage_type_str()
        };
        assert_eq!(with(|_| {}), "file");
        assert_eq!(with(|c| c.storage_path = Some("/data".into())), "file");
        assert_eq!(
            with(|c| c.connection_config = Some("/conn.jsonld".into())),
            "connection-config"
        );
        assert_eq!(with(|c| c.memory = true), "memory");
        assert_eq!(
            with(|c| {
                c.server_role = ServerRole::Peer;
                c.storage_access_mode = StorageAccessMode::Proxy;
            }),
            "proxy"
        );
    }

    #[test]
    fn memory_flag_parses_and_names_its_env_var() {
        let parse = |args: &[&str]| {
            ServerConfig::try_parse_from(
                std::iter::once("fluree-server").chain(args.iter().copied()),
            )
            .expect("flags parse")
            .memory
        };
        assert!(!parse(&[]));
        assert!(parse(&["--memory"]));
        assert!(!parse(&["--memory=false"]));

        let cmd = ServerConfig::command();
        let env = cmd
            .get_arguments()
            .find(|a| a.get_id() == "memory")
            .and_then(|a| a.get_env())
            .map(|e| e.to_string_lossy().into_owned());
        assert_eq!(env.as_deref(), Some("FLUREE_MEMORY_STORAGE"));
    }

    #[test]
    fn memory_with_a_storage_path_does_not_validate() {
        let config = ServerConfig {
            memory: true,
            storage_path: Some("/data".into()),
            ..Default::default()
        };
        let err = config.validate().expect_err("contradictory storage");
        assert!(err.contains("--memory"), "{err}");
    }

    #[test]
    fn memory_on_a_query_peer_does_not_validate() {
        let config = ServerConfig {
            memory: true,
            server_role: ServerRole::Peer,
            ..Default::default()
        };
        let err = config
            .validate()
            .expect_err("a peer cannot share a memory store");
        assert!(err.contains("query peer"), "{err}");
    }
}

#[cfg(test)]
mod policy_authority_tests {
    use super::*;

    #[test]
    fn policy_authority_also_establishes_issuer_trust() {
        let config = DataAuthConfig {
            mode: DataAuthMode::Required,
            audience: Some("db".into()),
            policy_authorities: vec!["did:key:app".into()],
            ..Default::default()
        };
        assert!(config.validate().is_ok());
        assert!(config.is_issuer_trusted("did:key:app"));
        assert!(!config.is_issuer_trusted("did:key:other"));
    }

    #[test]
    fn policy_authorities_require_an_audience_even_with_development_issuer_trust() {
        let mut config = DataAuthConfig {
            policy_authorities: vec!["did:key:gateway".into()],
            insecure_accept_any_issuer: true,
            ..Default::default()
        };
        assert!(config.validate().is_err());
        config.audience = Some(String::new());
        assert!(config.validate().is_err());
        config.audience = Some("production-data".into());
        assert!(config.validate().is_ok());
    }
}

#[cfg(test)]
mod mcp_auth_tests {
    use super::*;

    #[test]
    fn events_left_open_under_required_data_auth_is_flagged() {
        let config = |data_auth_mode, events_auth_mode| ServerConfig {
            events_auth_mode,
            data_auth_mode,
            ..Default::default()
        };
        assert!(config(DataAuthMode::Required, EventsAuthMode::None).events_open_under_data_auth());
        for (data, events) in [
            (DataAuthMode::Required, EventsAuthMode::Required),
            (DataAuthMode::Required, EventsAuthMode::Optional),
            (DataAuthMode::Optional, EventsAuthMode::None),
            (DataAuthMode::None, EventsAuthMode::None),
        ] {
            assert!(
                !config(data, events).events_open_under_data_auth(),
                "{data:?} data auth, {events:?} events auth"
            );
        }
    }

    #[test]
    fn mcp_runs_tokenless_only_without_data_auth_or_an_mcp_issuer() {
        let no_events = EventsAuthConfig::default();
        let open = McpAuthConfig::default();
        assert!(!open.token_required(&no_events));
        assert!(
            open.validate(true, &no_events).is_ok(),
            "--mcp-enabled alone"
        );

        let with_issuer = McpAuthConfig {
            trusted_issuers: vec!["did:key:mcp".into()],
            ..Default::default()
        };
        assert!(with_issuer.token_required(&no_events));

        let insecure = McpAuthConfig {
            insecure_accept_any_issuer: true,
            ..Default::default()
        };
        assert!(insecure.token_required(&no_events));

        let events = EventsAuthConfig {
            trusted_issuers: vec!["did:key:events".into()],
            ..Default::default()
        };
        assert!(
            open.token_required(&events),
            "events issuers are MCP's fallback"
        );

        for mode in [DataAuthMode::Optional, DataAuthMode::Required] {
            let guarded = McpAuthConfig {
                data_auth_mode: mode,
                ..Default::default()
            };
            assert!(guarded.token_required(&no_events));
            assert!(
                guarded.validate(true, &no_events).is_err(),
                "{mode:?} data auth needs an MCP issuer"
            );
            assert!(guarded.validate(false, &no_events).is_ok());
        }
    }
}

#[cfg(test)]
mod reasoning_worker_flag_tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn reasoning_maintenance_is_opt_in() {
        assert!(!ServerConfig::default().reasoning_index_auto_refresh);
        let config =
            ServerConfig::try_parse_from(["fluree-server", "--reasoning-index-auto-refresh"])
                .unwrap();
        assert!(config.reasoning_index_auto_refresh);
        let command = ServerConfig::command();
        let flag = command
            .get_arguments()
            .find(|arg| arg.get_id() == "reasoning_index_auto_refresh")
            .unwrap();
        assert_eq!(
            flag.get_env().unwrap(),
            "FLUREE_REASONING_INDEX_AUTO_REFRESH"
        );
    }
}
