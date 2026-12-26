//! Configuration file support for Fluree server.
//!
//! Loads server configuration from `.fluree/config.toml` (or JSON), merges with
//! CLI args and environment variables. The config file is shared with the Fluree CLI;
//! server-specific settings live under the `[server]` TOML section.
//!
//! ## Precedence (highest to lowest)
//!
//! 1. CLI arguments
//! 2. Environment variables
//! 3. Profile overlay (`[profiles.<name>.server]`)
//! 4. Config file (`[server]`)
//! 5. Hardcoded defaults

use clap::ArgMatches;
use fluree_db_api::server_defaults::{self, FLUREE_DIR};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use tracing::{debug, info, warn};

use crate::config::{
    AdminAuthMode, DataAuthMode, EventsAuthMode, ServerConfig, ServerRole, StorageAccessMode,
};

// ---------------------------------------------------------------------------
// File config serde types (all Option — absence means "not set in file")
// ---------------------------------------------------------------------------

/// Top-level config file structure. CLI sections (remotes, upstreams, etc.) are
/// ignored via `#[serde(default)]`; only `server` and `profiles` are read.
#[derive(Debug, Default, Deserialize, Serialize)]
pub struct FlureeFileConfig {
    /// Server configuration section `[server]`
    #[serde(default)]
    pub server: Option<ServerFileConfig>,

    /// Profile overrides `[profiles.<name>]`
    #[serde(default)]
    pub profiles: Option<HashMap<String, ProfileConfig>>,
    // CLI-managed sections — ignored by the server but tolerated during parse.
    // Using `flatten` with `deny_unknown_fields` would break, so we just skip them.
}

/// A named profile containing server overrides.
#[derive(Debug, Default, Deserialize, Serialize)]
pub struct ProfileConfig {
    /// Server overrides for this profile `[profiles.<name>.server]`
    #[serde(default)]
    pub server: Option<ServerFileConfig>,
}

/// The `[server]` section. Every field is `Option` so the file only needs to
/// contain values the user wants to set.
#[derive(Debug, Default, Clone, Deserialize, Serialize)]
pub struct ServerFileConfig {
    pub listen_addr: Option<String>,
    pub storage_path: Option<String>,
    pub connection_config: Option<String>,
    pub log_level: Option<String>,
    pub cors_enabled: Option<bool>,
    pub body_limit: Option<usize>,
    pub query_timeout_ms: Option<u64>,
    pub query_min_t_timeout_ms: Option<u64>,
    pub max_response_bytes: Option<usize>,
    pub multi_query_max_response_bytes: Option<usize>,
    pub graphql_max_depth: Option<usize>,
    pub graphql_max_complexity: Option<usize>,
    pub cache_max_mb: Option<usize>,
    pub cache_dictionary_max_mb: Option<usize>,
    pub disk_cache_max_mb: Option<usize>,
    pub query_result_cache_max_mb: Option<usize>,

    /// Colon-separated absolute directories under which catalog-less Iceberg
    /// tables may be read from the local filesystem. Absent disables them.
    pub iceberg_local_roots: Option<String>,

    /// `[server.query_refresh]`
    #[serde(default)]
    pub query_refresh: Option<QueryRefreshFileConfig>,

    /// `[server.indexing]`
    #[serde(default)]
    pub indexing: Option<IndexingFileConfig>,

    /// `[server.auth]`
    #[serde(default)]
    pub auth: Option<AuthFileConfig>,

    /// `[server.peer]`
    #[serde(default)]
    pub peer: Option<PeerFileConfig>,

    /// `[server.mcp]`
    #[serde(default)]
    pub mcp: Option<McpFileConfig>,

    /// `[server.bolt]` — Bolt protocol listener (Neo4j drivers). Only
    /// consumed when the `bolt` feature is built; deserializes silently
    /// when the feature is off so configs are portable.
    #[serde(default)]
    pub bolt: Option<BoltFileConfig>,

    /// `[server.storage_proxy]`
    #[serde(default)]
    pub storage_proxy: Option<StorageProxyFileConfig>,

    /// `[server.raft]` — Raft cluster mode (replicated writes).
    /// Only consumed when the `raft` feature is built; deserializes
    /// silently when the feature is off so configs are portable.
    #[serde(default)]
    pub raft: Option<RaftFileConfig>,
}

/// Raft cluster mode settings. Mirrors the
/// `--raft-*` CLI flags. All fields are optional in the file; the
/// CLI overlay decides which are required at validation time.
#[derive(Debug, Default, Clone, Deserialize, Serialize)]
pub struct RaftFileConfig {
    pub enabled: Option<bool>,
    pub node_id: Option<u64>,
    pub storage_path: Option<String>,
    pub listen_addr: Option<String>,
}

/// Bolt protocol listener settings. Mirrors the `--bolt-*` CLI flags.
#[derive(Debug, Default, Clone, Deserialize, Serialize)]
pub struct BoltFileConfig {
    pub listen_addr: Option<String>,
    pub default_db: Option<String>,
}

#[derive(Debug, Default, Clone, Deserialize, Serialize)]
pub struct IndexingFileConfig {
    pub enabled: Option<bool>,
    pub reindex_min_bytes: Option<usize>,
    pub reindex_max_bytes: Option<usize>,
    /// How often to re-sweep for stalled ledgers, in seconds. `0` disables the
    /// re-sweep; the start-up sweep always runs.
    pub indexer_catchup_interval_secs: Option<u64>,
    /// Directory index builds stage in; see `--index-staging-dir`.
    pub index_staging_dir: Option<String>,
    /// How often to sweep storage for instance folders no ledger references,
    /// in seconds. `0` never does.
    pub orphan_sweep_interval_secs: Option<u64>,
    /// How often to reconcile each ledger's commit and transaction files in
    /// the background, in seconds. `0` never does.
    pub garbage_reconcile_interval_secs: Option<u64>,
    /// How often the retention worker runs a pass over TTL-enabled ledgers,
    /// in seconds.
    pub retention_interval_secs: Option<u64>,
    /// Keep BM25 full-text indexes current automatically.
    pub bm25_auto_sync: Option<bool>,
    /// Maintain registered reasoning indexes automatically (default false).
    pub reasoning_index_auto_refresh: Option<bool>,
    /// Old index versions to retain before GC.
    pub gc_max_old_indexes: Option<u32>,
    /// Minimum age in minutes before an index version can be collected.
    pub gc_min_time_mins: Option<u32>,
    /// Version ceiling past which the age guard is overridden. Unset means no
    /// ceiling.
    pub gc_hard_max_old_indexes: Option<u32>,
}

#[derive(Debug, Default, Clone, Deserialize, Serialize)]
pub struct QueryRefreshFileConfig {
    pub enabled: Option<bool>,
    pub ttl_ms: Option<u64>,
}

#[derive(Debug, Default, Clone, Deserialize, Serialize)]
pub struct AuthFileConfig {
    /// `[server.auth.events]`
    #[serde(default)]
    pub events: Option<AuthEndpointFileConfig>,
    /// `[server.auth.data]`
    #[serde(default)]
    pub data: Option<DataAuthFileConfig>,
    /// `[server.auth.admin]`
    #[serde(default)]
    pub admin: Option<AuthEndpointFileConfig>,
    /// `[server.auth.jwks]`
    #[serde(default)]
    pub jwks: Option<JwksFileConfig>,
}

#[derive(Debug, Default, Clone, Deserialize, Serialize)]
pub struct AuthEndpointFileConfig {
    pub mode: Option<String>,
    pub audience: Option<String>,
    pub trusted_issuers: Option<Vec<String>>,
}

#[derive(Debug, Default, Clone, Deserialize, Serialize)]
pub struct DataAuthFileConfig {
    pub policy_authorities: Option<Vec<String>>,
    /// Where each session value comes from, as for `--data-auth-session-value`.
    pub session_values: Option<Vec<crate::session::SessionValueSource>>,
    pub mode: Option<String>,
    pub audience: Option<String>,
    pub trusted_issuers: Option<Vec<String>>,
    pub default_policy_class: Option<String>,
}

#[derive(Debug, Default, Clone, Deserialize, Serialize)]
pub struct JwksFileConfig {
    pub issuers: Option<Vec<String>>,
    pub cache_ttl: Option<u64>,
}

#[derive(Debug, Default, Clone, Deserialize, Serialize)]
pub struct PeerFileConfig {
    pub role: Option<String>,
    pub tx_server_url: Option<String>,
    pub events_url: Option<String>,
    pub events_token: Option<String>,
    pub subscribe_all: Option<bool>,
    pub ledgers: Option<Vec<String>>,
    pub graph_sources: Option<Vec<String>>,
    /// `[server.peer.reconnect]`
    #[serde(default)]
    pub reconnect: Option<PeerReconnectFileConfig>,
    pub storage_access_mode: Option<String>,
    pub storage_proxy_token: Option<String>,
    pub storage_proxy_token_file: Option<String>,
}

#[derive(Debug, Default, Clone, Deserialize, Serialize)]
pub struct PeerReconnectFileConfig {
    pub initial_ms: Option<u64>,
    pub max_ms: Option<u64>,
    pub multiplier: Option<f64>,
}

#[derive(Debug, Default, Clone, Deserialize, Serialize)]
pub struct McpFileConfig {
    pub enabled: Option<bool>,
    pub auth_trusted_issuers: Option<Vec<String>>,
    /// Byte budget for the MCP `sparql_query` Agent JSON envelope.
    pub agent_json_max_bytes: Option<usize>,
    /// Query timeout for MCP `sparql_query`, in milliseconds.
    pub query_timeout_ms: Option<u64>,
}

#[derive(Debug, Default, Clone, Deserialize, Serialize)]
pub struct StorageProxyFileConfig {
    pub enabled: Option<bool>,
    pub trusted_issuers: Option<Vec<String>>,
    pub default_identity: Option<String>,
    pub default_policy_class: Option<String>,
    pub debug_headers: Option<bool>,
}

// ---------------------------------------------------------------------------
// Config file loading
// ---------------------------------------------------------------------------

/// Load a config file from the given path. Detects format by extension:
/// `.json` → JSON, everything else → TOML.
pub fn load_config(path: &Path) -> Result<FlureeFileConfig, ConfigFileError> {
    let content = std::fs::read_to_string(path).map_err(|e| ConfigFileError::Io {
        path: path.to_path_buf(),
        source: e,
    })?;

    if content.trim().is_empty() {
        return Ok(FlureeFileConfig::default());
    }

    let is_json = path
        .extension()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("json") || ext.eq_ignore_ascii_case("jsonld"));

    if is_json {
        // For .jsonld files, validate the @context using the JSON-LD library
        if path
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("jsonld"))
        {
            if let Ok(raw) = serde_json::from_str::<serde_json::Value>(&content) {
                if let Err(e) = fluree_db_api::server_defaults::validate_jsonld_context(&raw) {
                    warn!(path = %path.display(), error = %e, "JSON-LD config context validation issue");
                }
            }
        }

        serde_json::from_str(&content).map_err(|e| ConfigFileError::Parse {
            path: path.to_path_buf(),
            detail: e.to_string(),
        })
    } else {
        toml::from_str(&content).map_err(|e| ConfigFileError::Parse {
            path: path.to_path_buf(),
            detail: e.to_string(),
        })
    }
}

/// Errors from config file loading.
#[derive(Debug, thiserror::Error)]
pub enum ConfigFileError {
    #[error("Failed to read config file {path}: {source}")]
    Io {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("Failed to parse config file {path}: {detail}")]
    Parse { path: PathBuf, detail: String },
    #[error("Profile '{name}' not found in config file")]
    ProfileNotFound { name: String },
    #[error("Invalid config value: {0}")]
    InvalidValue(String),
}

// ---------------------------------------------------------------------------
// Config file discovery
// ---------------------------------------------------------------------------

/// Find a config file in a directory using the shared detection logic.
/// Logs a warning if both TOML and JSON-LD configs exist.
fn find_config_in_dir(dir: &Path) -> Option<PathBuf> {
    let detection = server_defaults::detect_config_in_dir(dir)?;
    if detection.both_exist {
        warn!(
            dir = %dir.display(),
            "Both config.toml and config.jsonld found; using config.toml"
        );
    }
    Some(detection.path)
}

/// Resolve the config file path.
///
/// 1. Use explicit `--config` override if provided
/// 2. Walk up from cwd looking for `.fluree/config.toml` or `.fluree/config.jsonld`
/// 3. Check `~/.fluree/config.{toml,jsonld}` as global fallback
///
/// Returns `None` if no config file is found (this is not an error).
pub fn resolve_config_path(explicit: Option<&Path>) -> Option<PathBuf> {
    if let Some(p) = explicit {
        // Explicit path: a file, a directory containing config, or the
        // parent of a .fluree/ directory.
        if p.is_file() {
            return Some(p.to_path_buf());
        }
        if p.is_dir() {
            if let Some(found) = find_config_in_dir(p) {
                return Some(found);
            }
        }
        return find_config_in_dir(&p.join(FLUREE_DIR));
    }

    // Walk up from cwd looking for .fluree/config.{toml,jsonld}
    if let Ok(cwd) = std::env::current_dir() {
        let mut current = cwd.to_path_buf();
        loop {
            let fluree_subdir = current.join(FLUREE_DIR);
            if let Some(found) = find_config_in_dir(&fluree_subdir) {
                return Some(found);
            }
            if !current.pop() {
                break;
            }
        }
    }

    // Global fallback: $FLUREE_HOME or platform config dir
    if let Some(global) = global_config_dir() {
        if let Some(found) = find_config_in_dir(&global) {
            return Some(found);
        }
    }

    None
}

/// Resolve the global Fluree config directory.
///
/// Delegates to [`FlureeDir::global()`] for `$FLUREE_HOME` / platform dir
/// resolution, then returns the config directory component.
fn global_config_dir() -> Option<PathBuf> {
    server_defaults::FlureeDir::global().map(|d| d.config_dir().to_path_buf())
}

// ---------------------------------------------------------------------------
// Deep merge (profile overlay onto base)
// ---------------------------------------------------------------------------

/// Deep-merge `overlay` onto `base` using a serde JSON round-trip.
///
/// Both structs are serialized to `serde_json::Value`, recursively merged
/// (overlay non-null values win, null/absent = inherit from base), then
/// deserialized back to `ServerFileConfig`.
///
/// This eliminates manual per-field merge logic: adding a new `Option<T>`
/// field to any config struct automatically works in merge with zero
/// additional code. The one-time startup cost of the JSON round-trip is
/// negligible.
pub fn deep_merge(base: &mut ServerFileConfig, overlay: &ServerFileConfig) {
    let mut base_json = serde_json::to_value(&*base).expect("ServerFileConfig is serializable");
    let overlay_json = serde_json::to_value(overlay).expect("ServerFileConfig is serializable");

    merge_json_values(&mut base_json, &overlay_json);

    *base = serde_json::from_value(base_json).expect("merged value is valid ServerFileConfig");
}

/// Recursively merge `overlay` into `base`.
///
/// - **Objects**: recurse into matching keys; new keys in overlay are inserted.
/// - **Other types**: overlay replaces base when overlay is non-null.
/// - **Null overlay**: base is preserved (null = "not set in this layer").
fn merge_json_values(base: &mut serde_json::Value, overlay: &serde_json::Value) {
    match (base, overlay) {
        (serde_json::Value::Object(base_map), serde_json::Value::Object(overlay_map)) => {
            for (key, overlay_val) in overlay_map {
                if overlay_val.is_null() {
                    continue;
                }
                if let Some(base_val) = base_map.get_mut(key) {
                    merge_json_values(base_val, overlay_val);
                } else {
                    base_map.insert(key.clone(), overlay_val.clone());
                }
            }
        }
        (base, overlay) if !overlay.is_null() => {
            *base = overlay.clone();
        }
        _ => {} // overlay is null — keep base
    }
}

// ---------------------------------------------------------------------------
// Apply file config to ServerConfig (value_source gating)
// ---------------------------------------------------------------------------

/// All clap arg IDs referenced by `apply_to_server_config`.
///
/// This list is validated by `test_config_file_arg_ids_match_server_config`
/// to ensure every ID actually exists in `ServerConfig`'s clap definition.
/// When adding new config file fields, add the arg ID here AND in the
/// `apply_to_server_config` function body.
pub const CONFIG_FILE_ARG_IDS: &[&str] = &[
    "listen_addr",
    "storage_path",
    "connection_config",
    "log_level",
    "cors_enabled",
    "body_limit",
    "query_timeout_ms",
    "query_min_t_timeout_ms",
    "max_response_bytes",
    "multi_query_max_response_bytes",
    "graphql_max_depth",
    "graphql_max_complexity",
    "query_refresh_enabled",
    "query_refresh_ttl_ms",
    "cache_max_mb",
    "cache_dictionary_max_mb",
    "disk_cache_max_mb",
    "query_result_cache_max_mb",
    "iceberg_local_roots",
    "indexing_enabled",
    "bm25_auto_sync",
    "reasoning_index_auto_refresh",
    "reindex_min_bytes",
    "reindex_max_bytes",
    "indexer_catchup_interval_secs",
    "index_staging_dir",
    "orphan_sweep_interval_secs",
    "garbage_reconcile_interval_secs",
    "retention_interval_secs",
    "gc_max_old_indexes",
    "gc_min_time_mins",
    "gc_hard_max_old_indexes",
    "events_auth_mode",
    "events_auth_audience",
    "events_auth_trusted_issuers",
    "data_auth_mode",
    "data_auth_audience",
    "data_auth_trusted_issuers",
    "data_auth_policy_authorities",
    "data_auth_session_values",
    "data_auth_default_policy_class",
    "admin_auth_mode",
    "admin_auth_trusted_issuers",
    "server_role",
    "tx_server_url",
    "peer_events_url",
    "peer_events_token",
    "peer_subscribe_all",
    "peer_ledgers",
    "peer_graph_sources",
    "storage_access_mode",
    "storage_proxy_token",
    "storage_proxy_token_file",
    "peer_reconnect_initial_ms",
    "peer_reconnect_max_ms",
    "peer_reconnect_multiplier",
    "bolt_listen_addr",
    "bolt_default_db",
    "mcp_enabled",
    "mcp_auth_trusted_issuers",
    "mcp_agent_json_max_bytes",
    "mcp_query_timeout_ms",
    "storage_proxy_enabled",
    "storage_proxy_trusted_issuers",
    "storage_proxy_default_identity",
    "storage_proxy_default_policy_class",
    "storage_proxy_debug_headers",
];

/// Arg IDs that are only available when the `oidc` feature is enabled.
#[cfg(feature = "oidc")]
pub const CONFIG_FILE_ARG_IDS_OIDC: &[&str] = &["jwks_issuers", "jwks_cache_ttl"];

/// Apply config file values to a `ServerConfig`, but only for fields where
/// the user did NOT provide a CLI argument or environment variable.
///
/// Uses clap's `value_source` to determine whether each field came from
/// an explicit user input (CLI/env) or a default.
pub fn apply_to_server_config(
    file: &ServerFileConfig,
    config: &mut ServerConfig,
    matches: &ArgMatches,
) {
    use clap::parser::ValueSource;

    // Helper: returns true if the field was NOT explicitly set (i.e., is using default).
    // For scalar fields with `default_value`, value_source is Some(DefaultValue).
    // For Vec/Option fields without defaults, value_source is None.
    let is_default = |arg_name: &str| -> bool {
        matches!(
            matches.value_source(arg_name),
            None | Some(ValueSource::DefaultValue)
        )
    };

    // --- Top-level scalars ---
    // NOTE: clap derive uses the field name (underscores) as the arg ID,
    // NOT the kebab-case long flag name. Using hyphens here would panic in
    // debug builds and silently return None in release builds.
    if is_default("listen_addr") {
        if let Some(ref addr_str) = file.listen_addr {
            if let Ok(addr) = addr_str.parse::<SocketAddr>() {
                config.listen_addr = addr;
            } else {
                warn!(
                    value = addr_str,
                    "Invalid listen_addr in config file, ignoring"
                );
            }
        }
    }
    if is_default("storage_path") {
        if let Some(ref path) = file.storage_path {
            config.storage_path = Some(PathBuf::from(path));
        }
    }
    if is_default("connection_config") {
        if let Some(ref path) = file.connection_config {
            config.connection_config = Some(PathBuf::from(path));
        }
    }
    if is_default("log_level") {
        if let Some(ref level) = file.log_level {
            config.log_level = level.clone();
        }
    }
    if is_default("cors_enabled") {
        if let Some(v) = file.cors_enabled {
            config.cors_enabled = v;
        }
    }
    if is_default("body_limit") {
        if let Some(v) = file.body_limit {
            config.body_limit = v;
        }
    }
    if is_default("query_timeout_ms") {
        if let Some(v) = file.query_timeout_ms {
            config.query_timeout_ms = v;
        }
    }
    if is_default("query_min_t_timeout_ms") {
        if let Some(v) = file.query_min_t_timeout_ms {
            config.query_min_t_timeout_ms = v;
        }
    }
    if is_default("max_response_bytes") {
        if let Some(v) = file.max_response_bytes {
            config.max_response_bytes = Some(v);
        }
    }
    if is_default("multi_query_max_response_bytes") {
        if let Some(v) = file.multi_query_max_response_bytes {
            config.multi_query_max_response_bytes = v;
        }
    }
    if is_default("graphql_max_depth") {
        if let Some(v) = file.graphql_max_depth {
            config.graphql_max_depth = v;
        }
    }
    if is_default("graphql_max_complexity") {
        if let Some(v) = file.graphql_max_complexity {
            config.graphql_max_complexity = v;
        }
    }
    if is_default("cache_max_mb") {
        if let Some(v) = file.cache_max_mb {
            config.cache_max_mb = Some(v);
        }
    }
    if is_default("cache_dictionary_max_mb") {
        if let Some(v) = file.cache_dictionary_max_mb {
            config.cache_dictionary_max_mb = Some(v);
        }
    }
    if is_default("disk_cache_max_mb") {
        if let Some(v) = file.disk_cache_max_mb {
            config.disk_cache_max_mb = Some(v);
        }
    }
    if is_default("query_result_cache_max_mb") {
        if let Some(v) = file.query_result_cache_max_mb {
            config.query_result_cache_max_mb = Some(v);
        }
    }
    if is_default("iceberg_local_roots") {
        if let Some(ref v) = file.iceberg_local_roots {
            config.iceberg_local_roots = Some(v.clone());
        }
    }

    // --- Query-time refresh ---
    if let Some(ref refresh) = file.query_refresh {
        if is_default("query_refresh_enabled") {
            if let Some(v) = refresh.enabled {
                config.query_refresh_enabled = v;
            }
        }
        if is_default("query_refresh_ttl_ms") {
            if let Some(v) = refresh.ttl_ms {
                config.query_refresh_ttl_ms = v;
            }
        }
    }

    // --- Indexing ---
    if let Some(ref idx) = file.indexing {
        if is_default("indexing_enabled") {
            if let Some(v) = idx.enabled {
                config.indexing_enabled = v;
            }
        }
        if is_default("reasoning_index_auto_refresh") {
            if let Some(v) = idx.reasoning_index_auto_refresh {
                config.reasoning_index_auto_refresh = v;
            }
        }
        if is_default("bm25_auto_sync") {
            if let Some(v) = idx.bm25_auto_sync {
                config.bm25_auto_sync = v;
            }
        }
        if is_default("reindex_min_bytes") {
            if let Some(v) = idx.reindex_min_bytes {
                config.reindex_min_bytes = v;
            }
        }
        if is_default("reindex_max_bytes") {
            if let Some(v) = idx.reindex_max_bytes {
                config.reindex_max_bytes = Some(v);
            }
        }
        if is_default("indexer_catchup_interval_secs") {
            if let Some(v) = idx.indexer_catchup_interval_secs {
                config.indexer_catchup_interval_secs = v;
            }
        }
        if is_default("index_staging_dir") {
            if let Some(ref v) = idx.index_staging_dir {
                config.index_staging_dir = Some(PathBuf::from(v));
            }
        }
        if is_default("orphan_sweep_interval_secs") {
            if let Some(v) = idx.orphan_sweep_interval_secs {
                config.orphan_sweep_interval_secs = v;
            }
        }
        if is_default("garbage_reconcile_interval_secs") {
            if let Some(v) = idx.garbage_reconcile_interval_secs {
                config.garbage_reconcile_interval_secs = v;
            }
        }
        if is_default("retention_interval_secs") {
            if let Some(v) = idx.retention_interval_secs {
                config.retention_interval_secs = v;
            }
        }
        if is_default("gc_max_old_indexes") {
            if let Some(v) = idx.gc_max_old_indexes {
                config.gc_max_old_indexes = Some(v);
            }
        }
        if is_default("gc_min_time_mins") {
            if let Some(v) = idx.gc_min_time_mins {
                config.gc_min_time_mins = Some(v);
            }
        }
        if is_default("gc_hard_max_old_indexes") {
            if let Some(v) = idx.gc_hard_max_old_indexes {
                config.gc_hard_max_old_indexes = Some(v);
            }
        }
    }

    // --- Auth: events ---
    if let Some(ref auth) = file.auth {
        if let Some(ref events) = auth.events {
            if is_default("events_auth_mode") {
                if let Some(ref mode) = events.mode {
                    if let Some(m) = parse_events_auth_mode(mode) {
                        config.events_auth_mode = m;
                    }
                }
            }
            if is_default("events_auth_audience") {
                if let Some(ref v) = events.audience {
                    config.events_auth_audience = Some(v.clone());
                }
            }
            if is_default("events_auth_trusted_issuers") {
                if let Some(ref v) = events.trusted_issuers {
                    config.events_auth_trusted_issuers = v.clone();
                }
            }
        }

        // --- Auth: data ---
        if let Some(ref data) = auth.data {
            if is_default("data_auth_mode") {
                if let Some(ref mode) = data.mode {
                    if let Some(m) = parse_data_auth_mode(mode) {
                        config.data_auth_mode = m;
                    }
                }
            }
            if is_default("data_auth_audience") {
                if let Some(ref v) = data.audience {
                    config.data_auth_audience = Some(v.clone());
                }
            }
            if is_default("data_auth_trusted_issuers") {
                if let Some(ref v) = data.trusted_issuers {
                    config.data_auth_trusted_issuers = v.clone();
                }
            }
            if is_default("data_auth_policy_authorities") {
                if let Some(ref v) = data.policy_authorities {
                    config.data_auth_policy_authorities = v.clone();
                }
            }
            if is_default("data_auth_session_values") {
                if let Some(ref v) = data.session_values {
                    config.data_auth_session_values = v.clone();
                }
            }
            if is_default("data_auth_default_policy_class") {
                if let Some(ref v) = data.default_policy_class {
                    config.data_auth_default_policy_class = Some(v.clone());
                }
            }
        }

        // --- Auth: admin ---
        if let Some(ref admin) = auth.admin {
            if is_default("admin_auth_mode") {
                if let Some(ref mode) = admin.mode {
                    if let Some(m) = parse_admin_auth_mode(mode) {
                        config.admin_auth_mode = m;
                    }
                }
            }
            if is_default("admin_auth_trusted_issuers") {
                if let Some(ref v) = admin.trusted_issuers {
                    config.admin_auth_trusted_issuers = v.clone();
                }
            }
        }

        // --- Auth: jwks ---
        #[cfg(feature = "oidc")]
        if let Some(ref jwks) = auth.jwks {
            if is_default("jwks_issuers") {
                if let Some(ref v) = jwks.issuers {
                    config.jwks_issuers = v.clone();
                }
            }
            if is_default("jwks_cache_ttl") {
                if let Some(v) = jwks.cache_ttl {
                    config.jwks_cache_ttl = v;
                }
            }
        }
    }

    // --- Peer ---
    if let Some(ref peer) = file.peer {
        if is_default("server_role") {
            if let Some(ref role) = peer.role {
                if let Some(r) = parse_server_role(role) {
                    config.server_role = r;
                }
            }
        }
        if is_default("tx_server_url") {
            if let Some(ref v) = peer.tx_server_url {
                config.tx_server_url = Some(v.clone());
            }
        }
        if is_default("peer_events_url") {
            if let Some(ref v) = peer.events_url {
                config.peer_events_url = Some(v.clone());
            }
        }
        if is_default("peer_events_token") {
            if let Some(ref v) = peer.events_token {
                match server_defaults::resolve_at_filepath(v) {
                    Ok(resolved) => {
                        if server_defaults::is_plaintext_secret(v) {
                            warn!(
                                "peer.events_token is stored as plaintext in the config file. \
                                 Consider using @filepath (e.g. \"@/etc/fluree/token.jwt\") \
                                 or the FLUREE_PEER_EVENTS_TOKEN env var instead."
                            );
                        }
                        config.peer_events_token = Some(resolved);
                    }
                    Err(e) => {
                        warn!(
                            field = "peer.events_token",
                            error = %e,
                            "Failed to read @filepath for peer events token"
                        );
                    }
                }
            }
        }
        if is_default("peer_subscribe_all") {
            if let Some(v) = peer.subscribe_all {
                config.peer_subscribe_all = v;
            }
        }
        if is_default("peer_ledgers") {
            if let Some(ref v) = peer.ledgers {
                config.peer_ledgers = v.clone();
            }
        }
        if is_default("peer_graph_sources") {
            if let Some(ref v) = peer.graph_sources {
                config.peer_graph_sources = v.clone();
            }
        }
        if is_default("storage_access_mode") {
            if let Some(ref mode) = peer.storage_access_mode {
                if let Some(m) = parse_storage_access_mode(mode) {
                    config.storage_access_mode = m;
                }
            }
        }
        if is_default("storage_proxy_token") {
            if let Some(ref v) = peer.storage_proxy_token {
                match server_defaults::resolve_at_filepath(v) {
                    Ok(resolved) => {
                        if server_defaults::is_plaintext_secret(v) {
                            warn!(
                                "peer.storage_proxy_token is stored as plaintext in the config file. \
                                 Consider using @filepath (e.g. \"@/etc/fluree/token.jwt\") \
                                 or the FLUREE_STORAGE_PROXY_TOKEN env var instead."
                            );
                        }
                        config.storage_proxy_token = Some(resolved);
                    }
                    Err(e) => {
                        warn!(
                            field = "peer.storage_proxy_token",
                            error = %e,
                            "Failed to read @filepath for storage proxy token"
                        );
                    }
                }
            }
        }
        if is_default("storage_proxy_token_file") {
            if let Some(ref v) = peer.storage_proxy_token_file {
                config.storage_proxy_token_file = Some(PathBuf::from(v));
            }
        }

        // Peer reconnect
        if let Some(ref reconnect) = peer.reconnect {
            if is_default("peer_reconnect_initial_ms") {
                if let Some(v) = reconnect.initial_ms {
                    config.peer_reconnect_initial_ms = v;
                }
            }
            if is_default("peer_reconnect_max_ms") {
                if let Some(v) = reconnect.max_ms {
                    config.peer_reconnect_max_ms = v;
                }
            }
            if is_default("peer_reconnect_multiplier") {
                if let Some(v) = reconnect.multiplier {
                    config.peer_reconnect_multiplier = v;
                }
            }
        }
    }

    // --- MCP ---
    if let Some(ref mcp) = file.mcp {
        if is_default("mcp_enabled") {
            if let Some(v) = mcp.enabled {
                config.mcp_enabled = v;
            }
        }
        if is_default("mcp_auth_trusted_issuers") {
            if let Some(ref v) = mcp.auth_trusted_issuers {
                config.mcp_auth_trusted_issuers = v.clone();
            }
        }
        if is_default("mcp_agent_json_max_bytes") {
            if let Some(v) = mcp.agent_json_max_bytes {
                config.mcp_agent_json_max_bytes = v;
            }
        }
        if is_default("mcp_query_timeout_ms") {
            if let Some(v) = mcp.query_timeout_ms {
                config.mcp_query_timeout_ms = v;
            }
        }
    }

    // --- Bolt ---
    if let Some(ref bolt) = file.bolt {
        if is_default("bolt_listen_addr") {
            if let Some(ref addr_str) = bolt.listen_addr {
                if let Ok(addr) = addr_str.parse::<SocketAddr>() {
                    config.bolt_listen_addr = Some(addr);
                } else {
                    warn!(
                        value = addr_str,
                        "Invalid bolt listen_addr in config file, ignoring"
                    );
                }
            }
        }
        if is_default("bolt_default_db") {
            if let Some(ref v) = bolt.default_db {
                config.bolt_default_db = Some(v.clone());
            }
        }
    }

    // --- Storage proxy ---
    if let Some(ref sp) = file.storage_proxy {
        if is_default("storage_proxy_enabled") {
            if let Some(v) = sp.enabled {
                config.storage_proxy_enabled = v;
            }
        }
        if is_default("storage_proxy_trusted_issuers") {
            if let Some(ref v) = sp.trusted_issuers {
                config.storage_proxy_trusted_issuers = v.clone();
            }
        }
        if is_default("storage_proxy_default_identity") {
            if let Some(ref v) = sp.default_identity {
                config.storage_proxy_default_identity = Some(v.clone());
            }
        }
        if is_default("storage_proxy_default_policy_class") {
            if let Some(ref v) = sp.default_policy_class {
                config.storage_proxy_default_policy_class = Some(v.clone());
            }
        }
        if is_default("storage_proxy_debug_headers") {
            if let Some(v) = sp.debug_headers {
                config.storage_proxy_debug_headers = v;
            }
        }
    }

    // --- Raft ---
    #[cfg(feature = "raft")]
    if let Some(ref raft) = file.raft {
        if is_default("raft_enabled") {
            if let Some(v) = raft.enabled {
                config.raft_enabled = v;
            }
        }
        if is_default("raft_node_id") {
            if let Some(v) = raft.node_id {
                config.raft_node_id = Some(v);
            }
        }
        if is_default("raft_storage_path") {
            if let Some(ref v) = raft.storage_path {
                config.raft_storage_path = Some(PathBuf::from(v));
            }
        }
        if is_default("raft_listen_addr") {
            if let Some(ref addr_str) = raft.listen_addr {
                match addr_str.parse::<SocketAddr>() {
                    Ok(addr) => config.raft_listen_addr = Some(addr),
                    Err(_) => warn!(
                        value = addr_str,
                        "Invalid raft.listen_addr in config file, ignoring"
                    ),
                }
            }
        }
    }
    #[cfg(not(feature = "raft"))]
    {
        let _ = &file.raft;
    }
}

// ---------------------------------------------------------------------------
// Enum parsers (string → enum for config file values)
// ---------------------------------------------------------------------------

fn parse_events_auth_mode(s: &str) -> Option<EventsAuthMode> {
    match s.to_lowercase().as_str() {
        "none" => Some(EventsAuthMode::None),
        "optional" => Some(EventsAuthMode::Optional),
        "required" => Some(EventsAuthMode::Required),
        _ => {
            warn!(value = s, "Invalid events auth mode in config file");
            None
        }
    }
}

fn parse_data_auth_mode(s: &str) -> Option<DataAuthMode> {
    match s.to_lowercase().as_str() {
        "none" => Some(DataAuthMode::None),
        "optional" => Some(DataAuthMode::Optional),
        "required" => Some(DataAuthMode::Required),
        _ => {
            warn!(value = s, "Invalid data auth mode in config file");
            None
        }
    }
}

fn parse_admin_auth_mode(s: &str) -> Option<AdminAuthMode> {
    match s.to_lowercase().as_str() {
        "none" => Some(AdminAuthMode::None),
        "required" => Some(AdminAuthMode::Required),
        _ => {
            warn!(value = s, "Invalid admin auth mode in config file");
            None
        }
    }
}

fn parse_server_role(s: &str) -> Option<ServerRole> {
    match s.to_lowercase().as_str() {
        "transaction" => Some(ServerRole::Transaction),
        "peer" => Some(ServerRole::Peer),
        _ => {
            warn!(value = s, "Invalid server role in config file");
            None
        }
    }
}

fn parse_storage_access_mode(s: &str) -> Option<StorageAccessMode> {
    match s.to_lowercase().as_str() {
        "shared" => Some(StorageAccessMode::Shared),
        "proxy" => Some(StorageAccessMode::Proxy),
        _ => {
            warn!(value = s, "Invalid storage access mode in config file");
            None
        }
    }
}

// ---------------------------------------------------------------------------
// Top-level entry point: load config file and merge into ServerConfig
// ---------------------------------------------------------------------------

/// Returns `true` if the user explicitly requested a config file or profile,
/// meaning config-loading errors should be fatal rather than warnings.
pub fn config_error_is_fatal(config: &ServerConfig) -> bool {
    config.config_file.is_some() || config.profile.is_some()
}

/// Load the config file (if found) and merge its values into `config`,
/// respecting the precedence: CLI > env > profile > file > defaults.
pub fn load_and_merge_config(
    config: &mut ServerConfig,
    matches: &ArgMatches,
) -> Result<(), ConfigFileError> {
    let merged = merge_config_file(config, matches);
    settle_memory_storage(config, matches);
    merged
}

/// `--memory` and a storage path or connection config choose the same thing,
/// so the higher-precedence source wins. Memory comes only from a flag or
/// `FLUREE_MEMORY_STORAGE`; when both sides are flags they are left for
/// [`ServerConfig::validate`] to reject. What memory displaces is recorded in
/// [`ServerConfig::memory_displaced`]: this runs before logging starts, so the
/// server warns about it at startup instead.
fn settle_memory_storage(config: &mut ServerConfig, matches: &ArgMatches) {
    use clap::parser::ValueSource;

    if !config.memory {
        return;
    }
    let from_flag = |id: &str| matches.value_source(id) == Some(ValueSource::CommandLine);
    let other_from_flag = (config.storage_path.is_some() && from_flag("storage_path"))
        || (config.connection_config.is_some() && from_flag("connection_config"));
    match (from_flag("memory"), other_from_flag) {
        (true, true) => {}
        (false, true) => config.memory = false,
        (_, false) => {
            let displaced: Vec<String> = [
                config
                    .storage_path
                    .take()
                    .map(|p| format!("storage path {}", p.display())),
                config
                    .connection_config
                    .take()
                    .map(|p| format!("connection config {}", p.display())),
            ]
            .into_iter()
            .flatten()
            .collect();
            if !displaced.is_empty() {
                config.memory_displaced = Some(displaced.join(" and "));
            }
        }
    }
}

fn merge_config_file(
    config: &mut ServerConfig,
    matches: &ArgMatches,
) -> Result<(), ConfigFileError> {
    let config_path = resolve_config_path(config.config_file.as_deref());

    // A config file the caller named but that isn't there is an error, not a
    // silent fall-back to defaults (callers treat it as fatal).
    if let (None, Some(explicit)) = (&config_path, &config.config_file) {
        return Err(ConfigFileError::Io {
            path: explicit.clone(),
            source: std::io::Error::new(std::io::ErrorKind::NotFound, "no config file found"),
        });
    }

    let Some(path) = config_path else {
        debug!("No config file found, using CLI args and defaults only");
        return Ok(());
    };

    info!(path = %path.display(), "Loading configuration file");

    let file_config = load_config(&path)?;

    let mut server_section = file_config.server.unwrap_or_default();

    // Apply profile overlay if --profile is specified
    if let Some(ref profile_name) = config.profile {
        if let Some(ref profiles) = file_config.profiles {
            if let Some(profile) = profiles.get(profile_name) {
                if let Some(ref overlay) = profile.server {
                    info!(profile = profile_name, "Applying configuration profile");
                    deep_merge(&mut server_section, overlay);
                }
            } else {
                return Err(ConfigFileError::ProfileNotFound {
                    name: profile_name.clone(),
                });
            }
        } else {
            return Err(ConfigFileError::ProfileNotFound {
                name: profile_name.clone(),
            });
        }
    }

    apply_to_server_config(&server_section, config, matches);

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn policy_authorities_load_from_toml_and_cli_overrides_the_whole_list() {
        use clap::{CommandFactory, FromArgMatches};

        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("fluree.toml");
        std::fs::write(
            &path,
            r#"
            [server.auth.data]
            mode = "required"
            audience = "file-audience"
            trusted_issuers = ["did:key:file"]
            policy_authorities = ["did:key:file"]
        "#,
        )
        .unwrap();
        let section = load_config(&path).unwrap().server.unwrap();
        for (args, authorities, audience) in [
            (vec!["fluree-server"], vec!["did:key:file"], "file-audience"),
            (
                vec![
                    "fluree-server",
                    "--data-auth-policy-authority",
                    "did:key:cli-1",
                    "--data-auth-policy-authority",
                    "did:key:cli-2",
                    "--data-auth-audience",
                    "cli-audience",
                ],
                vec!["did:key:cli-1", "did:key:cli-2"],
                "cli-audience",
            ),
        ] {
            let matches = ServerConfig::command().try_get_matches_from(args).unwrap();
            let mut config = ServerConfig::from_arg_matches(&matches).unwrap();
            apply_to_server_config(&section, &mut config, &matches);
            let data = config.data_auth();
            assert_eq!(data.policy_authorities, authorities);
            assert_eq!(data.audience.as_deref(), Some(audience));
            assert_eq!(data.trusted_issuers, ["did:key:file"]);
            assert!(data.validate().is_ok());
        }
    }

    /// The dictionary allowance comes from the config file unless the
    /// command line sets it.
    #[test]
    fn the_dictionary_allowance_settles_by_source() {
        use clap::{CommandFactory, FromArgMatches};

        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("config.toml");
        std::fs::write(&path, "[server]\ncache_dictionary_max_mb = 3000\n").unwrap();
        let section = load_config(&path).unwrap().server.unwrap();
        for (args, expected) in [
            (vec!["fluree-server"], Some(3000)),
            (
                vec!["fluree-server", "--cache-dictionary-max-mb", "1000"],
                Some(1000),
            ),
        ] {
            let matches = ServerConfig::command().try_get_matches_from(args).unwrap();
            let mut config = ServerConfig::from_arg_matches(&matches).unwrap();
            apply_to_server_config(&section, &mut config, &matches);
            assert_eq!(config.cache_dictionary_max_mb, expected);
        }
    }

    /// The index staging directory comes from `[server.indexing]` unless the
    /// command line sets it.
    #[test]
    fn the_index_staging_dir_settles_by_source() {
        use clap::{CommandFactory, FromArgMatches};

        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("config.toml");
        std::fs::write(
            &path,
            "[server.indexing]\nindex_staging_dir = \"/from/file\"\n",
        )
        .unwrap();
        let section = load_config(&path).unwrap().server.unwrap();
        for (args, expected) in [
            (vec!["fluree-server"], "/from/file"),
            (
                vec!["fluree-server", "--index-staging-dir", "/from/flag"],
                "/from/flag",
            ),
        ] {
            let matches = ServerConfig::command().try_get_matches_from(args).unwrap();
            let mut config = ServerConfig::from_arg_matches(&matches).unwrap();
            apply_to_server_config(&section, &mut config, &matches);
            assert_eq!(config.index_staging_dir, Some(PathBuf::from(expected)));
        }
    }

    /// An explicit `--config-file` is loaded (it was once ignored with a
    /// warning), and one that doesn't exist is an error.
    #[test]
    fn explicit_config_file_is_loaded_or_fails() {
        use clap::{CommandFactory, FromArgMatches};

        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("custom.toml");
        std::fs::write(&path, "[server]\nstorage_path = \"/from/file\"\n").unwrap();
        let load = |file: &Path| {
            let args = ["fluree-server", "--config-file", file.to_str().unwrap()];
            let matches = ServerConfig::command().try_get_matches_from(args).unwrap();
            let mut config = ServerConfig::from_arg_matches(&matches).unwrap();
            load_and_merge_config(&mut config, &matches).map(|()| config.storage_path)
        };
        assert_eq!(load(&path).unwrap(), Some(PathBuf::from("/from/file")));
        assert!(load(&tmp.path().join("missing.toml")).is_err());
    }

    /// `--memory` and a storage path or connection config settle by source:
    /// flag, then environment, then config file.
    #[test]
    fn memory_settles_against_other_storage_by_source() {
        use clap::{CommandFactory, FromArgMatches};

        // Only this test reads these names, so setting them races nothing.
        const MEMORY_ENV: &str = "FLUREE_TEST_SETTLE_MEMORY";
        const PATH_ENV: &str = "FLUREE_TEST_SETTLE_STORAGE_PATH";

        let tmp = tempfile::tempdir().unwrap();
        let with_storage = tmp.path().join("storage.toml");
        std::fs::write(
            &with_storage,
            "[server]\nstorage_path = \"/from/file\"\n\
             connection_config = \"/from/file.jsonld\"\n",
        )
        .unwrap();
        let empty = tmp.path().join("empty.toml");
        std::fs::write(&empty, "[server]\n").unwrap();

        let settle = |file: &Path, args: &[&str], env: &[(&str, &str)]| {
            for (var, value) in env {
                std::env::set_var(var, value);
            }
            let matches = ServerConfig::command()
                .mut_arg("memory", |a| a.env(MEMORY_ENV))
                .mut_arg("storage_path", |a| a.env(PATH_ENV))
                .try_get_matches_from(
                    ["fluree-server", "--config-file", file.to_str().unwrap()]
                        .into_iter()
                        .chain(args.iter().copied()),
                )
                .unwrap();
            for (var, _) in env {
                std::env::remove_var(var);
            }
            let mut config = ServerConfig::from_arg_matches(&matches).unwrap();
            load_and_merge_config(&mut config, &matches).unwrap();
            config
        };
        let memory_only = |c: &ServerConfig| {
            c.memory && c.storage_path.is_none() && c.connection_config.is_none()
        };

        // The flag beats the file and the environment, and records what it
        // displaced so startup can warn.
        let over_file = settle(&with_storage, &["--memory"], &[]);
        assert!(memory_only(&over_file));
        assert_eq!(
            over_file.memory_displaced.as_deref(),
            Some("storage path /from/file and connection config /from/file.jsonld")
        );
        assert!(memory_only(&settle(
            &empty,
            &["--memory"],
            &[(PATH_ENV, "/from/env")]
        )));
        // The environment beats the file, and ties with a storage path from
        // the environment go to memory.
        assert!(memory_only(&settle(
            &with_storage,
            &[],
            &[(MEMORY_ENV, "true")]
        )));
        assert!(memory_only(&settle(
            &empty,
            &[],
            &[(MEMORY_ENV, "true"), (PATH_ENV, "/from/env")]
        )));
        // Nothing configured, nothing displaced.
        assert_eq!(settle(&empty, &["--memory"], &[]).memory_displaced, None);
        // A storage path flag beats memory from the environment.
        let flagged = settle(
            &empty,
            &["--storage-path", "/from/flag"],
            &[(MEMORY_ENV, "true")],
        );
        assert!(!flagged.memory);
        assert_eq!(flagged.memory_displaced, None);
        assert_eq!(flagged.storage_path, Some(PathBuf::from("/from/flag")));
        // Two flags are left in place for `validate` to reject.
        let both = settle(&empty, &["--memory", "--storage-path", "/from/flag"], &[]);
        assert!(both.memory && both.storage_path.is_some());
        assert!(both.validate().is_err());
    }

    #[test]
    fn test_load_toml_with_server_section() {
        let toml = r#"
[[remotes]]
name = "origin"
type = "Http"
base_url = "http://localhost:8090/fluree"

[server]
listen_addr = "127.0.0.1:9090"
storage_path = "/var/lib/fluree"
log_level = "debug"
cors_enabled = false
query_min_t_timeout_ms = 5000
cache_max_mb = 5000

[server.query_refresh]
enabled = true
ttl_ms = 200

[server.indexing]
enabled = true
reasoning_index_auto_refresh = true
reindex_min_bytes = 200000
reindex_max_bytes = 2000000
gc_max_old_indexes = 3
gc_min_time_mins = 45
gc_hard_max_old_indexes = 12

[server.auth.events]
mode = "required"
trusted_issuers = ["did:key:z6MkTest"]

[server.auth.data]
mode = "optional"
default_policy_class = "ex:DefaultPolicy"
"#;

        let config: FlureeFileConfig = toml::from_str(toml).unwrap();
        let server = config.server.unwrap();
        assert_eq!(server.listen_addr.as_deref(), Some("127.0.0.1:9090"));
        assert_eq!(server.storage_path.as_deref(), Some("/var/lib/fluree"));
        assert_eq!(server.log_level.as_deref(), Some("debug"));
        assert_eq!(server.cors_enabled, Some(false));
        assert_eq!(server.query_min_t_timeout_ms, Some(5000));
        assert_eq!(server.cache_max_mb, Some(5000));

        let refresh = server.query_refresh.unwrap();
        assert_eq!(refresh.enabled, Some(true));
        assert_eq!(refresh.ttl_ms, Some(200));

        let idx = server.indexing.unwrap();
        assert_eq!(idx.enabled, Some(true));
        assert_eq!(idx.reasoning_index_auto_refresh, Some(true));
        assert_eq!(idx.reindex_min_bytes, Some(200_000));
        assert_eq!(idx.reindex_max_bytes, Some(2_000_000));
        assert_eq!(idx.gc_max_old_indexes, Some(3));
        assert_eq!(idx.gc_min_time_mins, Some(45));
        assert_eq!(idx.gc_hard_max_old_indexes, Some(12));

        let auth = server.auth.unwrap();
        let events = auth.events.unwrap();
        assert_eq!(events.mode.as_deref(), Some("required"));
        assert_eq!(
            events.trusted_issuers,
            Some(vec!["did:key:z6MkTest".to_string()])
        );

        let data = auth.data.unwrap();
        assert_eq!(data.mode.as_deref(), Some("optional"));
        assert_eq!(
            data.default_policy_class.as_deref(),
            Some("ex:DefaultPolicy")
        );
    }

    #[test]
    fn test_load_json_config() {
        let json = r#"{
            "server": {
                "listen_addr": "0.0.0.0:7070",
                "indexing": {
                    "enabled": true
                }
            },
            "profiles": {
                "dev": {
                    "server": {
                        "log_level": "debug"
                    }
                }
            }
        }"#;

        let config: FlureeFileConfig = serde_json::from_str(json).unwrap();
        let server = config.server.unwrap();
        assert_eq!(server.listen_addr.as_deref(), Some("0.0.0.0:7070"));
        assert_eq!(server.indexing.unwrap().enabled, Some(true));

        let profiles = config.profiles.unwrap();
        let dev = profiles.get("dev").unwrap();
        let dev_server = dev.server.as_ref().unwrap();
        assert_eq!(dev_server.log_level.as_deref(), Some("debug"));
    }

    #[test]
    fn test_deep_merge_profile() {
        let mut base = ServerFileConfig {
            listen_addr: Some("0.0.0.0:8090".into()),
            log_level: Some("info".into()),
            indexing: Some(IndexingFileConfig {
                enabled: Some(false),
                reindex_min_bytes: Some(100_000),
                indexer_catchup_interval_secs: None,
                index_staging_dir: None,
                orphan_sweep_interval_secs: None,
                garbage_reconcile_interval_secs: None,
                retention_interval_secs: None,
                reindex_max_bytes: Some(1_000_000),
                bm25_auto_sync: None,
                reasoning_index_auto_refresh: None,
                gc_max_old_indexes: Some(5),
                gc_min_time_mins: None,
                gc_hard_max_old_indexes: None,
            }),
            ..Default::default()
        };

        let overlay = ServerFileConfig {
            log_level: Some("debug".into()),
            indexing: Some(IndexingFileConfig {
                enabled: Some(true),
                reindex_min_bytes: None, // should NOT override
                indexer_catchup_interval_secs: None,
                index_staging_dir: None,
                orphan_sweep_interval_secs: None,
                garbage_reconcile_interval_secs: None,
                retention_interval_secs: None,
                reindex_max_bytes: None, // should NOT override
                bm25_auto_sync: None,
                reasoning_index_auto_refresh: None,
                gc_max_old_indexes: None, // should NOT override
                gc_min_time_mins: None,
                gc_hard_max_old_indexes: Some(40),
            }),
            ..Default::default()
        };

        deep_merge(&mut base, &overlay);

        // listen_addr unchanged (overlay had None)
        assert_eq!(base.listen_addr.as_deref(), Some("0.0.0.0:8090"));
        // log_level overridden
        assert_eq!(base.log_level.as_deref(), Some("debug"));
        // indexing.enabled overridden
        let idx = base.indexing.unwrap();
        assert_eq!(idx.enabled, Some(true));
        // indexing thresholds NOT overridden (overlay had None)
        assert_eq!(idx.reindex_min_bytes, Some(100_000));
        assert_eq!(idx.reindex_max_bytes, Some(1_000_000));
        // GC retention merges per field the same way
        assert_eq!(idx.gc_max_old_indexes, Some(5));
        assert_eq!(idx.gc_hard_max_old_indexes, Some(40));
    }

    #[test]
    fn test_empty_config_file() {
        let config: FlureeFileConfig = toml::from_str("").unwrap();
        assert!(config.server.is_none());
        assert!(config.profiles.is_none());
    }

    #[test]
    fn test_cli_only_sections_ignored() {
        // A file with only CLI sections should parse fine (server is None)
        let toml = r#"
[[remotes]]
name = "origin"
type = "Http"
base_url = "http://localhost:8090/fluree"

[[upstreams]]
local_alias = "mydb:main"
remote = "origin"
remote_alias = "mydb:main"
auto_pull = true
"#;

        let config: FlureeFileConfig = toml::from_str(toml).unwrap();
        assert!(config.server.is_none());
    }

    #[test]
    fn test_load_jsonld_config_with_context() {
        // @context is silently ignored by serde — config values parse normally
        let json = r#"{
            "@context": {
                "@vocab": "https://ns.flur.ee/config#"
            },
            "_comment": "Test config",
            "server": {
                "listen_addr": "0.0.0.0:7070",
                "indexing": {
                    "enabled": true
                }
            },
            "profiles": {
                "dev": {
                    "server": {
                        "log_level": "debug"
                    }
                }
            }
        }"#;

        let config: FlureeFileConfig = serde_json::from_str(json).unwrap();
        let server = config.server.unwrap();
        assert_eq!(server.listen_addr.as_deref(), Some("0.0.0.0:7070"));
        assert_eq!(server.indexing.unwrap().enabled, Some(true));

        let profiles = config.profiles.unwrap();
        let dev = profiles.get("dev").unwrap();
        let dev_server = dev.server.as_ref().unwrap();
        assert_eq!(dev_server.log_level.as_deref(), Some("debug"));
    }

    /// Exercises deep merge across multiple nested sections (auth, peer,
    /// storage_proxy) to verify the serde-based merge handles deeply nested
    /// Option fields correctly.
    #[test]
    fn test_deep_merge_nested_sections() {
        let mut base = ServerFileConfig {
            listen_addr: Some("0.0.0.0:8090".into()),
            auth: Some(AuthFileConfig {
                events: Some(AuthEndpointFileConfig {
                    mode: Some("none".into()),
                    audience: Some("base-audience".into()),
                    trusted_issuers: Some(vec!["issuer-a".into()]),
                }),
                data: Some(DataAuthFileConfig {
                    mode: Some("optional".into()),
                    default_policy_class: Some("ex:BasePolicy".into()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            peer: Some(PeerFileConfig {
                role: Some("transaction".into()),
                reconnect: Some(PeerReconnectFileConfig {
                    initial_ms: Some(1000),
                    max_ms: Some(30000),
                    multiplier: Some(2.0),
                }),
                ..Default::default()
            }),
            storage_proxy: Some(StorageProxyFileConfig {
                enabled: Some(false),
                debug_headers: Some(false),
                ..Default::default()
            }),
            ..Default::default()
        };

        // Overlay: override some nested fields, leave others untouched
        let overlay = ServerFileConfig {
            auth: Some(AuthFileConfig {
                events: Some(AuthEndpointFileConfig {
                    mode: Some("required".into()),
                    audience: None,        // should NOT override
                    trusted_issuers: None, // should NOT override
                }),
                data: None, // entire data section absent — should NOT override
                admin: Some(AuthEndpointFileConfig {
                    mode: Some("required".into()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            peer: Some(PeerFileConfig {
                role: Some("peer".into()),
                reconnect: Some(PeerReconnectFileConfig {
                    max_ms: Some(60000),
                    ..Default::default() // initial_ms and multiplier should NOT override
                }),
                ..Default::default()
            }),
            storage_proxy: Some(StorageProxyFileConfig {
                enabled: Some(true),
                // debug_headers absent — should NOT override
                ..Default::default()
            }),
            ..Default::default()
        };

        deep_merge(&mut base, &overlay);

        // listen_addr: unchanged (overlay had None)
        assert_eq!(base.listen_addr.as_deref(), Some("0.0.0.0:8090"));

        // auth.events: mode overridden, audience and trusted_issuers preserved
        let auth = base.auth.as_ref().unwrap();
        let events = auth.events.as_ref().unwrap();
        assert_eq!(events.mode.as_deref(), Some("required"));
        assert_eq!(events.audience.as_deref(), Some("base-audience"));
        assert_eq!(
            events.trusted_issuers.as_deref(),
            Some(vec!["issuer-a".to_string()].as_slice())
        );

        // auth.data: entirely preserved (overlay had None for data section)
        let data = auth.data.as_ref().unwrap();
        assert_eq!(data.mode.as_deref(), Some("optional"));
        assert_eq!(data.default_policy_class.as_deref(), Some("ex:BasePolicy"));

        // auth.admin: new section introduced by overlay
        let admin = auth.admin.as_ref().unwrap();
        assert_eq!(admin.mode.as_deref(), Some("required"));

        // peer.role: overridden
        let peer = base.peer.as_ref().unwrap();
        assert_eq!(peer.role.as_deref(), Some("peer"));

        // peer.reconnect: max_ms overridden, initial_ms and multiplier preserved
        let reconnect = peer.reconnect.as_ref().unwrap();
        assert_eq!(reconnect.initial_ms, Some(1000));
        assert_eq!(reconnect.max_ms, Some(60000));
        assert_eq!(reconnect.multiplier, Some(2.0));

        // storage_proxy.enabled: overridden
        let sp = base.storage_proxy.as_ref().unwrap();
        assert_eq!(sp.enabled, Some(true));
        // storage_proxy.debug_headers: preserved
        assert_eq!(sp.debug_headers, Some(false));
    }

    // ========================================================================
    // config_error_is_fatal tests (commit 4faee38)
    // ========================================================================

    #[test]
    fn test_config_error_is_fatal_with_explicit_config_file() {
        let config = ServerConfig {
            config_file: Some(PathBuf::from("/etc/fluree/config.toml")),
            ..Default::default()
        };
        assert!(config_error_is_fatal(&config));
    }

    #[test]
    fn test_config_error_is_fatal_with_explicit_profile() {
        let config = ServerConfig {
            profile: Some("production".to_string()),
            ..Default::default()
        };
        assert!(config_error_is_fatal(&config));
    }

    #[test]
    fn test_config_error_not_fatal_for_auto_discovered() {
        let config = ServerConfig::default();
        assert!(!config_error_is_fatal(&config));
    }

    /// Verify that every arg ID referenced by `apply_to_server_config` (via
    /// `CONFIG_FILE_ARG_IDS`) actually exists in the clap definition of
    /// `ServerConfig`. This catches silent breakage when fields are renamed.
    #[test]
    fn test_config_file_arg_ids_match_server_config() {
        use clap::CommandFactory;

        let cmd = ServerConfig::command();
        let known_args: Vec<&str> = cmd
            .get_arguments()
            .map(|arg| arg.get_id().as_str())
            .collect();

        for id in CONFIG_FILE_ARG_IDS {
            assert!(
                known_args.contains(id),
                "CONFIG_FILE_ARG_IDS contains '{id}' which does not exist in \
                 ServerConfig's clap definition. Did a field get renamed?"
            );
        }

        #[cfg(feature = "oidc")]
        for id in CONFIG_FILE_ARG_IDS_OIDC {
            assert!(
                known_args.contains(id),
                "CONFIG_FILE_ARG_IDS_OIDC contains '{id}' which does not exist in \
                 ServerConfig's clap definition. Did a field get renamed?"
            );
        }
    }
}
