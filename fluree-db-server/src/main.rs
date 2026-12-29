//! Fluree DB Server CLI
//!
//! Run with: `cargo run -p fluree-db-server -- --help`

// Global allocator (the default `mimalloc` feature). Kept in the binary, not
// the library, so embedders of `fluree_db_server` keep their own allocator.
#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use clap::{CommandFactory, FromArgMatches};
use fluree_db_server::{
    config_file::{config_error_is_fatal, load_and_merge_config},
    telemetry::{init_logging, shutdown_tracer, TelemetryConfig},
    FlureeServerBuilder, ServerConfig,
};

/// How long the runtime waits on blocking tasks after the server returns.
/// Dropping a runtime waits on them without limit, so one stuck task would
/// keep a server that has drained on SIGTERM from exiting.
const RUNTIME_SHUTDOWN_GRACE: std::time::Duration = std::time::Duration::from_secs(10);

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let result = runtime.block_on(serve());
    runtime.shutdown_timeout(RUNTIME_SHUTDOWN_GRACE);
    result
}

async fn serve() -> Result<(), Box<dyn std::error::Error>> {
    // Best-effort raise of the open-file soft limit (macOS defaults to 256,
    // which large imports exceed). Done before logging init; logged after.
    let fd_raise = fluree_db_core::fd_limit::raise_nofile_soft_to_hard();

    // 1. Parse CLI + env via clap (get both typed config and raw matches)
    let matches = ServerConfig::command().get_matches();
    let mut config = ServerConfig::from_arg_matches(&matches)?;

    // 2. Load config file and merge (file values apply only where CLI/env didn't set a value)
    //
    // Errors are fatal when the user explicitly specified --config or --profile,
    // since ignoring those silently would cause hard-to-diagnose production issues.
    // For auto-discovered configs, errors are downgraded to warnings.
    if let Err(e) = load_and_merge_config(&mut config, &matches) {
        if config_error_is_fatal(&config) {
            eprintln!("Error: {e}");
            std::process::exit(1);
        }
        eprintln!("Warning: {e}");
    }

    // 3. Publish the Iceberg local-table allowlist into the environment the
    //    guard reads. Done here so a value that arrived from the config file
    //    (rather than `FLUREE_ICEBERG_LOCAL_ROOTS` directly) reaches the guard,
    //    and before any graph source is built — the allowlist is captured on
    //    first use.
    if let Some(ref roots) = config.iceberg_local_roots {
        // SAFETY: single-threaded startup, before any storage or scan is built.
        std::env::set_var("FLUREE_ICEBERG_LOCAL_ROOTS", roots);
    }

    // Initialize telemetry (logging + optional tracing)
    let telemetry_config = TelemetryConfig::with_server_config(&config);
    init_logging(&telemetry_config);
    fluree_db_core::fd_limit::log_raise_outcome(&fd_raise);

    // Log startup info
    tracing::info!(
        version = env!("CARGO_PKG_VERSION"),
        storage = config.storage_type_str(),
        addr = %config.listen_addr,
        log_level = %config.log_level,
        cors = config.cors_enabled,
        indexing = config.indexing_enabled,
        query_min_t_timeout_ms = config.query_min_t_timeout_ms,
        query_refresh_enabled = config.query_refresh_enabled,
        query_refresh_ttl_ms = config.query_refresh_ttl_ms,
        reindex_min_bytes = config.reindex_min_bytes,
        reindex_max_bytes = config.reindex_max_bytes,
        events_auth_mode = ?config.events_auth_mode,
        log_format = ?telemetry_config.log_format,
        sensitive_data = ?telemetry_config.sensitive_data,
        query_text_logging = ?telemetry_config.query_text_logging,
        otel_enabled = telemetry_config.is_otel_enabled(),
        "Starting Fluree server"
    );

    // Raft opens its log and starts below, before the server is built and
    // validates its configuration, so a configuration it would refuse is
    // refused here first.
    config
        .validate()
        .map_err(|e| format!("Invalid configuration: {e}"))?;

    // Bootstrap the Raft integration when raft mode is enabled in
    // config. Validation guarantees node_id / storage_path /
    // listen_addr are all set if we get here with raft_enabled.
    // Only the `raft` path below reassigns `builder` (via
    // `with_raft`); bind it `mut` only there so a non-raft build
    // doesn't warn on an unused `mut`.
    #[cfg(feature = "raft")]
    let mut builder = FlureeServerBuilder::for_config(config.clone());
    #[cfg(not(feature = "raft"))]
    let builder = FlureeServerBuilder::for_config(config.clone());
    #[cfg(feature = "raft")]
    if config.raft_enabled {
        use fluree_db_server::raft::{RaftBootstrapConfig, RaftIntegration};
        use std::sync::Arc;

        let mut bootstrap = RaftBootstrapConfig::new(
            config.raft_node_id.expect("validated"),
            config.raft_storage_path.clone().expect("validated"),
        );
        if let Some(ms) = config.raft_rpc_timeout_ms {
            bootstrap = bootstrap.with_rpc_timeout(std::time::Duration::from_millis(ms));
        }
        // Followers buffering a body the leader's routes would
        // refuse is wasted memory; cap the forward relay at the
        // same limit the public routes enforce.
        bootstrap.network_config.transport.forward_max_body_bytes = config.body_limit;
        let raft_listen = config.raft_listen_addr.expect("validated");
        tracing::info!(
            node_id = config.raft_node_id.unwrap(),
            raft_listen = %raft_listen,
            storage = %bootstrap.storage_path.display(),
            "Bootstrapping Raft integration"
        );
        let integration = Arc::new(RaftIntegration::bootstrap(bootstrap).await?);
        builder = builder.with_raft(integration, raft_listen);
    }

    let server = builder.build().await?;
    let result = server.run().await;

    // Graceful shutdown of telemetry
    shutdown_tracer().await;

    result.map_err(Into::into)
}
