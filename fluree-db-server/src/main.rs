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
    FlureeServer, ServerConfig,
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

    let server = FlureeServer::new(config).await?;
    let result = server.run().await;

    // Graceful shutdown of telemetry
    shutdown_tracer().await;

    result.map_err(Into::into)
}
