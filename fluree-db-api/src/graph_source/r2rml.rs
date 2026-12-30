//! R2RML graph source operations and provider.
//!
//! This module provides APIs for creating R2RML graph sources and implements
//! the R2RML provider traits for query execution against Iceberg tables.
//!
//! This module is only available with the `iceberg` feature.

use super::lazy_storage::LazyS3Storage;
use crate::graph_source::cache::{CachedScanFiles, R2rmlCache};
use crate::graph_source::config::R2rmlCreateConfig;
use crate::graph_source::content_key::{MetadataKey, SnapshotFilesKey};
use crate::graph_source::iceberg_catalog::storage_query_error;
use crate::graph_source::iceberg_validate::{keyless_map_diagnostics, KeyRemedy, QueryTables};
use crate::graph_source::result::{ConnectionCheck, R2rmlCreateResult};
use crate::graph_source::storage::{plan_storage, CatalogGrant, StoragePlan};
use crate::Result;
use async_trait::async_trait;
use fluree_db_core::{ContentStore, QueryCancellation};
use fluree_db_iceberg::error::IcebergError;
use fluree_db_iceberg::{
    catalog::{
        LoadTableResponse, RestCatalogClient, RestCatalogConfig, SendCatalogClient, TableIdentifier,
    },
    io::{
        ColumnBatch, FileIcebergStorage, IcebergStorageBackend, SendIcebergStorage,
        SendParquetReader, StorageScope,
    },
    metadata::{SnapshotSelection, TableMetadata, WindowCap},
    scan::{
        topk::{batch_sort_values_where, plan_topk_read, TopKBound},
        ComparisonOp, Expression, FileScanTask, LiteralValue, ScanConfig, ScanPlan,
        SendScanPlanner,
    },
    stats::{aggregate_column_stats, send_read_snapshot_data_files},
    DeleteConvention, IcebergGsConfig,
};
use fluree_db_nameservice::GraphSourceType;
use fluree_db_query::error::{QueryError, Result as QueryResult};
use fluree_db_query::r2rml::{
    ColumnBatchStream, R2rmlProvider, R2rmlTableProvider, ScanCmpOp, ScanFileCounts, ScanFilter,
    ScanOrder, ScanTopK, ScanValue, SourceTime, TermOrder,
};
use fluree_db_r2rml::mapping::CompiledR2rmlMapping;
use futures::StreamExt;
use std::collections::HashMap;
use std::sync::Arc;
use tokio_util::task::AbortOnDropHandle;
use tracing::{debug, info, warn, Instrument};

/// Max files a scan-side top-k (PR-5) reads SEQUENTIALLY (bound-ordered, with
/// early-stop) before conceding the prune is ineffective and handing the rest to
/// the normal bounded-parallel reader. Caps the worst case (adversarial layout /
/// all files tie at the bound / a heap that never fills) so the topk path can
/// never be slower than the parallel path it replaces. The win case (q046) reads
/// ~10-15 files and stops well under this.
const TOPK_SEQUENTIAL_CAP: usize = 128;

/// How many data files to read concurrently. Defaults to
/// `min(available_parallelism, files, 32)`; override with
/// `FLUREE_ICEBERG_SCAN_CONCURRENCY` (a positive integer; not capped, so callers
/// can raise it further for high-latency remote object stores).
///
/// PR-2 Lever B raised the ceiling from 8 to 32. The per-file decode cost is
/// fixed S3 round-trip latency, not CPU (see
/// `docs/audit/2026-07-virtual-dataset-perf/06-per-file-cost.md`), so more
/// in-flight reads is close to pure win on the thousands-of-tiny-files fact-table
/// shape; the sweep showed wall still improving to c=32 with only mild per-file
/// contention creep past ~c=16, hence 32 as the ceiling. Raising the ceiling
/// never lowers the previous default on any core count (`clamp(1, 32) >=
/// clamp(1, 8)` pointwise; a 2-core host still runs 2), but the memory trade is
/// real: in-flight buffer bytes are `O(concurrency)` file decodes (each <=32MB
/// whole-file / <=64MB sparse-buffer), and the default now scales with cores up
/// to 32 where it was previously capped at 8 regardless of cores — up to 4x the
/// prior in-flight bytes on a >=32-core host. The sweep data and the
/// tiny-file fact-table shape justify the trade; the env override is the
/// pressure valve in both directions — raise it to reach the ceiling on a
/// low-core host, lower it on a memory-tight one.
fn iceberg_scan_concurrency(num_files: usize) -> usize {
    if let Some(n) = std::env::var("FLUREE_ICEBERG_SCAN_CONCURRENCY")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
    {
        return n.min(num_files.max(1));
    }
    let cpus = std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(4);
    cpus.min(num_files.max(1)).clamp(1, 32)
}

/// The Iceberg-only paths (materialization, tracking, the collecting
/// incremental scan) parse the record as `IcebergGsConfig`; a SQL or Delta
/// record would fail that parse with a misleading message. Refuse it by name
/// instead. A Delta source is pinned and read whole before reaching these: see
/// [`FlureeR2rmlProvider::current_snapshot_id`] and
/// [`FlureeR2rmlProvider::scan_for_materialize_stream`].
fn require_iceberg_backed(
    record: &fluree_db_nameservice::GraphSourceRecord,
    graph_source_id: &str,
) -> QueryResult<()> {
    #[cfg(feature = "sql")]
    if record.source_type == GraphSourceType::Sql {
        return Err(QueryError::InvalidQuery(format!(
            "Graph source '{graph_source_id}' is SQL-backed: snapshot pinning and \
             materialization are not available for SQL graph sources (they read the \
             live tables); query it directly instead"
        )));
    }
    #[cfg(feature = "delta")]
    if record.source_type == GraphSourceType::Delta {
        return Err(QueryError::InvalidQuery(format!(
            "Graph source '{graph_source_id}' is Delta-backed: materialization is not yet \
             available for Delta graph sources; query it directly instead"
        )));
    }
    #[cfg(feature = "http")]
    if record.source_type == GraphSourceType::Api {
        return Err(QueryError::InvalidQuery(format!(
            "Graph source '{graph_source_id}' is an API, which answers only about subjects a \
             query has already found; it cannot be read as a whole or materialized"
        )));
    }
    let _ = (record, graph_source_id);
    Ok(())
}

/// Refusal for an R2RML mapping that compiles to no `rr:TriplesMap`, naming the
/// usual cause: the `rr:` prefix without its trailing `#` (or a misspelled
/// class) parses as other triples, which the loader does not see as maps.
pub(crate) const EMPTY_MAPPING: &str =
    "the R2RML mapping defines no rr:TriplesMap; check that the rr: prefix is \
     http://www.w3.org/ns/r2rml# (with the trailing #) and each map is typed rr:TriplesMap";

/// Whether a failed catalog-mode table load carries evidence that the catalog
/// answered: a refusal (the typed catalog and storage denials), the catalog
/// saying it has no such table, or any other HTTP status from a REST catalog.
/// Without such evidence (a refused connection, a DNS or TLS failure, a
/// timeout, a client error, a Glue or S3 Tables call that failed without a
/// typed answer) the catalog is taken not to have answered. This keys on the
/// text `IcebergError::TableNotFound` and the REST client's status message
/// render with, because both reach registration as an untyped
/// [`QueryError::Internal`]; `catalog_answer_classification` pins it to the
/// errors the real conversions produce.
pub(crate) fn catalog_answered(error: &QueryError) -> bool {
    match error {
        QueryError::CatalogAccessDenied { .. }
        | QueryError::CatalogCredentialsNotVended { .. }
        | QueryError::StorageAccessDenied { .. } => true,
        QueryError::Internal(message) => {
            message.contains(TABLE_NOT_FOUND_TEXT) || message.contains(CATALOG_STATUS_TEXT)
        }
        _ => false,
    }
}

/// How `IcebergError::TableNotFound` renders: the REST catalog's 404, and Glue
/// and S3 Tables' not-found codes.
const TABLE_NOT_FOUND_TEXT: &str = "Table not found: ";
/// How the REST catalog client renders any other non-success HTTP status.
const CATALOG_STATUS_TEXT: &str = "Catalog request failed (";

/// A source's configuration as its nameservice record stores it: the JSON,
/// which keys the shared catalog client and the caches that outlive a query,
/// and its parsed form. Registration loads a source's tables from the
/// configuration it is about to publish; a query, from the record.
#[derive(Clone, Copy)]
pub(crate) struct SourceConfig<'c> {
    pub(crate) json: &'c str,
    pub(crate) iceberg: &'c IcebergGsConfig,
}

/// What loading a source's tables at registration found: the outcome
/// reported to the caller, and the metadata of each table that loaded.
pub(crate) struct TableProbe {
    pub(crate) check: ConnectionCheck,
    pub(crate) loaded: HashMap<String, Arc<TableMetadata>>,
}

/// Refuse a mapping an `rr:sqlQuery` map of which its `FROM` table refuses:
/// [`check_query_map`](super::row_filter::check_query_map) against the schema
/// an unpinned read of the table reads now. A table that did not load is
/// left to the read, which checks again (as it does for every read, since a
/// table can change after registration).
fn check_query_maps_against_tables(
    compiled: &CompiledR2rmlMapping,
    loaded: &HashMap<String, Arc<TableMetadata>>,
) -> Result<()> {
    use super::row_filter::{check_query_map, query_maps};
    for tm in query_maps(compiled) {
        // Its checks that need no schema passed before anything was stored.
        let Ok(Some(select)) = check_query_map(compiled, tm, None) else {
            continue;
        };
        let Some(metadata) = loaded.get(&select.table) else {
            continue;
        };
        let Some(schema) = unpinned_read_schema(metadata) else {
            continue;
        };
        check_query_map(compiled, tm, Some(schema.as_ref()))
            .map_err(|refusal| crate::ApiError::Config(refusal.message))?;
    }
    Ok(())
}

/// Refuse a mapping that reads a column its table does not have
/// ([`missing_mapped_columns`](super::iceberg_validate::missing_mapped_columns)),
/// checked against the schema an unpinned read of each loaded table reads
/// now. Such a column maps to no triples, so every query and materialization
/// of the source would silently lack what it was mapped to make. A table that
/// did not load is left to its read.
fn refuse_missing_mapped_columns(
    compiled: &CompiledR2rmlMapping,
    loaded: &HashMap<String, Arc<TableMetadata>>,
) -> Result<()> {
    use super::iceberg_validate::{missing_columns_message, missing_mapped_columns};
    let columns: HashMap<String, Vec<String>> = loaded
        .iter()
        .filter_map(|(table, metadata)| {
            let schema = unpinned_read_schema(metadata)?;
            Some((table.clone(), table_columns(metadata, &schema)))
        })
        .collect();
    let missing = missing_mapped_columns(compiled, &columns);
    match missing_columns_message(&missing, &columns) {
        Some(message) => Err(crate::ApiError::Config(format!(
            "Refusing the mapping: {message}. Fix the mapping (or the table) and map the \
             source again"
        ))),
        None => Ok(()),
    }
}

/// The schema an unpinned read of a table reads: its current snapshot's, under
/// current column names, or the current schema when it has no snapshot.
/// Registration and the validate dry-run check a row filter against it.
pub(crate) fn unpinned_read_schema(
    metadata: &TableMetadata,
) -> Option<std::borrow::Cow<'_, fluree_db_iceberg::metadata::Schema>> {
    match metadata.current_snapshot() {
        Some(snapshot) => metadata.read_schema_for_snapshot(snapshot),
        None => metadata.current_schema().map(std::borrow::Cow::Borrowed),
    }
}

/// Whether `metadata`'s table has `column`, read through `read_schema` (the
/// schema of the snapshot a read uses, under current names): that schema has
/// it, or the current schema does. A column added by a schema-only change has
/// no snapshot behind it yet and reads as null, but the table has it.
fn table_has_column(
    metadata: &TableMetadata,
    read_schema: &fluree_db_iceberg::metadata::Schema,
    column: &str,
) -> bool {
    read_schema.field_by_name(column).is_some()
        || metadata
            .current_schema()
            .is_some_and(|current| current.field_by_name(column).is_some())
}

/// The columns [`table_has_column`] finds in `metadata`'s table read through
/// `read_schema`: its fields, then any the current schema has added since.
fn table_columns(
    metadata: &TableMetadata,
    read_schema: &fluree_db_iceberg::metadata::Schema,
) -> Vec<String> {
    let added = metadata.current_schema().into_iter().flat_map(|current| {
        current
            .fields
            .iter()
            .filter(|f| read_schema.field_by_name(&f.name).is_none())
    });
    read_schema
        .fields
        .iter()
        .chain(added)
        .map(|f| f.name.clone())
        .collect()
}

/// How long registration spends loading a new source's tables. A map request
/// can sit behind a gateway with its own deadline (API Gateway's is 29 s), and a
/// mapping over a warehouse can name many tables, so past this the source is
/// registered unverified rather than the request held open.
pub(crate) const REGISTRATION_PROBE_BUDGET: std::time::Duration =
    std::time::Duration::from_secs(10);

/// The addresses of the mappings a mapped graph-source record refers to: one,
/// but for an API source, which may have several. Empty for a non-mapped type,
/// an unparseable config, or a record registered without a mapping.
pub(crate) fn mapping_sources_of(record: &fluree_db_nameservice::GraphSourceRecord) -> Vec<String> {
    #[cfg(feature = "http")]
    if record.source_type == GraphSourceType::Api {
        return super::api::mapping_cids(record);
    }
    let mapping = mapping_reference(record).and_then(std::result::Result::ok);
    mapping.flatten().map(|m| m.source).into_iter().collect()
}

/// The mapping a live graph-source record answers queries from: `Ok(None)`
/// for a record of no mapped family that is not refused below, which no
/// R2RML probe serves.
///
/// A mapped record without a mapping (an Iceberg source stored before
/// registration required one) is [`QueryError::GraphSourceUnmapped`], one of a
/// family this build does not read (SQL without `sql`, Delta without `delta`)
/// is [`QueryError::GraphSourceUnsupported`], an index source (BM25, vector,
/// geo) is [`QueryError::GraphSourceNotAGraph`], and one whose config does not
/// parse is an internal error. Read as `None`, any of them would send its query
/// to the ledger lookup or to an empty genesis graph. The R2RML probe and the
/// genesis-view resolver both decide here.
pub(crate) fn served_mapping_of(
    record: &fluree_db_nameservice::GraphSourceRecord,
) -> QueryResult<Option<fluree_db_iceberg::config::MappingSource>> {
    super::refuse_unservable(record)?;
    let graph_source_id = record.graph_source_id.as_str();
    match mapping_reference(record) {
        None => Ok(None),
        Some(Ok(Some(mapping))) => Ok(Some(mapping)),
        Some(Ok(None)) => Err(QueryError::GraphSourceUnmapped {
            graph_source_id: graph_source_id.to_string(),
            empty_mapping: false,
        }),
        Some(Err(e)) => Err(QueryError::Internal(format!(
            "graph source '{graph_source_id}' has a config that cannot be read: {e}"
        ))),
    }
}

/// The mapping reference of a mapped record, per source family, keeping a
/// config that does not parse (`Some(Err)`) apart from one with no mapping
/// (`Some(Ok(None))`). `None` when the record is not a mapped family this
/// build reads.
fn mapping_reference(
    record: &fluree_db_nameservice::GraphSourceRecord,
) -> Option<std::result::Result<Option<fluree_db_iceberg::config::MappingSource>, String>> {
    Some(match record.source_type {
        GraphSourceType::R2rml | GraphSourceType::Iceberg => {
            IcebergGsConfig::from_json(&record.config)
                .map(|c| c.mapping)
                .map_err(|e| e.to_string())
        }
        #[cfg(feature = "sql")]
        GraphSourceType::Sql => super::sql::mapping_source(record),
        #[cfg(feature = "delta")]
        GraphSourceType::Delta => super::delta::mapping_source(record),
        #[cfg(feature = "http")]
        GraphSourceType::Api => super::api::mapping_source(record),
        _ => return None,
    })
}

/// The policy configuration a virtual source's record carries: its model
/// ledger, with the instance of it recorded when the source was registered,
/// and its `default-allow`. Any may be unset.
#[derive(Debug, Default)]
pub(crate) struct SourcePolicy {
    pub model: Option<String>,
    pub model_instance: Option<String>,
    pub default_allow: Option<bool>,
}

pub(crate) fn policy_config_of(record: &fluree_db_nameservice::GraphSourceRecord) -> SourcePolicy {
    match record.source_type {
        GraphSourceType::R2rml | GraphSourceType::Iceberg => IcebergGsConfig::from_json(
            &record.config,
        )
        .ok()
        .map_or_else(SourcePolicy::default, |c| SourcePolicy {
            model: c.model,
            model_instance: c.model_instance,
            default_allow: c.default_allow,
        }),
        #[cfg(feature = "sql")]
        GraphSourceType::Sql => super::sql::policy_config(record),
        #[cfg(feature = "delta")]
        GraphSourceType::Delta => super::delta::policy_config(record),
        #[cfg(feature = "http")]
        GraphSourceType::Api => super::api::policy_config(record),
        _ => SourcePolicy::default(),
    }
}

impl crate::Fluree {
    /// Refuse to govern a virtual source by a model ledger other than the one
    /// it was registered with. A ledger dropped and created again under the
    /// model's name is another ledger, and whoever created it chose its
    /// policies. Restoring the dropped ledger lifts the refusal. A model that
    /// is gone altogether fails the policy wrap that reads it.
    ///
    /// Returns the version of the model that governs the source now, the head
    /// its nameservice record names, for the source's view to read the model
    /// at. `None` when the source names no model, or the model is not a ledger.
    pub(crate) async fn check_source_model(
        &self,
        record: &fluree_db_nameservice::GraphSourceRecord,
    ) -> Result<Option<(fluree_db_core::LedgerId, crate::cross_ledger::ModelHead)>> {
        let policy = policy_config_of(record);
        let Some(model) = policy.model else {
            return Ok(None);
        };
        let current = self
            .nameservice()
            .lookup(&fluree_db_core::LedgerId::parse(&model)?)
            .await
            .map_err(|e| crate::ApiError::internal(e.to_string()))?
            .filter(|r| !r.retracted);
        let Some(current) = current else {
            return Ok(None);
        };
        if let Some(instance) = current.instance() {
            super::source_instance::check_model_instance(
                record,
                &model,
                policy.model_instance.as_deref(),
                &instance,
            )?;
        }
        Ok(Some((
            current.ledger_id,
            crate::cross_ledger::ModelHead {
                t: current.commit_t,
                commit_id: current.commit_head_id,
            },
        )))
    }
}

/// The resolved config a governed virtual source presents to the policy
/// wrapper. With a model ledger, its default graph is both the
/// `f:policySource` and the `f:schemaSource`, so `wrap_policy` takes the
/// cross-ledger path unchanged and the R2RML policy gate sees
/// hierarchy-expanded targets. `default_allow` fills a request that left it
/// unset, exactly as a native ledger's `f:defaultAllow` does. `None` when the
/// record sets neither. The override control is left unnamed here; the
/// caller fills it from the model ledger's own config
/// ([`crate::Fluree::graph_source_model_config`]).
pub(crate) fn source_resolved_config(
    model: Option<&str>,
    default_allow: Option<bool>,
) -> Option<fluree_db_core::ledger_config::ResolvedConfig> {
    use fluree_db_core::ledger_config::{
        GraphSourceRef, PolicyDefaults, ReasoningDefaults, ResolvedConfig,
    };
    if model.is_none() && default_allow.is_none() {
        return None;
    }
    let graph_ref = |model: &str| GraphSourceRef {
        ledger: Some(model.to_string()),
        graph_selector: Some(fluree_vocab::config_iris::DEFAULT_GRAPH.to_string()),
        at_t: None,
        trust_policy: None,
        rollback_guard: None,
    };
    Some(ResolvedConfig {
        policy: Some(PolicyDefaults {
            default_allow,
            policy_source: model.map(graph_ref),
            ..PolicyDefaults::default()
        }),
        reasoning: model.map(|m| ReasoningDefaults {
            schema_source: Some(graph_ref(m)),
            ..ReasoningDefaults::default()
        }),
        ..ResolvedConfig::default()
    })
}

/// What a source family does with an `rr:sqlQuery` logical table, decided at
/// registration so a mapping it cannot serve fails there, not at first query.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SqlQueryPolicy {
    /// The source's engine runs the query (a SQL graph source).
    #[cfg_attr(not(feature = "sql"), allow(dead_code))]
    Execute,
    /// The source evaluates the restricted subset itself (Iceberg): one table
    /// narrowed by a conjunction of column comparisons; see
    /// [`super::row_filter`].
    RestrictedSubset,
    /// The source reads tables only (Delta).
    #[cfg_attr(not(feature = "delta"), allow(dead_code))]
    Refuse,
}

/// A Delta-backed source scans tables, never queries: refuse a mapping with
/// `rr:sqlQuery` at registration rather than at first query.
pub(crate) fn reject_sql_queries(compiled: &CompiledR2rmlMapping) -> Result<()> {
    if compiled.has_sql_queries() {
        return Err(crate::ApiError::Config(
            "rr:sqlQuery logical tables are not supported by Delta graph sources; \
             use rr:tableName"
                .to_string(),
        ));
    }
    Ok(())
}

/// Stable hash of a graph source's raw config JSON. Keys the process-wide REST
/// catalog client cache. A config *edit* (including a secret written inline)
/// yields a new fingerprint and a freshly built client. Note this hashes the raw
/// JSON only: a secret referenced by env var / secret store is stored as that
/// reference, so rotating the underlying secret leaves the fingerprint unchanged
/// — the client cache's TTL (see `cache::DEFAULT_REST_CLIENT_TTL_SECS`), not this
/// fingerprint, is what bounds staleness in that case.
fn config_fingerprint(config: &str) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    config.hash(&mut h);
    h.finish()
}

/// Build the process-wide catalog-client cache key for a graph source: its id, a
/// fingerprint of the raw config JSON, and the identity context's scope. Shared by
/// the query scan path and the `/info` row-count fetch so both reuse the SAME
/// cached client (one OAuth token and one HTTPS connection pool), warmed by
/// whichever path runs first. Keeping this in one place guarantees the two keys
/// never drift.
///
/// The identity scope (the AWS subject that signs WIF exchanges, the host-identity
/// policy) is part of the key because the cache is shared by every clone of a
/// `Fluree`: a client built for one tenant's subject, or under a looser policy,
/// must never serve another.
pub(crate) fn catalog_client_cache_key(
    graph_source_id: &str,
    config: &str,
    identity: &fluree_db_iceberg::IdentityContext,
) -> String {
    format!(
        "{graph_source_id}\u{1f}{:016x}\u{1f}{}",
        config_fingerprint(config),
        identity.cache_scope()
    )
}

/// Key for the `loadTable` caches that OUTLIVE a query (the in-memory cross-query
/// cache and the persisted disk pointer): the per-query `lt_key` plus the source
/// config's fingerprint. A source dropped and re-created under the same name with
/// a different catalog (URI, region, Glue catalog id, S3 Tables bucket) then never
/// answers from the old one's pointer, which neither cache invalidates on drop.
/// Per-query state (the session pin) stays on `lt_key`: one query sees one config.
///
/// The in-memory layer holds whole `loadTable` responses, vended credentials
/// included, and the cache is shared by every clone of a `Fluree`, so a
/// non-default identity context (a stricter host-identity policy, an embedder's
/// AWS subject) is part of the key: a response the catalog gave one tenant's
/// client is never served to another's. The default context keeps the key it
/// always had, so persisted pointers stay warm.
fn cross_query_key(
    lt_key: &str,
    raw_config: &str,
    identity: &fluree_db_iceberg::IdentityContext,
) -> String {
    let base = format!("{lt_key}\u{1f}{:016x}", config_fingerprint(raw_config));
    match super::storage::context_discriminant(identity) {
        Some(context) => format!("{base}\u{1f}{context}"),
        None => base,
    }
}

/// The process-wide catalog client for a catalog-backed source — REST, AWS Glue,
/// or AWS S3 Tables — or `None` for Direct, which has no catalog. Every query-path
/// client comes from here, so all three catalogs share one client cache, one
/// `loadTable` ladder ([`resolve_catalog_load_and_storage`]) and one storage
/// decision ([`session_storage`]).
///
/// Construction does no network I/O beyond what each client defers: the REST
/// client's OAuth exchange rides its first catalog op, and the AWS SDK clients
/// resolve credentials lazily on first call (the cache gate's `oauth_token.n=0`
/// depends on the former).
pub(crate) async fn shared_catalog_client(
    fluree: &crate::Fluree,
    graph_source_id: &str,
    raw_config: &str,
    iceberg_config: &IcebergGsConfig,
) -> QueryResult<Option<Arc<dyn SendCatalogClient>>> {
    use fluree_db_iceberg::catalog::{GlueSdkCatalogClient, S3TablesSdkCatalogClient};
    use fluree_db_iceberg::config::CatalogConfig;

    if matches!(iceberg_config.catalog, CatalogConfig::Direct { .. }) {
        return Ok(None);
    }
    let cache = fluree.r2rml_cache();
    let client_fp =
        catalog_client_cache_key(graph_source_id, raw_config, fluree.identity_context());
    if let Some(client) = cache.catalog_client(&client_fp) {
        return Ok(Some(client));
    }
    let region = iceberg_config
        .catalog
        .aws_catalog_region(&iceberg_config.io);
    // The native-AWS catalogs call AWS with the host's own credential chain: the
    // `aws` host identity, which the instance's policy may refuse. The ambient
    // bucket allowlist does not govern the catalog call (a catalog lists what
    // the host role can see); the storage reads that follow check each
    // table's bucket against it.
    if matches!(
        iceberg_config.catalog,
        CatalogConfig::Glue { .. } | CatalogConfig::S3Tables { .. }
    ) {
        fluree
            .identity_context()
            .policy
            .ensure(fluree_db_iceberg::HostIdentityKind::Aws)
            .map_err(|e| storage_query_error("Failed to create catalog client", e))?;
    }
    let client: Arc<dyn SendCatalogClient> = match &iceberg_config.catalog {
        CatalogConfig::Direct { .. } => return Ok(None),
        CatalogConfig::Rest {
            uri,
            warehouse,
            auth,
            ..
        } => {
            // ORDERING TRAP (§3): hydration happens ONLY here, inside the
            // cache-miss arm, strictly AFTER `client_fp` was computed above over
            // the RAW, reference-bearing config. The fingerprint-stability test
            // pins this.
            let auth_provider = hydrated_auth_provider(auth, fluree.identity_context()).await?;
            Arc::new(
                RestCatalogClient::new(
                    RestCatalogConfig {
                        uri: uri.clone(),
                        warehouse: warehouse.clone(),
                        ..Default::default()
                    },
                    auth_provider,
                )
                .map_err(|e| {
                    QueryError::Internal(format!("Failed to create catalog client: {e}"))
                })?,
            )
        }
        CatalogConfig::Glue { catalog_id, .. } => Arc::new(
            GlueSdkCatalogClient::new(region, catalog_id.clone())
                .await
                .map_err(|e| {
                    QueryError::Internal(format!("Failed to create Glue catalog client: {e}"))
                })?,
        ),
        CatalogConfig::S3Tables {
            table_bucket_arn, ..
        } => Arc::new(
            S3TablesSdkCatalogClient::new(region, table_bucket_arn.clone())
                .await
                .map_err(|e| {
                    QueryError::Internal(format!("Failed to create S3 Tables catalog client: {e}"))
                })?,
        ),
    };
    cache.put_catalog_client(client_fp, Arc::clone(&client));
    Ok(Some(client))
}

/// Whether numeric (double / decimal) FILTER pushdown — including the integer →
/// scale-0-decimal coercion against a decimal column — is enabled (PR-7). Mirrors
/// the query-crate `FLUREE_ICEBERG_NUMERIC_STATS` switch (the two crates can't
/// share the `pub(crate)` symbol); read once, cached for the process. Off restores
/// the pre-PR-7 behavior: an integer literal against a decimal column pushes as
/// `Int64`, which the decimal bound compare declines → no prune (full revert).
pub(crate) fn iceberg_numeric_stats_enabled() -> bool {
    use std::sync::OnceLock;
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| match std::env::var("FLUREE_ICEBERG_NUMERIC_STATS") {
        Ok(v) => !matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "0" | "false" | "off" | "no"
        ),
        Err(_) => true,
    })
}

/// The Iceberg pushdown literal for an integer scan value against a column of
/// `type_str`. Against a `decimal(p,s)` column with `numeric_stats` on, the
/// integer is pushed as an EXACT scale-0 decimal (comparable to the column's
/// decimal bounds — `decimal_cmp` normalizes the scale gap); with it off it stays
/// `Int64` (which the decimal bound compare declines → no prune), preserving the
/// switch's revert guarantee. This is what lets an integer FILTER (`?deb >
/// 1000000`) prune an `xsd:decimal` column (q019 / H4). An `int`-typed column
/// narrows to `Int32`, skipping (`None`) an out-of-range literal rather than
/// wrapping. `None` = skip the push (the operator still enforces).
fn int_pushdown_literal(
    n: i64,
    type_str: Option<&str>,
    numeric_stats: bool,
) -> Option<LiteralValue> {
    match type_str {
        Some("int") => i32::try_from(n).ok().map(LiteralValue::Int32),
        Some(t) if t.starts_with("decimal") && numeric_stats => Some(LiteralValue::Decimal {
            unscaled: i128::from(n),
            scale: 0,
        }),
        _ => Some(LiteralValue::Int64(n)),
    }
}

/// How a graph source's rows are materialized. A delete convention or an
/// ordering column makes a pass latest-by-key; neither, additive.
#[derive(Debug, Default)]
pub struct MaterializeOptions {
    /// The rows that delete their subject.
    pub delete: Option<DeleteConvention>,
    /// The column that orders the rows of one key.
    pub order_by: Option<String>,
    /// Incremental passes read the source's change feed, in which a deleted
    /// or updated row retracts what it held.
    pub change_feed: bool,
}

/// One materialize scan: what to read, how it was chosen, and how stale the window is.
///
/// A struct rather than a tuple because `window_age_ms` is easy to drop silently
/// from a positional return, and dropping it reintroduces the watermark-staleness
/// failure it exists to prevent.
pub struct MaterializeScan {
    /// The source's current snapshot — the new watermark to persist, unless
    /// [`Self::stopped_at`] is set, which then is. `None` when the table has no
    /// snapshots at all (nothing to materialize). A pinned read reports its
    /// pin, and a Delta read the table version it read.
    pub to_snapshot_id: Option<i64>,
    /// Whether the pass read only what changed after its window start, rather
    /// than the table whole: an Iceberg added-files scan, whose rows are all
    /// additions, or a Delta change feed, whose rows also retract. Check
    /// [`Self::change_feed`] before treating every row as an addition.
    pub incremental: bool,
    /// Wall-clock span of the window, from Iceberg snapshot timestamps: how far the
    /// stored watermark now lags the current snapshot. `None` on a first run (no
    /// stored watermark) or when the stored snapshot is no longer resolvable —
    /// both of which mean "persist regardless".
    pub window_age_ms: Option<i64>,
    /// The highest source COMMIT SEQUENCE this pass covers, when the pass was cut
    /// short by the row budget — and `None` when it covers the whole plan, which
    /// a pinned read always does.
    ///
    /// That distinction is the point of the field, and inverting it is silent data
    /// loss. `Some(s)` means the target will hold only a PREFIX of the window, so
    /// `to_snapshot_id` must NOT be persisted as the watermark: a watermark naming
    /// the head while the target holds a prefix claims rows that were never applied,
    /// and the next scan starts after them. That is the applied-marker ratchet that
    /// discarded ~80 % of a deployment's entities. Persist the sequence instead; the
    /// snapshot advances only once a pass reports `None` here.
    ///
    /// A sequence rather than a snapshot id because it SURVIVES SNAPSHOT EXPIRY.
    /// Iceberg assigns sequence numbers per commit and never reuses or reorders
    /// them, and unlike a snapshot id a sequence stays meaningful after the snapshot
    /// that carried it has been expired away — which is the state that forced the
    /// full read to begin with.
    pub to_sequence: Option<i64>,
    /// Whether the batches are a change feed rather than table rows. Every row
    /// then carries [`CHANGE_TYPE_COLUMN`] and [`COMMIT_VERSION_COLUMN`], and
    /// either asserts its values or retracts them. Only a Delta source's change
    /// data feed sets it.
    pub change_feed: bool,
    /// Where a change feed window cut by the per-pass row budget stopped: the
    /// last version whose changes the stream carried. Set while the stream is
    /// read, so it is read only after the stream ends. Once set it, not
    /// `to_snapshot_id`, is the window's end — a version the table had, so the
    /// watermark advances to it and the next pass reads the changes after it.
    pub stopped_at: Option<Arc<std::sync::OnceLock<u64>>>,
    /// Column batches, streamed. See [`Self::stream`] usage notes on the method.
    pub stream: ColumnBatchStream,
}

/// The column a change feed row names its change in: `insert` and
/// `update_postimage` assert the row, `delete` and `update_preimage` retract it.
pub const CHANGE_TYPE_COLUMN: &str = "_change_type";

/// The column a change feed row names the source version that made it in.
pub const COMMIT_VERSION_COLUMN: &str = "_commit_version";

/// Why a materialize poll reads added files only, or re-reads the whole table.
///
/// This type exists because the decision used to be one expression:
///
/// ```ignore
/// let incremental = from_snapshot_id.is_some()
///     && metadata.window_is_incremental_safe(from, to).unwrap_or(false);
/// ```
///
/// `unwrap_or(false)` collapses three different situations into one boolean and
/// discards the error that distinguishes them. That matters more than it looks,
/// because the two branches are not comparable in cost: an added-files scan
/// reads what changed, while the fallback reads the **entire table** into
/// `Vec<ColumnBatch>` in memory. So a swallowed error silently escalates a
/// few-MB read into an unbounded one.
///
/// It cost us a production outage. A source table's snapshot retention expired
/// the stored watermark, every poll took the fallback, and on a 728,876-row
/// table the process reached 21.4 GiB of anonymous memory and was OOMKilled
/// every 8–17 minutes. **Not one log line said a full read had been chosen, let
/// alone why** — the two branches were indistinguishable from outside, so the
/// symptom presented as "Fluree uses all the memory" and took days to trace.
///
/// The distinction the boolean threw away is the whole diagnosis:
///
/// - [`FullUnsafeWindow`](Self::FullUnsafeWindow) is **correct and routine**. An
///   `overwrite`/`delete` carries row-level changes an added-files scan cannot
///   see, so a full read is the right answer, not a degradation.
/// - [`FullUndeterminable`](Self::FullUndeterminable) is **a configuration
///   problem to fix**. Retention is shorter than the poll interval, or the job
///   was stopped for longer than retention. A full read still produces correct
///   data, so this deliberately does not fail — but it must be visible, because
///   left alone it repeats every poll forever and never self-heals.
///
/// Both used to log nothing. Now they log differently, which is the fix.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ScanChoice {
    /// Window is `append`/`replace`-only: an added-files scan sees every change.
    Incremental,
    /// No stored watermark — first materialization of this source. Expected once
    /// per source, and a full read is the only option.
    FullInitial,
    /// The window genuinely contains `overwrite`/`delete`. Full read is correct.
    FullUnsafeWindow,
    /// Safety could not be determined: the watermark snapshot is expired,
    /// unknown, or not an ancestor of the current one. Carries the underlying
    /// reason so the log says which.
    FullUndeterminable(String),
}

impl ScanChoice {
    fn decide(metadata: &TableMetadata, from: Option<i64>, to: i64) -> Self {
        // A missing watermark is not a failure to classify — it is a first run.
        // Kept separate from the error case so "expected once" and "someone
        // should look at this" never share a log line.
        if from.is_none() {
            return Self::FullInitial;
        }
        match metadata.window_is_incremental_safe(from, to) {
            Ok(true) => Self::Incremental,
            Ok(false) => Self::FullUnsafeWindow,
            Err(e) => Self::FullUndeterminable(e.to_string()),
        }
    }

    fn is_incremental(&self) -> bool {
        matches!(self, Self::Incremental)
    }
}

/// Bytes of flakes one materialized row costs, for sizing the per-pass budget.
///
/// `FLUREE_MATERIALIZE_FLAKE_BYTES_PER_ROW`, default 108 — measured on the
/// production table this bound was tuned against. It exists only to convert the
/// novelty ceiling into a row count. A deployment whose rows are much wider or
/// narrower should set THIS rather than overriding the row budget directly, so
/// the derivation below keeps tracking the ceiling instead of drifting from it.
fn flake_bytes_per_row() -> i64 {
    static CACHED: std::sync::OnceLock<i64> = std::sync::OnceLock::new();
    *CACHED.get_or_init(|| {
        std::env::var("FLUREE_MATERIALIZE_FLAKE_BYTES_PER_ROW")
            .ok()
            .and_then(|v| v.trim().parse::<i64>().ok())
            .filter(|v| *v > 0)
            .unwrap_or(108)
    })
}

/// Rows one materialize pass may take before checkpointing — a full read's
/// commit-ordered prefix, or an incremental window's snapshot prefix.
///
/// `FLUREE_MATERIALIZE_MAX_ROWS_PER_PASS` overrides; `0` disables the bound on
/// both paths and restores read-it-all. Left unset it is DERIVED from `ceiling_bytes`, the
/// novelty ceiling this process enforces, and that derivation is the whole point
/// rather than a convenience.
///
/// A bounded pass is only worth anything if it can COMMIT. A window over the
/// ceiling is DEFERRED, and a deferral discards the window's progress, so the
/// next poll re-reads the same rows and stops at the same wall — nothing
/// accumulates. A bound that does not fit under the ceiling is therefore not a
/// bound at all: it changes how much is read and nothing about whether any of it
/// lands. The previous flat 250_000 rows is ~27 MB of flakes, which against a
/// deployment that has pinned the ceiling to 8 MiB could never commit, so the
/// read repeated on every poll indefinitely.
///
/// Floored at 1_000 rows so a very small ceiling still makes forward progress
/// rather than producing a zero-row pass that reads nothing and checkpoints
/// nowhere.
///
/// The ceiling is a PARAMETER, not an environment read. `FLUREE_REINDEX_MAX_BYTES`
/// is only one of the ways `IndexConfig::reindex_max_bytes` gets set: the
/// `--reindex-max-bytes` flag, the `[server.indexing]` config-file key and
/// `FlureeBuilder::with_indexing_thresholds` all configure it without touching the
/// environment. A budget derived from the env var alone was sized against a
/// sysinfo default on every one of those deployments, while `at_max_novelty`
/// enforced the operator's value — the "bound that cannot commit" all over again,
/// with a log line claiming the two could not drift.
fn materialize_max_rows_per_pass(ceiling_bytes: usize) -> i64 {
    if let Some(explicit) = std::env::var("FLUREE_MATERIALIZE_MAX_ROWS_PER_PASS")
        .ok()
        .and_then(|v| v.trim().parse::<i64>().ok())
        .filter(|v| *v >= 0)
    {
        return explicit;
    }
    let ceiling = i64::try_from(ceiling_bytes).unwrap_or(i64::MAX);
    rows_for_ceiling(ceiling, flake_bytes_per_row())
}

/// Fraction of the novelty ceiling one pass may spend.
///
/// A pass gets a QUARTER of the ceiling, not all of it, and the reason is a
/// production failure rather than caution. Spending the whole ceiling makes the
/// budget so large that it exceeds the table, `full_read_prefix` answers
/// `PlanFits`, no prefix is taken, no cursor is written — and the pass then fails
/// anyway in the APPLY, which is where novelty is actually spent. The bound has to
/// ENGAGE to be worth anything, and a budget bigger than the table cannot engage.
///
/// Observed 2026-08-18: raising the ceiling 8 MiB -> 96 MiB took the budget to
/// ~932k rows against a 733,608-row table, so the bound stopped firing entirely
/// while two of four targets still could not absorb the window. Raising the
/// ceiling had DISABLED the mechanism meant to chip away at it.
///
/// A quarter is also the honest share: the ceiling is per-ledger and 17 sources
/// commit into it, so one table's pass laying claim to all of it was never right.
/// It matches the per-transaction budget's own `reindexMaxBytes / 4` derivation,
/// and it leaves margin for `flake_bytes_per_row` being an UNDER-estimate — it was
/// measured per accumulated item, and a source row can yield several.
const PASS_CEILING_FRACTION: i64 = 4;

/// Rows that fit under a pass's share of `ceiling_bytes` at `bytes_per_row`,
/// floored at 1_000.
///
/// Split out from the env plumbing above so the arithmetic — the part that has
/// to be right — is testable without touching process-global state.
fn rows_for_ceiling(ceiling_bytes: i64, bytes_per_row: i64) -> i64 {
    if bytes_per_row <= 0 {
        return 1_000;
    }
    ((ceiling_bytes / PASS_CEILING_FRACTION) / bytes_per_row).max(1_000)
}

/// The outcome of sizing a full read down to a commit prefix.
///
/// Typed rather than `Option`, so the caller can say WHICH reason fired. Every
/// non-`Cut` outcome means "read it whole", and on a table whose window exceeds
/// the novelty ceiling that read cannot commit — an uncommitted window writes no
/// watermark, so the same read repeats on the next poll, forever. A silent
/// decline is therefore an invisible livelock, and one was: in production the
/// bound's success line never appeared across 16 consecutive passes and there was
/// nothing in the log to say why. Finding it needed a state-ledger query.
#[derive(Debug, PartialEq, Eq)]
enum FullReadCut {
    /// Cut after this commit sequence; keep every task at or below it.
    Cut(i64),
    /// The bound is switched off (`FLUREE_MATERIALIZE_MAX_ROWS_PER_PASS=0`).
    Disabled,
    /// The plan already fits the budget — not alarming, and not worth a warning.
    PlanFits,
    /// A data file carries no commit sequence, so no ordering — and therefore no
    /// cut — is safe.
    NoSequence,
    /// Every row sits in ONE commit, so there is no boundary short of the head to
    /// checkpoint at.
    SingleCommit,
}

impl FullReadCut {
    /// Operator-facing reason for declining to bound the read.
    fn reason(&self) -> &'static str {
        match self {
            Self::Cut(_) => "bounded",
            Self::Disabled => "the row bound is disabled",
            Self::PlanFits => "the plan already fits the row budget",
            Self::NoSequence => "a data file carries no commit sequence, so no cut is safe",
            Self::SingleCommit => {
                "every row is in a single commit, so there is no boundary short of the head"
            }
        }
    }

    /// Whether this outcome should be shouted about. `PlanFits` is the healthy
    /// small-read case and `Disabled` is a deliberate configuration choice;
    /// neither is news. The other two mean an unbounded read that may never
    /// commit.
    fn is_alarming(&self) -> bool {
        matches!(self, Self::NoSequence | Self::SingleCommit)
    }
}

/// The commit sequence to stop a full read at, or why it could not be cut.
///
/// Walks `tasks` (already sorted by `(data_sequence_number, path)`) accumulating
/// rows, and returns the sequence of the commit the budget ran out in. The whole
/// of that commit is kept: a cut INSIDE a commit leaves the target in a state no
/// snapshot names, and an unnameable state cannot be checkpointed.
///
/// DEPENDS ON `mor_guard` failing closed. A row-budgeted prefix is only sound
/// because the planner refuses merge-on-read delete files: a delete file with a
/// sequence ABOVE the cut that targets data files at or below it would be applied
/// by a later pass against rows this pass already committed as live. If MoR
/// delete support ever lands, this cut must keep the deletes that target its
/// prefix, or decline.
fn full_read_prefix(tasks: &[fluree_db_iceberg::scan::FileScanTask], max_rows: i64) -> FullReadCut {
    if max_rows <= 0 {
        return FullReadCut::Disabled;
    }
    let total: i64 = tasks.iter().map(|t| t.data_file.record_count).sum();
    if total <= max_rows {
        return FullReadCut::PlanFits;
    }
    let Some(last_seq) = tasks
        .iter()
        .filter_map(|t| t.data_sequence_number)
        .next_back()
    else {
        return FullReadCut::NoSequence;
    };
    let mut rows = 0i64;
    for t in tasks {
        let Some(seq) = t.data_sequence_number else {
            return FullReadCut::NoSequence;
        };
        rows = rows.saturating_add(t.data_file.record_count);
        if rows >= max_rows {
            if seq < last_seq {
                return FullReadCut::Cut(seq);
            }
            // The budget ran out inside the HEAD commit. Checkpointing at the
            // head is the whole read with extra bookkeeping — but declining
            // outright, which is what this used to do, is how a COMPACTED table
            // livelocks. A compaction rewrites the table into files that all
            // share one sequence number, so from then on the budget always lands
            // in the head commit, the read is never bounded, and if the window
            // is over the novelty ceiling it can never commit either.
            //
            // Fall back to the newest boundary STRICTLY BELOW the head. That is
            // a smaller pass than the budget asked for, and it is still forward
            // progress, which is the only property that matters here.
            return tasks
                .iter()
                .filter_map(|t| t.data_sequence_number)
                .filter(|s| *s < last_seq)
                .max()
                .map_or(FullReadCut::SingleCommit, FullReadCut::Cut);
        }
    }
    // Unreachable: `total > max_rows` guarantees the accumulator crosses the
    // budget above. Typed as the harmless outcome rather than a panic.
    FullReadCut::PlanFits
}

/// How a bounded full read records the prefix it applied.
#[derive(Debug, PartialEq, Eq)]
enum FullReadRoute {
    /// A retained snapshot names the prefix: report it as the scan's `to`, so the
    /// caller's existing watermark write lands there and the next pass is an
    /// ordinary incremental scan from it.
    Checkpoint(i64),
    /// Nothing retained short of the head names the prefix: persist the cut as a
    /// SEQUENCE cursor and let the next pass resume above it.
    Cursor,
}

/// Choose between the two, given the newest retained ancestor at or below the cut.
///
/// The cursor is the fallback, and it is what lets the bound take its FIRST step
/// on the tables it was written for. A table whose watermark has expired has, by
/// definition, lost its old snapshots, so the cut — which lands near the start of
/// the backlog — usually sits below every retained one and `checkpoint` is `None`.
/// Falling through to an unbounded read there was the livelock: the read exceeds
/// the novelty ceiling, defers, records nothing, and repeats. Recording the cut as
/// a cursor instead costs nothing — the prefix is already whole commits — and the
/// cursor route needs no snapshot at all.
///
/// The head is never a checkpoint: reporting `to` as the watermark while the
/// target holds a prefix would claim rows that were never applied.
fn route_full_read_cut(checkpoint: Option<i64>, to_snapshot_id: i64) -> FullReadRoute {
    match checkpoint {
        Some(id) if id != to_snapshot_id => FullReadRoute::Checkpoint(id),
        _ => FullReadRoute::Cursor,
    }
}

/// How far a sequence-bounded pass gets through the tasks above its cursor.
#[derive(Debug, PartialEq, Eq)]
enum SeqCut {
    /// Everything above the cursor fits the budget — the pass is COMPLETE, so the
    /// snapshot watermark may advance and no cursor need be kept.
    Complete,
    /// Only a prefix fits; this is the highest commit sequence it covers. The
    /// snapshot watermark must NOT advance.
    Prefix(i64),
}

/// Where to stop a full read that is resuming from a SEQUENCE cursor.
///
/// Sibling of [`full_read_prefix`], and the difference is what each needs to be
/// true. `full_read_prefix` hands back a sequence the caller must then name a
/// RETAINED snapshot for; on a table whose history has been expired away — the only
/// reason a full read is happening — there is no such snapshot, so it declines and
/// the read stays unbounded. A cursor needs nothing retained: Iceberg sequence
/// numbers are monotonic, never reused, and stay meaningful after the snapshot that
/// carried them is gone.
///
/// `None` when any task lacks a sequence: without a total order there is no safe
/// cut, and the caller falls back to the snapshot route.
fn sequence_prefix_cut(
    tasks: &[fluree_db_iceberg::scan::FileScanTask],
    cursor: i64,
    max_rows: i64,
) -> Option<SeqCut> {
    if tasks.iter().any(|t| t.data_sequence_number.is_none()) {
        return None;
    }
    // Tasks arrive sorted by `(data_sequence_number, path)`, so "above the cursor"
    // is a suffix and the walk below is in commit order.
    let above: Vec<&fluree_db_iceberg::scan::FileScanTask> = tasks
        .iter()
        .filter(|t| t.data_sequence_number.is_some_and(|sq| sq > cursor))
        .collect();
    if above.is_empty() {
        return Some(SeqCut::Complete);
    }
    let total: i64 = above.iter().map(|t| t.data_file.record_count).sum();
    if max_rows <= 0 || total <= max_rows {
        return Some(SeqCut::Complete);
    }
    let last_seq = above.last()?.data_sequence_number?;
    let mut rows = 0i64;
    for t in &above {
        let sq = t.data_sequence_number?;
        rows = rows.saturating_add(t.data_file.record_count);
        if rows >= max_rows {
            // Keep the WHOLE commit the budget ran out in: a cut inside one leaves
            // the target holding part of a commit, which no cursor can honestly
            // describe. Landing in the newest commit means the budget covers
            // everything above the cursor, so the pass is complete, not a prefix.
            return Some(if sq < last_seq {
                SeqCut::Prefix(sq)
            } else {
                SeqCut::Complete
            });
        }
    }
    Some(SeqCut::Complete)
}

/// Field ids to project for `projection` against `schema`: every non-nested
/// field when `projection` is empty, else the named columns that exist in the
/// schema (unknown names are skipped — the consumer treats them as absent).
fn projected_field_ids(
    schema: &fluree_db_iceberg::metadata::Schema,
    projection: &[String],
) -> Vec<i32> {
    if projection.is_empty() {
        schema
            .fields
            .iter()
            .filter(|f| !f.is_nested())
            .map(|f| f.id)
            .collect()
    } else {
        projection
            .iter()
            .filter_map(|col| schema.field_by_name(col).map(|f| f.id))
            .collect()
    }
}

/// Translate resolved scan filters into an Iceberg pushdown `Expression` for
/// file pruning. Filters on unknown columns are skipped; an empty result is
/// `None`. Conservative — pruning never drops matching rows because the
/// in-engine FILTER still runs.
///
/// The engine compares the terms a mapping makes of a column's cells, and the
/// reader the cells. Under a datatype that does not hold a cell's value the
/// two differ: a decimal `-0.05` read as `xsd:float` is below `-0.05`. So a
/// comparison of a numeric column's terms is pushed as the cells whose terms
/// pass it ([`on_cells`](fluree_db_query::r2rml::cells::on_cells)) — under a
/// datatype that rounds the cells, a range a little wider than those — and
/// not at all where that is not stated.
fn build_iceberg_filter(
    filters: &[ScanFilter],
    schema: &fluree_db_iceberg::metadata::Schema,
) -> Option<Expression> {
    let mut comparisons = Vec::new();
    for f in filters {
        let Some(field) = schema.field_by_name(&f.column) else {
            continue;
        };
        if let Some(datatype) = &f.datatype {
            if let Some(cells) = numeric_cells(field.type_string(), &f.value) {
                comparisons.extend(term_comparisons(f, datatype, cells, field.id));
                continue;
            }
        }
        // Item 7 (F-AUD-5): a set-membership filter builds `Expression::In` — the
        // backend keeps a file iff ANY member could lie in its column bounds
        // (pruning.rs). It is pushed whole or not at all: if a single member
        // cannot be represented against this physical column, the WHOLE `In` is
        // dropped (a partial `In` could prune a file a missing member's rows need).
        if f.op == ScanCmpOp::In {
            if let ScanValue::Set(members) = &f.value {
                if let Some(values) = set_members_to_literals(field.type_string(), members, true) {
                    comparisons.push(Expression::in_list(field.id, f.column.clone(), values));
                }
            }
            continue;
        }
        let op = match f.op {
            ScanCmpOp::Eq => ComparisonOp::Eq,
            ScanCmpOp::NotEq => ComparisonOp::NotEq,
            ScanCmpOp::Lt => ComparisonOp::Lt,
            ScanCmpOp::LtEq => ComparisonOp::LtEq,
            ScanCmpOp::Gt => ComparisonOp::Gt,
            ScanCmpOp::GtEq => ComparisonOp::GtEq,
            // Handled above; `In` never reaches the scalar `ComparisonOp` mapping.
            ScanCmpOp::In => continue,
        };
        let equality = op == ComparisonOp::Eq;
        let Some(value) = scan_value_to_literal(field.type_string(), &f.value, equality) else {
            continue;
        };
        comparisons.push(Expression::Comparison {
            field_id: field.id,
            column: f.column.clone(),
            op,
            value,
        });
    }
    match comparisons.len() {
        0 => None,
        1 => comparisons.into_iter().next(),
        _ => Some(Expression::And(comparisons)),
    }
}

/// The cells of a `field_type` column, when a comparison of its terms with
/// `value` is one of numbers: a decimal or a floating-point column, or an
/// integer column compared with a number.
fn numeric_cells(
    field_type: Option<&str>,
    value: &ScanValue,
) -> Option<fluree_db_tabular::FieldType> {
    use fluree_db_iceberg::io::batch::IcebergFieldTypeExt;
    use fluree_db_tabular::FieldType;
    fn is_a_number(value: &ScanValue) -> bool {
        match value {
            ScanValue::Int(_) | ScanValue::Double(_) | ScanValue::Decimal { .. } => true,
            ScanValue::Set(members) => members.iter().all(is_a_number),
            _ => false,
        }
    }
    match FieldType::from_iceberg_type(field_type?)? {
        cells @ (FieldType::Decimal { .. } | FieldType::Float32 | FieldType::Float64) => {
            Some(cells)
        }
        cells @ (FieldType::Int32 | FieldType::Int64) if is_a_number(value) => Some(cells),
        _ => None,
    }
}

/// A comparison of the terms `datatype` makes of a numeric column, as the
/// comparisons of its `cells` that every row it keeps passes. A test with no
/// literal here is left out, which keeps more rows and no fewer: a `float`
/// column's among them, whose bounds the reader does not compare.
fn term_comparisons(
    filter: &ScanFilter,
    datatype: &str,
    cells: fluree_db_tabular::FieldType,
    field_id: i32,
) -> Vec<Expression> {
    use fluree_db_query::r2rml::cells::{on_cells, CellValue};
    fn literal(value: &CellValue, cells: fluree_db_tabular::FieldType) -> Option<LiteralValue> {
        use fluree_db_tabular::FieldType;
        Some(match (value, cells) {
            (CellValue::Int(n), FieldType::Int32) => LiteralValue::Int32(i32::try_from(*n).ok()?),
            (CellValue::Int(n), FieldType::Int64) => LiteralValue::Int64(*n),
            (CellValue::Double(d), FieldType::Float64) => LiteralValue::Float64(*d),
            (CellValue::Decimal { unscaled, scale }, FieldType::Decimal { .. }) => {
                LiteralValue::Decimal {
                    unscaled: *unscaled,
                    scale: *scale,
                }
            }
            _ => return None,
        })
    }
    // With numeric pushdown off, an integer is not compared with a decimal
    // column's bounds.
    let integer = |value: &ScanValue| !matches!(value, ScanValue::Decimal { .. });
    let reverted = matches!(cells, fluree_db_tabular::FieldType::Decimal { .. })
        && match &filter.value {
            ScanValue::Set(members) => members.iter().any(integer),
            value => integer(value),
        }
        && !iceberg_numeric_stats_enabled();
    let Some(on) = on_cells(cells, Some(datatype), filter.op, &filter.value).filter(|_| !reverted)
    else {
        return Vec::new();
    };
    on.tests
        .iter()
        .filter_map(|test| {
            let column = filter.column.clone();
            let op = match (test.op, &test.value) {
                (ScanCmpOp::In, CellValue::Set(members)) => {
                    let values = members
                        .iter()
                        .map(|member| literal(member, cells))
                        .collect::<Option<Vec<_>>>()?;
                    return Some(Expression::in_list(field_id, column, values));
                }
                (ScanCmpOp::In, _) => return None,
                (ScanCmpOp::Eq, _) => ComparisonOp::Eq,
                (ScanCmpOp::NotEq, _) => ComparisonOp::NotEq,
                (ScanCmpOp::Lt, _) => ComparisonOp::Lt,
                (ScanCmpOp::LtEq, _) => ComparisonOp::LtEq,
                (ScanCmpOp::Gt, _) => ComparisonOp::Gt,
                (ScanCmpOp::GtEq, _) => ComparisonOp::GtEq,
            };
            Some(Expression::Comparison {
                field_id,
                column,
                op,
                value: literal(&test.value, cells)?,
            })
        })
        .collect()
}

/// Map each member of an `IN` set to an Iceberg [`LiteralValue`] against the
/// column's physical type, or `None` if ANY member cannot be represented — a
/// partial `IN` could prune a file that a dropped member's rows live in, which
/// the in-engine FILTER could then never recover. Reuses the exact scalar
/// conversion the single-value pushdown uses, so member soundness is identical.
fn set_members_to_literals(
    field_type: Option<&str>,
    members: &[ScanValue],
    equality: bool,
) -> Option<Vec<LiteralValue>> {
    let mut out = Vec::with_capacity(members.len());
    for m in members {
        out.push(scan_value_to_literal(field_type, m, equality)?);
    }
    Some(out)
}

/// Translate one scalar [`ScanValue`] to an Iceberg pushdown [`LiteralValue`]
/// against a column of the given physical type, or `None` to skip the push
/// (leaving the in-engine FILTER as the authority). Shared by the single-value
/// `Comparison` path and the set-membership `In` path; `equality` says the value
/// is compared by `=` or `IN`.
fn scan_value_to_literal(
    field_type: Option<&str>,
    value: &ScanValue,
    equality: bool,
) -> Option<LiteralValue> {
    Some(match value {
        // Not against a string column: the reader would compare the cast text
        // `"true"`, where the operator matches a constant loosely (`"1"` too).
        ScanValue::Bool(_) if field_type == Some("string") => return None,
        ScanValue::Bool(b) => LiteralValue::Boolean(*b),
        // Push a Date literal only against a physically-`date` column. The
        // Arrow reader applies it as an exact row filter (casting the column
        // to text), but the operator enforces with a lenient `Date::parse`
        // that also accepts `"2024-01-15Z"` / offset forms. On a physically
        // string column the operator would keep such a row while the row
        // filter drops it — so gate the pushdown to keep it a strict subset.
        ScanValue::Date(d) => match field_type {
            Some("date") => LiteralValue::Date(*d),
            _ => return None,
        },
        // Iceberg `int` is 32-bit, `long` 64-bit; against a `decimal` column an
        // integer pushes as an EXACT scale-0 decimal when numeric pushdown is
        // on (else stays `Int64` → no prune). An out-of-i32-range literal on an
        // `int` column is skipped rather than wrapped. See `int_pushdown_literal`.
        // Nor against a string column: the cast text "10" misses a cell "010"
        // the operator's integer parse matches, and "10" < "5" as text.
        ScanValue::Int(_) if field_type == Some("string") => return None,
        ScanValue::Int(n) => int_pushdown_literal(*n, field_type, iceberg_numeric_stats_enabled())?,
        // A string literal compares as a string. The reader would cast it to a
        // non-string column's type and compare values instead, which is another
        // comparison: an un-annotated integer column's literal is "10", and
        // "10" < "5". So a string goes to a string column, or, by equality, to a
        // column whose cell renders as exactly that string (see
        // `rendered_cell_literal`).
        ScanValue::Str(s) => match field_type {
            Some("string") => LiteralValue::String(s.clone()),
            _ if equality => rendered_cell_literal(field_type, s)?,
            _ => return None,
        },
        // xsd:double / xsd:float FILTER value. Push only against a physically
        // `double` column (exact f64 bounds); a `float` column would need an
        // f64→f32 narrowing that can round the literal and over-prune a range,
        // so skip it — the in-engine FILTER still applies.
        ScanValue::Double(d) => match field_type {
            Some("double") => LiteralValue::Float64(*d),
            // A binary float → decimal coercion is not exact in general, so a
            // double literal is NOT pushed against a decimal column (keep is
            // correct; the in-engine FILTER enforces). Breadcrumb per the
            // decline-observably ruling.
            Some(t) if t.starts_with("decimal") => {
                debug!(
                    field_type = ?field_type,
                    "double literal vs decimal column: pushdown declined (inexact float→decimal); in-engine FILTER enforces"
                );
                return None;
            }
            _ => return None,
        },
        // xsd:decimal FILTER value. Push only against a `decimal(...)` column;
        // the literal keeps its own scale and the bound compare normalizes it
        // against the column's scale. Row-group stats prune only when the
        // column is FLBA-encoded (see `prunable_stats`); file-level manifest
        // bounds prune regardless.
        ScanValue::Decimal { unscaled, scale } => match field_type {
            Some(t) if t.starts_with("decimal") => LiteralValue::Decimal {
                unscaled: *unscaled,
                scale: *scale,
            },
            // A decimal literal against an integer column has no exact
            // cross-type bound compare, so it is NOT pushed (keep is correct).
            // Breadcrumb per the decline-observably ruling.
            Some("int" | "long") => {
                debug!(
                    field_type = ?field_type,
                    "decimal literal vs integer column: pushdown declined (no exact cross-type bound compare); in-engine FILTER enforces"
                );
                return None;
            }
            _ => return None,
        },
        // A reversed subject-template key: coerce the raw string to the
        // column's physical type. A key that parses as an integer pushes as an
        // integer literal against an `int`/`long`/`decimal` column — including
        // a `decimal` of any scale (the Arrow reader casts the integer to the
        // column's decimal type; row-group stats conservatively skip
        // decimals). A `string` column pushes the raw string. A key that is
        // not integer-valued, or any other physical type
        // (float/date/timestamp/boolean), skips the pushdown — the operator
        // still enforces the subject equality either way.
        ScanValue::TemplateKey(s) => match field_type {
            Some("int") => match s.parse::<i32>() {
                Ok(v) => LiteralValue::Int32(v),
                Err(_) => return None,
            },
            Some(t) if t == "long" || t.starts_with("decimal") => match s.parse::<i64>() {
                Ok(v) => LiteralValue::Int64(v),
                Err(_) => return None,
            },
            Some("string") => LiteralValue::String(s.clone()),
            _ => return None,
        },
        // Item 10 (F-AUD-11): a dateTime pushes to MANIFEST-level pruning, and only
        // when the literal's frame matches the column's timestamp type — a tz-aware
        // (UTC) literal against `timestamptz`, a naive (wall-clock) literal against
        // `timestamp`. Any other pairing (frame mismatch or non-timestamp column)
        // declines: the micros would not be comparable to the file's decoded bounds,
        // and pushing anyway could over-prune. The in-engine FILTER stays authority.
        ScanValue::Timestamp { micros, tz } => match (field_type, tz) {
            (Some("timestamptz"), true) => LiteralValue::TimestampTz(*micros),
            (Some("timestamp"), false) => LiteralValue::Timestamp(*micros),
            _ => {
                debug!(
                    field_type = ?field_type,
                    tz_aware = tz,
                    "dateTime pushdown declined: literal frame does not match the column's timestamp type; in-engine FILTER enforces"
                );
                return None;
            }
        },
        // A set is never a scalar literal — the `In` path handles it member by
        // member (each member IS a scalar `ScanValue`, so this is unreachable for
        // a well-formed filter; declining defensively is never wrong).
        ScanValue::Set(_) => return None,
    })
}

/// The order an Iceberg column's file bounds sort in, as the engine's
/// [`TermOrder`] they agree with; `None` for a type the scan-side top-k does
/// not order by (nanosecond timestamps, whose cells hold microseconds, among
/// them).
fn bound_order(field_type: Option<&str>) -> Option<TermOrder> {
    Some(match field_type? {
        "string" => TermOrder::Lexical,
        "int" | "long" | "float" | "double" => TermOrder::Numeric,
        t if t.starts_with("decimal") => TermOrder::Numeric,
        "date" => TermOrder::Date,
        "timestamp" | "timestamptz" => TermOrder::Instant,
        "boolean" => TermOrder::Boolean,
        _ => return None,
    })
}

/// The cell value of a `field_type` column that an un-annotated mapping renders
/// as exactly `s`, as a pushdown literal: `"10"` → 10 on an integer column, but
/// nothing for `"010"`, which no cell renders. The constant is read as the
/// column's type and rendered back through the materializer itself, so a cell
/// equals `s` as a string exactly when it equals the literal as a value. A
/// float pushes only a finite, non-zero value: `NaN` equals nothing by value,
/// and `-0` and `0` render apart but compare equal. Any other type declines.
fn rendered_cell_literal(field_type: Option<&str>, s: &str) -> Option<LiteralValue> {
    use fluree_db_tabular::Column;
    let field_type = field_type?;
    let (cell, literal) = match field_type {
        "int" => {
            let n: i32 = s.parse().ok()?;
            (Column::Int32(vec![Some(n)]), LiteralValue::Int32(n))
        }
        "long" => {
            let n: i64 = s.parse().ok()?;
            (Column::Int64(vec![Some(n)]), LiteralValue::Int64(n))
        }
        "boolean" => {
            let b: bool = s.parse().ok()?;
            (Column::Boolean(vec![Some(b)]), LiteralValue::Boolean(b))
        }
        "date" => {
            let days = fluree_db_core::Date::parse(s).ok()?.days_since_epoch();
            (Column::Date(vec![Some(days)]), LiteralValue::Date(days))
        }
        "timestamp" | "timestamptz" => {
            let micros = fluree_db_core::DateTime::parse(s).ok()?.epoch_micros();
            if field_type == "timestamp" {
                (
                    Column::Timestamp(vec![Some(micros)]),
                    LiteralValue::Timestamp(micros),
                )
            } else {
                (
                    Column::TimestampTz(vec![Some(micros)]),
                    LiteralValue::TimestampTz(micros),
                )
            }
        }
        "double" => {
            let f: f64 = s
                .parse()
                .ok()
                .filter(|f: &f64| f.is_finite() && *f != 0.0)?;
            (Column::Float64(vec![Some(f)]), LiteralValue::Float64(f))
        }
        "float" => {
            let f: f32 = s
                .parse()
                .ok()
                .filter(|f: &f32| f.is_finite() && *f != 0.0)?;
            (Column::Float32(vec![Some(f)]), LiteralValue::Float32(f))
        }
        t if t.starts_with("decimal(") => {
            let (precision, scale) = decimal_precision_scale(t)?;
            let unscaled = decimal_unscaled(s, scale)?;
            let cell = Column::Decimal {
                values: vec![Some(unscaled)],
                precision,
                scale,
            };
            // The cell carries the column's precision; a literal has none of
            // its own (the reader compares it against the column's type).
            let literal = LiteralValue::Decimal { unscaled, scale };
            (cell, literal)
        }
        _ => return None,
    };
    let rendered = fluree_db_r2rml::materialize::lexical_column(&cell);
    let Column::String(rendered) = rendered.as_ref() else {
        return None;
    };
    (rendered.first()?.as_deref() == Some(s)).then_some(literal)
}

/// `(precision, scale)` of an Iceberg `decimal(p,s)` type string.
fn decimal_precision_scale(type_string: &str) -> Option<(u8, i8)> {
    let args = type_string.strip_prefix("decimal(")?.strip_suffix(')')?;
    let (p, s) = args.split_once(',')?;
    Some((p.trim().parse().ok()?, s.trim().parse().ok()?))
}

/// The unscaled value of a plain decimal string (`-0.05`) at `scale`, or
/// `None` when it has more fractional digits than the scale holds.
fn decimal_unscaled(s: &str, scale: i8) -> Option<i128> {
    let width = usize::try_from(scale).ok()?;
    let (negative, digits) = s.strip_prefix('-').map_or((false, s), |d| (true, d));
    let (int, frac) = digits.split_once('.').unwrap_or((digits, ""));
    if int.is_empty()
        || frac.len() > width
        || !int.bytes().chain(frac.bytes()).all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let n: i128 = format!("{int}{frac:0<width$}").parse().ok()?;
    Some(if negative { -n } else { n })
}

// =============================================================================
// Iceberg/R2RML Graph Source Creation
// =============================================================================

impl crate::Fluree {
    /// Create an R2RML graph source (Iceberg table with R2RML mapping).
    ///
    /// For `R2rmlMappingInput::Content`, validates the mapping content and
    /// stores it to CAS. For `R2rmlMappingInput::Address`, validates from
    /// the pre-existing storage address.
    pub async fn create_r2rml_graph_source(
        &self,
        config: R2rmlCreateConfig,
    ) -> Result<R2rmlCreateResult> {
        let graph_source_id = config.graph_source_id();
        info!(graph_source_id = %graph_source_id, "Creating R2RML graph source");

        config.validate()?;
        let (model_instance, mut model_warnings) = self
            .validate_source_model(config.iceberg.model.as_deref())
            .await?;
        self.refuse_direct_storage_the_policy_refuses(
            &graph_source_id,
            &config.iceberg.to_iceberg_gs_config(),
        )
        .await?;

        let registered = self
            .register_r2rml_mapping(
                &graph_source_id,
                &config.mapping,
                config.mapping_media_type.as_deref(),
                SqlQueryPolicy::RestrictedSubset,
            )
            .await?;
        let (triples_map_count, mut table_names, mapping_validated) = registered.summary();
        // An `rr:sqlQuery` map reads its FROM table: report that, not the
        // query's alias.
        if let Some(compiled) = &registered.compiled {
            table_names = crate::ledger_info::mapping_source_tables(compiled);
            if config.iceberg.model.is_some() {
                model_warnings.extend(fluree_db_query::r2rml::class_overlap_warnings(compiled));
            }
        }
        let mapping_address = registered.address;
        let table_count = table_names.len();

        // Store config with CAS mapping address
        let mut iceberg_config = config.to_iceberg_gs_config(&mapping_address);
        iceberg_config.model_instance = model_instance;
        let config_json = iceberg_config
            .to_json()
            .map_err(|e| crate::ApiError::Config(format!("Failed to serialize config: {e}")))?;

        // Load the tables before publishing, from the configuration about to
        // be published, so a row filter the live table refuses refuses the
        // registration instead of every query's first read. One provider for
        // the probe and the key lookups after publishing, so each table is
        // resolved once.
        let provider = FlureeR2rmlProvider::new(self);
        let probe = self
            .probe_tables(
                &provider,
                &graph_source_id,
                SourceConfig {
                    json: &config_json,
                    iceberg: &iceberg_config,
                },
                &table_names,
                config.iceberg.is_direct(),
            )
            .await;
        if let Some(compiled) = &registered.compiled {
            check_query_maps_against_tables(compiled, &probe.loaded)?;
            refuse_missing_mapped_columns(compiled, &probe.loaded)?;
        }

        self.publisher()?
            .publish_graph_source(
                &config.iceberg.name,
                config.iceberg.effective_branch(),
                GraphSourceType::Iceberg,
                &config_json,
                &[],
            )
            .await?;

        let connection_check = probe.check;
        let connection_tested = connection_check.is_verified();
        let diagnostics = match &registered.compiled {
            Some(compiled) if connection_tested => {
                registered_keyless_maps(
                    &provider,
                    &graph_source_id,
                    compiled,
                    QueryTables::FromTable,
                    KeyRemedy::DeclareOrIdentifierFields,
                )
                .await
            }
            _ => Vec::new(),
        };

        info!(graph_source_id = %graph_source_id, mapping_address = %mapping_address, connection_tested, "Created R2RML graph source");

        Ok(R2rmlCreateResult {
            model_warnings,
            graph_source_id,
            table_identifier: config.iceberg.table_identifier_display(),
            catalog_uri: config.iceberg.catalog_uri_or_location().to_string(),
            mapping_source: mapping_address,
            triples_map_count,
            table_count,
            table_names,
            connection_tested,
            connection_check,
            mapping_validated,
            diagnostics,
        })
    }

    /// Refuse to register a Direct source whose storage this instance's policy
    /// refuses. A Direct source's location is its configuration, so its storage
    /// is decided here as a query would decide it ([`plan_storage`]; a Google
    /// identity still proves itself by minting a token). A refusal the
    /// configuration and policy decide
    /// ([`IcebergError::is_configuration_refusal`]) fails the registration with
    /// the typed error a query would report. Any other failure (a token
    /// exchange that failed) is left to query time, as the location's
    /// reachability always was. A catalog source learns its location only from
    /// the catalog, so its storage is decided at query time.
    async fn refuse_direct_storage_the_policy_refuses(
        &self,
        graph_source_id: &str,
        config: &IcebergGsConfig,
    ) -> Result<()> {
        let fluree_db_iceberg::config::CatalogConfig::Direct { table_location } = &config.catalog
        else {
            return Ok(());
        };
        match plan_storage(
            &config.catalog,
            &config.storage_io(),
            table_location,
            self.identity_context(),
        )
        .await
        {
            Ok(_) => Ok(()),
            Err(refusal) if refusal.is_configuration_refusal() => Err(
                match super::iceberg_catalog::identity_query_error(refusal) {
                    Ok(typed) => crate::ApiError::Query(typed),
                    Err(other) => crate::ApiError::Config(other.to_string()),
                },
            ),
            Err(other) => {
                warn!(graph_source_id = %graph_source_id, error = %other, "Could not decide the Direct source's storage; it is decided again at query time");
                Ok(())
            }
        }
    }

    /// Load each table a source about to be published reads, the way its
    /// queries will, within [`REGISTRATION_PROBE_BUDGET`]. A failure or an
    /// expired budget is logged and returned as the outcome, never as an
    /// error, so it cannot fail registration. What did load is returned for
    /// the checks that need a table's schema.
    async fn probe_tables(
        &self,
        provider: &FlureeR2rmlProvider<'_>,
        graph_source_id: &str,
        config: SourceConfig<'_>,
        table_names: &[String],
        direct: bool,
    ) -> TableProbe {
        let probe = self
            .probe_tables_using(
                provider,
                graph_source_id,
                config,
                table_names,
                direct,
                REGISTRATION_PROBE_BUDGET,
            )
            .await;
        match &probe.check {
            ConnectionCheck::Verified => {}
            ConnectionCheck::NoTables => {
                debug!(
                    graph_source_id = %graph_source_id,
                    "No mapped table to load: the mapping could not be read"
                );
            }
            ConnectionCheck::ClientFailed { error } => {
                warn!(
                    graph_source_id = %graph_source_id,
                    error = %error,
                    "Could not build the catalog client - graph source was created but may fail at query time"
                );
            }
            ConnectionCheck::TableFailed { table, error } => {
                warn!(
                    graph_source_id = %graph_source_id,
                    table = %table,
                    error = %error,
                    "Could not load a mapped table - graph source was created but may fail at query time"
                );
            }
            ConnectionCheck::CatalogUnreachable { table, error } => {
                warn!(
                    graph_source_id = %graph_source_id,
                    table = %table,
                    error = %error,
                    "The catalog did not answer for a mapped table - graph source was created but may fail at query time"
                );
            }
            ConnectionCheck::TimedOut {
                loaded,
                total,
                budget_secs,
            } => {
                warn!(
                    graph_source_id = %graph_source_id,
                    loaded,
                    total,
                    budget_secs,
                    "Loading the mapped tables ran past the registration budget ({loaded} of {total} loaded) - graph source was created but is not verified"
                );
            }
        }
        probe
    }

    /// Load each named table the way its queries do (`load_table_context`):
    /// through the catalog's `loadTable` for REST, AWS Glue and S3 Tables, and
    /// by resolving the table's current metadata at its location for Direct (a
    /// warehouse root's per-table directory, the local-root guard, version-hint
    /// or metadata listing). Table metadata only, never a manifest or data
    /// file; the first failure ends it, and so does `budget`. A catalog-mode
    /// (`!direct`) table failure with no sign of a catalog answer is
    /// [`ConnectionCheck::CatalogUnreachable`] ([`catalog_answered`]).
    #[cfg(test)]
    pub(crate) async fn probe_tables_within(
        &self,
        graph_source_id: &str,
        config: SourceConfig<'_>,
        table_names: &[String],
        direct: bool,
        budget: std::time::Duration,
    ) -> TableProbe {
        let provider = FlureeR2rmlProvider::new(self);
        self.probe_tables_using(
            &provider,
            graph_source_id,
            config,
            table_names,
            direct,
            budget,
        )
        .await
    }

    /// [`Self::probe_tables_within`] through `provider`, which keeps each
    /// table it loaded for reuse ([`FlureeR2rmlProvider::load_table_context`]):
    /// once the source is published, learning its tables' keys resolves no
    /// table a second time.
    async fn probe_tables_using(
        &self,
        provider: &FlureeR2rmlProvider<'_>,
        graph_source_id: &str,
        config: SourceConfig<'_>,
        table_names: &[String],
        direct: bool,
        budget: std::time::Duration,
    ) -> TableProbe {
        use futures::TryStreamExt;
        /// Catalog round trips in flight at once: a mapping over a warehouse
        /// can name dozens of tables, each its own `loadTable`.
        const CONCURRENT_LOADS: usize = 8;

        // A mapping that could not be read names no tables, and nothing else
        // names one: a catalog source's own `table` is the placeholder that
        // only satisfies the identifier shape, never a table to load.
        if table_names.is_empty() {
            return TableProbe {
                check: ConnectionCheck::NoTables,
                loaded: HashMap::new(),
            };
        }
        let loaded = std::sync::Mutex::new(HashMap::new());
        let probe = async {
            // One catalog client for every load below. The client cache does
            // not coalesce concurrent misses, and each build hydrates the
            // auth's secrets, so loads that each found it cold would build
            // one apiece.
            provider
                .warm_catalog_client(graph_source_id, config)
                .await
                .map_err(|error| ConnectionCheck::ClientFailed {
                    error: error.to_string(),
                })?;
            futures::stream::iter(table_names.iter().map(Ok))
                .try_for_each_concurrent(CONCURRENT_LOADS, |table| {
                    let loaded = &loaded;
                    async move {
                        let context = provider
                            .load_table_context_in(graph_source_id, config, table)
                            .await
                            .map_err(|error| {
                                let (table, answered) = (table.clone(), catalog_answered(&error));
                                let error = error.to_string();
                                if direct || answered {
                                    ConnectionCheck::TableFailed { table, error }
                                } else {
                                    ConnectionCheck::CatalogUnreachable { table, error }
                                }
                            })?;
                        provider.remember_context(graph_source_id, table, &context);
                        loaded
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .insert(table.clone(), context.metadata);
                        Ok(())
                    }
                })
                .await
        };
        let outcome = tokio::time::timeout(budget, probe).await;
        let loaded = loaded
            .into_inner()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let check = match outcome {
            Ok(Ok(())) => ConnectionCheck::Verified,
            Ok(Err(failed)) => failed,
            Err(_elapsed) => ConnectionCheck::TimedOut {
                loaded: loaded.len(),
                total: table_names.len(),
                budget_secs: budget.as_secs(),
            },
        };
        TableProbe { check, loaded }
    }

    /// Resolve a registration's mapping input to the address the record stores.
    ///
    /// Inline content must compile and is written to the source's content
    /// store. An address is read and compiled when the backend can; one that
    /// cannot be read registers unvalidated (`compiled: None`) and fails at
    /// query time instead. `sql_queries` says what the source does with an
    /// `rr:sqlQuery` logical table.
    pub(crate) async fn register_r2rml_mapping(
        &self,
        graph_source_id: &str,
        input: &crate::graph_source::config::R2rmlMappingInput,
        media_type: Option<&str>,
        sql_queries: SqlQueryPolicy,
    ) -> Result<RegisteredMapping> {
        use crate::graph_source::config::R2rmlMappingInput;
        let check = |compiled: &CompiledR2rmlMapping| {
            // Every query of such a source would answer no rows.
            if compiled.is_empty() {
                return Err(crate::ApiError::Config(EMPTY_MAPPING.to_string()));
            }
            match sql_queries {
                SqlQueryPolicy::Execute => Ok(()),
                SqlQueryPolicy::RestrictedSubset => {
                    super::row_filter::check_restricted_queries(compiled)
                        .map_err(crate::ApiError::Config)
                }
                SqlQueryPolicy::Refuse => reject_sql_queries(compiled),
            }
        };
        match input {
            R2rmlMappingInput::Content(content) => {
                let compiled = Self::compile_r2rml_content(content, media_type, "")?;
                check(&compiled)?;
                let cid = self
                    .graph_source_store(graph_source_id)?
                    .put(
                        fluree_db_core::ContentKind::GraphSourceMapping,
                        content.as_bytes(),
                    )
                    .await
                    .map_err(|e| {
                        crate::ApiError::Config(format!("Failed to store R2RML mapping: {e}"))
                    })?;
                Ok(RegisteredMapping {
                    address: cid.to_string(),
                    compiled: Some(compiled),
                })
            }
            R2rmlMappingInput::Address(address) => {
                let storage = self.admin_storage().ok_or_else(|| {
                    crate::ApiError::Config(
                        "address-based mappings are not supported on this backend".to_string(),
                    )
                })?;
                let compiled = match storage.read_bytes(address).await {
                    Ok(bytes) => match String::from_utf8(bytes)
                        .map_err(|e| crate::ApiError::Config(e.to_string()))
                        .and_then(|content| {
                            Self::compile_r2rml_content(&content, media_type, address)
                        }) {
                        Ok(compiled) => {
                            check(&compiled)?;
                            Some(compiled)
                        }
                        Err(e) => {
                            warn!(graph_source_id = %graph_source_id, error = %e, "Could not validate R2RML mapping from address");
                            None
                        }
                    },
                    Err(e) => {
                        warn!(graph_source_id = %graph_source_id, error = %e, "Could not read R2RML mapping from address");
                        None
                    }
                };
                Ok(RegisteredMapping {
                    address: address.clone(),
                    compiled,
                })
            }
        }
    }

    /// Compile R2RML content and return the compiled mapping.
    ///
    /// `source` is the mapping's filename, storage address, or content-addressed
    /// CID; it is only consulted to infer the format when no explicit
    /// `media_type` is given. Format selection goes through the shared
    /// [`fluree_db_r2rml::loader::MappingFormat`] resolver (default Turtle) so
    /// registration and query time can never disagree (issue #1397).
    pub(crate) fn compile_r2rml_content(
        content: &str,
        media_type: Option<&str>,
        source: &str,
    ) -> Result<fluree_db_r2rml::mapping::CompiledR2rmlMapping> {
        use fluree_db_r2rml::loader::MappingFormat;
        match MappingFormat::resolve(media_type, source) {
            MappingFormat::Turtle => fluree_db_r2rml::loader::R2rmlLoader::from_turtle(content)
                .map_err(|e| crate::ApiError::Config(format!("Failed to parse R2RML Turtle: {e}")))?
                .compile()
                .map_err(|e| {
                    crate::ApiError::Config(format!("Failed to compile R2RML mapping: {e}"))
                }),
            MappingFormat::JsonLd => Err(crate::ApiError::Config(
                "R2RML mapping must be in Turtle format. JSON-LD is not yet supported.".into(),
            )),
        }
    }

    /// Collect the distinct logical table names referenced by a compiled
    /// mapping, sorted for deterministic reporting.
    pub(crate) fn sorted_table_names(compiled: &CompiledR2rmlMapping) -> Vec<String> {
        let mut names: Vec<String> = compiled
            .table_names()
            .into_iter()
            .map(str::to_string)
            .collect();
        names.sort();
        names
    }
}

/// A registration's mapping as stored, and its compiled form when it could be
/// read (always, for inline content).
pub(crate) struct RegisteredMapping {
    pub(crate) address: String,
    pub(crate) compiled: Option<CompiledR2rmlMapping>,
}

impl RegisteredMapping {
    /// `(triples map count, sorted table names, validated)` for a create result.
    pub(crate) fn summary(&self) -> (usize, Vec<String>, bool) {
        match &self.compiled {
            Some(c) => (c.len(), crate::Fluree::sorted_table_names(c), true),
            None => (0, Vec::new(), false),
        }
    }
}

// =============================================================================
// R2RML Provider Implementation
// =============================================================================

/// Provider for R2RML graph source query integration.
///
/// This provider implements the `R2rmlProvider` and `R2rmlTableProvider` traits
/// required by the query engine to execute R2RML-backed queries against
/// Iceberg tables.
///
/// # Usage
///
/// ```ignore
/// use fluree_db_api::FlureeR2rmlProvider;
///
/// let provider = FlureeR2rmlProvider::new(&fluree);
/// let ctx = ExecutionContext::new(&db, &vars)
///     .with_r2rml_providers(&provider, &provider);
/// ```
pub struct FlureeR2rmlProvider<'a> {
    fluree: &'a crate::Fluree,
    /// This query's graph-source state, built at the provider's first use.
    /// Every query carries a provider and most never read a graph source, so
    /// a query that reads none never builds it.
    state: std::sync::OnceLock<QueryState>,
    /// The sources the query reads among, when it is limited to some. Kept
    /// beside `state`, so setting it does not build that.
    readable: std::sync::OnceLock<Arc<std::collections::HashSet<fluree_db_core::LedgerId>>>,
}

/// One query's graph-source state: what [`FlureeR2rmlProvider`] pins, caches
/// and memoizes for the query it serves.
#[derive(Default)]
struct QueryState {
    /// Query-scoped catalog state. The provider is constructed once per query, so
    /// this caches the REST client (OAuth token) and `loadTable` responses for
    /// the lifetime of one query — collapsing the per-scan REST round-trip storm
    /// and pinning a single Iceberg snapshot across the query.
    session: std::sync::Arc<super::catalog_session::IcebergCatalogSession>,
    /// Per-source table-state pins for this query (`alias@time:` / `@snapshot:`),
    /// consulted by every scan and count of the source. See
    /// [`R2rmlTableProvider::pin_source_time`].
    source_times: std::sync::Mutex<std::collections::HashMap<String, SourceTime>>,
    /// Tables this provider resolved moments ago, by `(graph source, table)`:
    /// the next touch of a table in the same query (a scan after its key
    /// check, a count after its plan) reuses the resolution instead of
    /// repeating it. See [`FlureeR2rmlProvider::load_table_context`].
    recent_contexts: std::sync::Mutex<std::collections::HashMap<(String, String), RecentContext>>,
    /// Each `(graph source, logical table name)` this query has resolved to the
    /// table it scans and the rows it keeps; see [`FlureeR2rmlProvider::logical_scan`].
    logical_scans: std::sync::Mutex<
        std::collections::HashMap<(String, String), super::row_filter::LogicalScan>,
    >,
    /// Each graph name this query asked about, and whether it names a mapped
    /// graph source: every query path carries this provider, and a `GRAPH`
    /// over names bound from data asks once per row, so each name costs one
    /// nameservice lookup per query, not one per row.
    mapped: PerSource<bool>,
    /// Each graph name this query looked up in the nameservice, with the live
    /// record it found. Whichever reader asks first (the graph operator, the
    /// SQL lane's dispatch), a name costs one lookup per query.
    records: PerSource<Option<fluree_db_nameservice::GraphSourceRecord>>,
    /// The API sources this query has opened, and what it asked them.
    #[cfg(feature = "http")]
    api_sources: PerSource<Option<Arc<super::api::ApiSource>>>,
    #[cfg(feature = "http")]
    api_session: super::api::ApiSession,
}

/// What a query decided about each graph source it names.
type PerSource<T> = std::sync::Mutex<std::collections::HashMap<String, T>>;

fn recall<T: Clone>(known: &PerSource<T>, id: &str) -> Option<T> {
    let known = known
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    known.get(id).cloned()
}

fn remember<T: Clone>(known: &PerSource<T>, id: &str, value: &T) {
    known
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(id.to_string(), value.clone());
}

/// A [`TableContext`] a provider resolved, when, and under which pin.
struct RecentContext {
    at: std::time::Instant,
    pin: Option<SourceTime>,
    context: TableContext,
}

/// Whether a resolution made at `at` under `resolved_pin` serves a touch now
/// under `pin`: only the same pin (a pin set after an unpinned resolution
/// must resolve again), and only within [`RECENT_CONTEXT_REUSE`].
fn recent_context_serves(
    at: std::time::Instant,
    resolved_pin: Option<SourceTime>,
    pin: Option<SourceTime>,
    now: std::time::Instant,
) -> bool {
    resolved_pin == pin && now.saturating_duration_since(at) < RECENT_CONTEXT_REUSE
}

/// How long a resolved table is reused by later touches through the same
/// provider. A query's touches of one table come within milliseconds of each
/// other; the bound keeps a provider that lives longer than a query (a bulk
/// build) resolving afresh, so it sees new commits, and stays well inside the
/// session's refresh margin for expiring vended credentials (a context is
/// never served past a point the session would itself have reloaded it).
const RECENT_CONTEXT_REUSE: std::time::Duration = std::time::Duration::from_secs(10);

/// The snapshot a query reads for one table, and whether it is the table's
/// current snapshot — the one the `metadata_location`-keyed caches describe.
#[derive(Clone, Copy)]
struct SelectedSnapshot<'m> {
    snapshot: &'m fluree_db_iceberg::metadata::Snapshot,
    is_current: bool,
}

/// The flat type a mapping reads an Iceberg field as: `None` for a nested
/// field, or one of a type the reader does not decode.
pub(crate) fn iceberg_flat_type(
    field: &fluree_db_iceberg::metadata::SchemaField,
) -> Option<fluree_db_iceberg::FieldType> {
    use fluree_db_iceberg::io::batch::IcebergFieldTypeExt;
    if field.is_nested() {
        return None;
    }
    field
        .type_string()
        .and_then(fluree_db_iceberg::FieldType::from_iceberg_type)
}

/// [`keyless_map_diagnostics`] for a published source, with each logical
/// table's keys learned the way its queries learn them
/// ([`fluree_db_query::r2rml::effective_table_keys`]) through `provider`,
/// within [`REGISTRATION_PROBE_BUDGET`]. A table whose keys cannot be learned
/// (it does not load, or a key the mapping declares on it cannot hold) gets
/// no advisory: registration reports the first, and its queries refuse the
/// second. Past the budget, no advisory at all.
pub(crate) async fn registered_keyless_maps(
    provider: &FlureeR2rmlProvider<'_>,
    graph_source_id: &str,
    compiled: &CompiledR2rmlMapping,
    queries: QueryTables,
    remedy: KeyRemedy,
) -> Vec<fluree_db_r2rml::emit::Diagnostic> {
    let tables: std::collections::BTreeSet<&str> = compiled
        .triples_maps
        .values()
        .filter_map(|tm| tm.table_name())
        .collect();
    let learn = async {
        let mut keys = std::collections::HashMap::new();
        for table in tables {
            match fluree_db_query::r2rml::effective_table_keys(
                provider,
                compiled,
                graph_source_id,
                table,
                None,
            )
            .await
            {
                Ok(found) => {
                    keys.insert(table.to_string(), found);
                }
                Err(error) => {
                    debug!(graph_source_id = %graph_source_id, table = %table, error = %error, "Could not learn the table's keys at registration");
                }
            }
        }
        keys
    };
    match tokio::time::timeout(REGISTRATION_PROBE_BUDGET, learn).await {
        Ok(keys) => keyless_map_diagnostics(compiled, &keys, queries, remedy),
        Err(_elapsed) => {
            debug!(graph_source_id = %graph_source_id, "Learning the tables' keys ran past the registration budget");
            Vec::new()
        }
    }
}

/// [`R2rmlTableProvider::table_keys`] for a logical table over an Iceberg
/// table read under `schema` (the pinned snapshot's, under current names):
/// refuse a declared key naming a column the schema lacks, one that cannot
/// identify a row, or one the logical table's query does not select
/// (`selects`), then report the identifier fields as one key. `logical_table`
/// names the logical table in a refusal.
///
/// Identifier fields count only through format version 3: version 4 replaces
/// them with table constraints, and its readers must ignore them. A key whose
/// field is nested (no top-level column), cannot identify a row, or is not
/// selected is not reported. A row filter keeps a subset of the table's rows,
/// and no two rows of a subset agree on a key no two rows of the table agree
/// on, so the identifier fields hold for a filtered logical table too.
fn iceberg_table_keys(
    format_version: i32,
    schema: &fluree_db_iceberg::metadata::Schema,
    logical_table: &str,
    declared: &fluree_db_r2rml::TableKeys,
    selects: impl Fn(&str) -> bool,
) -> fluree_db_r2rml::R2rmlResult<Option<Vec<Vec<String>>>> {
    use fluree_db_r2rml::mapping::KeyColumn;
    let column = |name: &str| match schema.field_by_name(name) {
        Some(field) if selects(name) => KeyColumn::Typed(iceberg_flat_type(field)),
        _ => KeyColumn::Absent,
    };
    if let Some(name) = declared
        .iter()
        .flatten()
        .find(|name| schema.field_by_name(name).is_some() && !selects(name))
    {
        return Err(fluree_db_r2rml::R2rmlError::InvalidValue {
            property: "f:key".to_string(),
            message: format!(
                "on the logical table \"{logical_table}\", a key names column \"{name}\", \
                 which the query does not select"
            ),
        });
    }
    declared.check_columns(logical_table, column)?;
    let names: Option<Vec<String>> = schema
        .identifier_field_ids
        .iter()
        .map(|id| schema.field(*id).map(|field| field.name.clone()))
        .collect();
    Ok(identifier_fields_key(format_version, names, column))
}

/// The key an Iceberg table's identifier fields state for a logical table
/// over it, as [`R2rmlTableProvider::table_keys`] reports it: the
/// identifier columns (`identifier_columns`, by name; `None` when one of the
/// ids names no field) as one key, when the format still has readers honor
/// them (version 3 or older) and `column` says the logical table holds every
/// one as a column that can identify a row. `None` when it states none.
///
/// Shared by the query path and the dry-run (`validate_r2rml`), so a mapping
/// is told it is keyless exactly when its queries will find it so.
pub(crate) fn identifier_fields_key(
    format_version: i32,
    identifier_columns: Option<Vec<String>>,
    column: impl FnMut(&str) -> fluree_db_r2rml::mapping::KeyColumn,
) -> Option<Vec<Vec<String>>> {
    let names = identifier_columns.filter(|names| !names.is_empty())?;
    if format_version > 3 {
        return None;
    }
    let reported = fluree_db_r2rml::TableKeys::new([names]).retain_usable(column);
    (!reported.is_empty()).then(|| reported.iter().map(<[String]>::to_vec).collect())
}

/// Warn, once per process for each `(source, table, column)`, that a read of
/// `table` maps `column`, which its schema lacks.
fn warn_missing_column_once(
    graph_source_id: &str,
    table: &str,
    column: &str,
    schema: &fluree_db_iceberg::metadata::Schema,
) {
    use std::collections::HashSet;
    use std::sync::{Mutex, OnceLock};
    static WARNED: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    let key = format!("{graph_source_id}\u{1f}{table}\u{1f}{column}");
    let first = WARNED
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(key);
    if first {
        warn!(
            graph_source_id,
            table,
            column,
            available = ?schema.field_names(),
            "The mapping reads a column this table does not have; it maps to no triples"
        );
    }
}

/// Key for the per-snapshot file-list caches. The metadata's key alone names
/// the current snapshot's files (for a unique name, the key every pre-existing
/// entry was written under); a historical snapshot's list is just as immutable
/// and gets its own.
fn snapshot_cache_key(metadata: &MetadataKey, selected: SelectedSnapshot<'_>) -> SnapshotFilesKey {
    SnapshotFilesKey::new(
        metadata,
        (!selected.is_current).then_some(selected.snapshot.snapshot_id),
    )
}

impl<'a> FlureeR2rmlProvider<'a> {
    /// The row budget one FULL materialize pass may read before checkpointing.
    ///
    /// Derived from `Fluree::index_config`, the ceiling `at_max_novelty` actually
    /// compares novelty against, however it was configured. Public so a test that
    /// drains a real table can predict where the passes cut. See
    /// [`materialize_max_rows_per_pass`] for the derivation and its override.
    pub fn pass_row_budget(&self) -> i64 {
        materialize_max_rows_per_pass(self.fluree.index_config.reindex_max_bytes)
    }

    /// Create a new R2RML provider wrapping a Fluree instance.
    pub fn new(fluree: &'a crate::Fluree) -> Self {
        Self {
            fluree,
            state: std::sync::OnceLock::new(),
            readable: std::sync::OnceLock::new(),
        }
    }

    /// This query's state, built on first use.
    fn state(&self) -> &QueryState {
        self.state.get_or_init(QueryState::default)
    }

    /// The table a triples map's logical table scans, and the rows of it the
    /// map keeps: `table_name` is what
    /// [`TriplesMap::table_name`](fluree_db_r2rml::mapping::TriplesMap::table_name)
    /// returns, a table or an `rr:sqlQuery` alias. Every Iceberg read of a map's
    /// rows resolves through here, so the snapshot pin, the caches and the
    /// watermark are keyed by the real table, and no reader can scan the table
    /// without the map's filter. Memoized per query.
    pub(crate) async fn logical_scan(
        &self,
        graph_source_id: &str,
        table_name: &str,
    ) -> QueryResult<super::row_filter::LogicalScan> {
        use super::row_filter::LogicalScan;
        if !fluree_db_r2rml::mapping::LogicalTable::is_sql_query_alias(table_name) {
            return Ok(LogicalScan::table(table_name));
        }
        let key = (graph_source_id.to_string(), table_name.to_string());
        let memoized = self
            .state()
            .logical_scans
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&key)
            .cloned();
        if let Some(scan) = memoized {
            return Ok(scan);
        }
        let mapping = self.compiled_mapping(graph_source_id, None).await?;
        let scan = LogicalScan::resolve(&mapping, table_name).map_err(|e| {
            QueryError::InvalidQuery(format!("Graph source '{graph_source_id}': {e}"))
        })?;
        self.state()
            .logical_scans
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(key, scan.clone());
        Ok(scan)
    }

    /// Pins are keyed by the normalized `name:branch` id; the R2RML operator
    /// carries the GRAPH IRI as the user wrote it, which may omit the branch.
    fn pin_key(graph_source_id: &str) -> String {
        // A GRAPH IRI that is not a source id keys on itself and finds no pin.
        fluree_db_core::LedgerId::parse(graph_source_id)
            .map_or_else(|_| graph_source_id.to_string(), String::from)
    }

    /// This query's pin for `graph_source_id`, if any.
    fn source_time(&self, graph_source_id: &str) -> Option<SourceTime> {
        self.state()
            .source_times
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&Self::pin_key(graph_source_id))
            .copied()
    }

    /// A pin on a source the SQL lane serves cannot be honored there; refuse
    /// rather than read the live tables. View construction already refuses a
    /// pin on a non-Iceberg source, so this only guards the provider itself.
    #[cfg(feature = "sql")]
    fn refuse_pin_on_sql_source(&self, graph_source_id: &str) -> QueryResult<()> {
        match self.source_time(graph_source_id) {
            Some(_) => Err(QueryError::UnsupportedFeature(format!(
                "graph source '{graph_source_id}' is SQL-backed and does not support \
                 time-pinned reads"
            ))),
            None => Ok(()),
        }
    }

    /// The snapshot this query reads for `table_name`: the source's pin resolved
    /// against `metadata`, else the current snapshot. Both the scan and the
    /// COUNT shortcut select through here, so they cannot disagree. A pin that
    /// no retained snapshot satisfies is an error, never the current snapshot.
    /// `Ok(None)` is only an unpinned table with no snapshots.
    fn select_snapshot<'m>(
        &self,
        graph_source_id: &str,
        table_name: &str,
        metadata: &'m TableMetadata,
    ) -> QueryResult<Option<SelectedSnapshot<'m>>> {
        let snapshot = match self.source_time(graph_source_id) {
            None => metadata.current_snapshot(),
            Some(SourceTime::SnapshotId(snapshot_id)) => {
                Some(metadata.snapshot(snapshot_id).ok_or_else(|| {
                    QueryError::SnapshotNotFound {
                        table: table_name.to_string(),
                        snapshot_id,
                    }
                })?)
            }
            Some(SourceTime::AsOfTimestampMs(ms)) => Some(
                fluree_db_iceberg::metadata::select_snapshot(
                    metadata,
                    &SnapshotSelection::AsOfTime(ms),
                )
                .ok_or_else(|| QueryError::NoSnapshotAtTime {
                    table: table_name.to_string(),
                    requested: crate::time_resolve::epoch_ms_to_iso(ms),
                    oldest: fluree_db_iceberg::metadata::earliest_as_of_time_ms(metadata)
                        .map(crate::time_resolve::epoch_ms_to_iso),
                })?,
            ),
        };
        Ok(snapshot.map(|snapshot| SelectedSnapshot {
            snapshot,
            is_current: Some(snapshot.snapshot_id) == metadata.current_snapshot_id,
        }))
    }

    /// The live record `graph_source_id` names, looked up once per query:
    /// what [`Self::has_r2rml_mapping`] and the per-family dispatch probes
    /// ([`Self::sql_source`], [`Self::delta_source`]) decide on.
    ///
    /// The probes receive a GRAPH IRI as the query wrote it: the SQL lane asks
    /// about every constant `GRAPH <iri>` that names a dataset member, and a
    /// ledger's own graphs (`ledger#graph`, `urn:fluree:ledger#txn-meta`) are
    /// members too. An IRI that does not parse as a graph-source id names no
    /// source, so it is `Ok(None)` without a lookup. A failed lookup of a
    /// well-formed id still fails the query, so a nameservice outage cannot
    /// quietly send a real source down another plan. A source outside the
    /// query's limit ([`R2rmlTableProvider::limit_sources`]) is one no name
    /// has, and is not looked up.
    async fn dispatch_record(
        &self,
        graph_source_id: &str,
    ) -> QueryResult<Option<fluree_db_nameservice::GraphSourceRecord>> {
        if let Some(record) = recall(&self.state().records, graph_source_id) {
            return Ok(record);
        }
        let outside_limit = |id: &fluree_db_core::LedgerId| {
            self.readable
                .get()
                .is_some_and(|readable| !readable.contains(id))
        };
        let record = match fluree_db_core::LedgerId::parse(graph_source_id) {
            Ok(id) if outside_limit(&id) => None,
            Ok(id) => self
                .fluree
                .nameservice()
                .lookup_graph_source(&id)
                .await
                .map_err(|e| QueryError::Nameservice(e.to_string()))?
                // A drop leaves the record as a tombstone.
                .filter(|record| !record.retracted),
            // Not a name a graph source can have.
            Err(_) => None,
        };
        remember(&self.state().records, graph_source_id, &record);
        Ok(record)
    }

    /// The API source behind `graph_source_id`, or `None` for any other
    /// family. Decided once per query, like [`Self::sql_source`].
    #[cfg(feature = "http")]
    async fn api_source(
        &self,
        graph_source_id: &str,
    ) -> QueryResult<Option<Arc<super::api::ApiSource>>> {
        if let Some(decision) = recall(&self.state().api_sources, graph_source_id) {
            return Ok(decision);
        }
        let decision = match self.dispatch_record(graph_source_id).await? {
            Some(record) if record.source_type == GraphSourceType::Api => {
                super::refuse_unservable(&record)?;
                Some(Arc::new(
                    super::api::ApiSource::open(self.fluree, record).await?,
                ))
            }
            _ => None,
        };
        remember(&self.state().api_sources, graph_source_id, &decision);
        Ok(decision)
    }

    /// The SQL source behind `graph_source_id`, or `None` when it is
    /// Iceberg-backed or not a graph source. Decided once per query session:
    /// the nameservice lookup is not free on a storage-backed nameservice, and
    /// a query scans a source once per triples map it touches.
    #[cfg(feature = "sql")]
    async fn sql_source(
        &self,
        graph_source_id: &str,
    ) -> QueryResult<Option<Arc<super::sql::SqlSource>>> {
        if let Some(decision) = self.state().session.sql_dispatch(graph_source_id) {
            return Ok(decision);
        }
        let decision = match self.dispatch_record(graph_source_id).await? {
            Some(r) if r.source_type == GraphSourceType::Sql => Some(Arc::new(
                super::sql::SqlSource::open(self.fluree, &r).await?,
            )),
            _ => None,
        };
        self.state()
            .session
            .memo_sql_dispatch(graph_source_id, decision.clone());
        Ok(decision)
    }

    /// The Delta source behind `graph_source_id`, or `None` for any other
    /// family. Memoized per query like [`Self::sql_source`]; the memoized source
    /// also fixes the table versions this query reads.
    #[cfg(feature = "delta")]
    async fn delta_source(
        &self,
        graph_source_id: &str,
    ) -> QueryResult<Option<Arc<super::delta::DeltaSource>>> {
        if let Some(decision) = self.state().session.delta_dispatch(graph_source_id) {
            return Ok(decision);
        }
        let decision = match self.dispatch_record(graph_source_id).await? {
            Some(r) if r.source_type == GraphSourceType::Delta => {
                Some(Arc::new(super::delta::DeltaSource::open(&r)?))
            }
            _ => None,
        };
        self.state()
            .session
            .memo_delta_dispatch(graph_source_id, decision.clone());
        Ok(decision)
    }

    /// Resolve a graph source's storage backend, parsed table metadata, and
    /// metadata-location — the shared setup behind both full and incremental
    /// scans (REST/Direct × GCS/S3 × credentials × caching).
    ///
    /// TODO(dedup): `scan_table` still inlines this same setup + the
    /// `read_scan_tasks` read loop; once the incremental path is verified,
    /// refactor `scan_table` to call these helpers and drop the duplication.
    async fn prepare_iceberg_scan(
        &self,
        graph_source_id: &str,
        table_name: &str,
    ) -> QueryResult<(Arc<IcebergStorageBackend>, Arc<TableMetadata>, MetadataKey)> {
        // The materialization reads here apply no row filter, so an
        // `rr:sqlQuery` logical table must never reach them (the tracking
        // materializer refuses such a mapping up front).
        if fluree_db_r2rml::mapping::LogicalTable::is_sql_query_alias(table_name) {
            return Err(QueryError::InvalidQuery(format!(
                "Graph source '{graph_source_id}': rr:sqlQuery logical table '{table_name}' \
                 cannot be read by an incremental or windowed scan, which applies no row filter"
            )));
        }
        // Look up the graph source record to get Iceberg connection info
        let record = self
            .fluree
            .nameservice()
            .lookup_graph_source(graph_source_id)
            .await
            .map_err(|e| QueryError::Nameservice(e.to_string()))?
            // A drop leaves the record as a tombstone.
            .filter(|record| !record.retracted)
            .ok_or_else(|| {
                QueryError::InvalidQuery(format!("Graph source '{graph_source_id}' not found"))
            })?;

        require_iceberg_backed(&record, graph_source_id)?;
        let iceberg_config = IcebergGsConfig::from_json(&record.config).map_err(|e| {
            QueryError::Internal(format!(
                "Failed to parse Iceberg graph source config for '{graph_source_id}': {e}"
            ))
        })?;
        iceberg_config.validate().map_err(|e| {
            QueryError::InvalidQuery(format!(
                "Invalid Iceberg graph source config for '{graph_source_id}': {e}"
            ))
        })?;

        use fluree_db_iceberg::catalog::parse_table_identifier;
        use fluree_db_iceberg::config::CatalogConfig;
        use fluree_db_iceberg::SendDirectCatalogClient;

        let table_id = if !table_name.is_empty() {
            parse_table_identifier(table_name).map_err(|e| {
                QueryError::Internal(format!(
                    "Failed to parse table identifier '{table_name}': {e}"
                ))
            })?
        } else {
            iceberg_config.table_identifier().map_err(|e| {
                QueryError::Internal(format!("Failed to parse table identifier: {e}"))
            })?
        };

        // The effective Direct table location, captured for the relocated-table
        // remap inference below (None for REST).
        let mut direct_location: Option<String> = None;
        // The metadata the Direct location cache recorded (bounded by its TTL),
        // and whether this call resolved the location itself instead.
        let mut known_key: Option<MetadataKey> = None;
        let mut direct_resolved = false;
        let (mut load_response, storage, scope) = match &iceberg_config.catalog {
            CatalogConfig::Rest { .. }
            | CatalogConfig::Glue { .. }
            | CatalogConfig::S3Tables { .. } => {
                // A fresh catalog load: incremental and materialize reads want the
                // catalog's current pointer, not a cached one. The client is the
                // shared process-wide one (so REST `SecretRef` auth is hydrated, as
                // on the query path), and storage makes the query path's
                // decision (`super::storage`): a source that requires vended
                // credentials is never read with the process's ambient identity.
                let catalog = shared_catalog_client(
                    self.fluree,
                    graph_source_id,
                    &record.config,
                    &iceberg_config,
                )
                .await?
                .expect("a non-Direct source has a catalog client");
                let load_response = catalog
                    .load_table(
                        &table_id,
                        iceberg_config
                            .io
                            .requests_vended_credentials(&iceberg_config.catalog),
                    )
                    .await
                    .map_err(|e| storage_query_error("Failed to load table from catalog", e))?;
                let plan = plan_for(
                    self.fluree,
                    &iceberg_config,
                    &load_response.metadata_location,
                )
                .await?;
                let grant = CatalogGrant::from_load(&load_response, Some((&catalog, &table_id)));
                let storage = fresh_storage(&plan, &grant).await?;
                (load_response, storage, plan.scope().clone())
            }
            CatalogConfig::Direct { table_location } => {
                // Warehouse-root resolution — the same step the query path
                // (`load_table_context`) performs: when `table_location` is a
                // catalog-less multi-table ROOT, resolve THIS table's own
                // directory beneath it. Without this, pin resolution
                // (`current_snapshot_id`) and materialize scans read
                // `{root}/metadata/` and fail on any multi-table copy the
                // query path handles fine.
                //
                // A location whose leaf directory is NAMED AFTER the table
                // returns unchanged (that is the classifier — not "is this one
                // table"), so those sources are byte-identical. A single-table
                // location whose directory is named something else is treated
                // as a root here, exactly as the query path has always treated
                // it, so nothing that queries successfully today changes.
                let lt_key = super::catalog_session::IcebergCatalogSession::load_table_key(
                    graph_source_id,
                    &table_id.namespace,
                    &table_id.table,
                );
                // One decision for the whole Direct table (the root and the table
                // beneath it share a scheme and bucket).
                let plan = plan_for(self.fluree, &iceberg_config, table_location).await?;
                let effective_location = self
                    .resolve_direct_table_location(table_location, &table_id, &lt_key, &plan)
                    .await?;
                let table_location = &effective_location;
                // The RESOLVED table dir is what the relocation remap compares
                // against the metadata's own `location` — a warehouse root would
                // never match it. Mirrors the query path's ordering.
                direct_location = Some(effective_location.clone());

                // Storage through the session (the plan decides the backend: a
                // `file://` / absolute-path table reads the filesystem directly,
                // skipping the S3 client build and its credential-chain
                // resolution). Going through the session rather than building a
                // client here means the warehouse-root branch above — which
                // already built one to LIST the root — hands its client over
                // instead of having it constructed and discarded.
                let storage = session_storage(
                    &self.state().session,
                    &lt_key,
                    &plan,
                    &CatalogGrant::direct(),
                )
                .await?;
                let scope = plan.scope();
                let cache = self.fluree.r2rml_cache();
                let load_response = if let Some(metadata) = cache
                    .get_direct_metadata_location(scope, table_location)
                    .await
                {
                    let load_response = fluree_db_iceberg::catalog::LoadTableResponse {
                        metadata_location: metadata.location().to_string(),
                        config: std::collections::HashMap::default(),
                        credentials: None,
                        metadata: None,
                    };
                    known_key = Some(metadata);
                    load_response
                } else {
                    let direct_catalog =
                        SendDirectCatalogClient::new(table_location.clone(), Arc::clone(&storage));
                    let load_response =
                        direct_catalog
                            .load_table(&table_id, false)
                            .await
                            .map_err(|e| {
                                QueryError::Internal(format!(
                                    "Failed to resolve table metadata from {table_location}: {e}"
                                ))
                            })?;
                    // Cached below, once the content read there is known.
                    direct_resolved = true;
                    load_response
                };
                (load_response, storage, scope.clone())
            }
        };

        // The same resolution a query makes, through the same caches, keyed by
        // the content read at the location.
        let cache = self.fluree.r2rml_cache();
        let inline_metadata = load_response.metadata.take();
        let (metadata, metadata_key) = resolve_table_metadata(
            cache,
            storage.as_ref(),
            &load_response.metadata_location,
            known_key.as_ref(),
            inline_metadata,
            &self.catalog_disk_cache(),
            &scope,
        )
        .await?;
        if direct_resolved {
            if let Some(table_location) = &direct_location {
                cache
                    .put_direct_metadata_location(&scope, table_location, metadata_key.clone())
                    .await;
            }
        }

        // Relocated local table (copied/moved after writing): remap manifest
        // file references from the metadata's declared root to the configured
        // location. No-op for REST, S3, and locally-written tables.
        let storage = remap_local_storage(storage, &metadata, direct_location.as_deref());

        Ok((storage, metadata, metadata_key))
    }

    /// Stream a set of scan tasks as column batches, with bounded parallelism,
    /// in the tasks' (commit) order (see [`read_files_in_order`]).
    ///
    /// Only `O(iceberg_scan_concurrency)` file decodes are resident at a time, so a
    /// consumer that processes and drops each batch never holds the whole table.
    /// This is the shared core of both [`Self::read_scan_tasks`] (which collects)
    /// and [`Self::scan_for_materialize_stream`] (which does not).
    fn stream_scan_tasks(
        &self,
        storage: &Arc<IcebergStorageBackend>,
        table_uuid: Option<&str>,
        tasks: Vec<FileScanTask>,
    ) -> ColumnBatchStream {
        if tasks.is_empty() {
            return empty_batch_stream();
        }
        let footers = self.fluree.r2rml_cache().parquet_footers();
        let concurrency = iceberg_scan_concurrency(tasks.len());
        debug!(
            files = tasks.len(),
            concurrency, "streaming Parquet files (bounded parallel)"
        );
        let storage = Arc::clone(storage);
        // The footer cache keeps a file whose name is not unique only under
        // its table (`fluree_db_iceberg::TableFileKey`).
        let table_uuid: Option<Arc<str>> = table_uuid.map(Arc::from);
        read_files_in_order(
            tasks,
            EmitOrder::AsListed,
            concurrency,
            QueryCancellation::disabled(),
            move |task| {
                let storage = Arc::clone(&storage);
                let footers = Arc::clone(&footers);
                let table_uuid = table_uuid.clone();
                async move {
                    let reader = SendParquetReader::with_cache(storage.as_ref(), footers.as_ref())
                        .in_table(table_uuid.as_deref());
                    reader.read_task(&task).await.map_err(|e| {
                        QueryError::Internal(format!(
                            "Failed to read Parquet file '{}': {e}",
                            task.data_file.file_path
                        ))
                    })
                }
            },
        )
    }

    /// Read a set of scan tasks into column batches with bounded parallelism.
    ///
    /// Collects the whole scan into memory. Prefer [`Self::stream_scan_tasks`] for
    /// anything that can process incrementally — on a wide source this `Vec` is
    /// gigabytes.
    async fn read_scan_tasks(
        &self,
        storage: &Arc<IcebergStorageBackend>,
        table_uuid: Option<&str>,
        tasks: Vec<FileScanTask>,
    ) -> QueryResult<Vec<ColumnBatch>> {
        use futures::stream::TryStreamExt;
        self.stream_scan_tasks(storage, table_uuid, tasks)
            .try_collect()
            .await
    }

    /// The source table's current snapshot id (the materialization "to" point),
    /// or `None` if the table has no snapshots yet. For a Delta source, the
    /// table's latest version.
    pub async fn current_snapshot_id(
        &self,
        graph_source_id: &str,
        table_name: &str,
    ) -> QueryResult<Option<i64>> {
        #[cfg(feature = "delta")]
        if let Some(delta) = self.delta_source(graph_source_id).await? {
            return delta
                .latest_version(self.fluree, table_name)
                .await
                .map(Some);
        }
        let (_storage, metadata, _loc) = self
            .prepare_iceberg_scan(graph_source_id, table_name)
            .await?;
        Ok(metadata.current_snapshot().map(|s| s.snapshot_id))
    }

    /// The current metadata of `table_name` (a table, never an `rr:sqlQuery`
    /// alias), resolved as a scan resolves it. `/info` reads a Direct
    /// source's tables through here: it has no catalog to ask.
    pub(crate) async fn table_metadata(
        &self,
        graph_source_id: &str,
        table_name: &str,
    ) -> QueryResult<Arc<TableMetadata>> {
        Ok(self
            .load_table_context(graph_source_id, table_name)
            .await?
            .metadata)
    }

    /// The table's current snapshot id and top-level column names, both
    /// read from one session-pinned resolution.
    ///
    /// [`Self::current_snapshot_id`] resolves the table for itself
    /// through `prepare_iceberg_scan`, which is uncached, and reading
    /// the schema separately cost a second one: two catalog
    /// `loadTable`s, and two chances to observe different snapshots.
    /// This goes through `load_table_context` instead, whose pin a
    /// following `scan_table` reuses, so a caller that reports a
    /// snapshot and then scans reports the one it read.
    pub(crate) async fn pinned_snapshot_and_columns(
        &self,
        graph_source_id: &str,
        table_name: &str,
    ) -> QueryResult<(Option<i64>, Vec<String>)> {
        let metadata = self
            .load_table_context(graph_source_id, table_name)
            .await?
            .metadata;
        let schema = metadata
            .current_schema()
            .ok_or_else(|| QueryError::Internal("Table has no current schema".to_string()))?;
        let columns = schema
            .fields
            .iter()
            .filter(|f| !f.is_nested())
            .map(|f| f.name.clone())
            .collect();
        Ok((metadata.current_snapshot().map(|s| s.snapshot_id), columns))
    }

    /// The source graph source's materialization options from its persisted
    /// config (`IcebergGsConfig` or `DeltaGsConfig`).
    pub async fn materialize_options(
        &self,
        graph_source_id: &str,
    ) -> QueryResult<MaterializeOptions> {
        let record = self
            .fluree
            .nameservice()
            .lookup_graph_source(graph_source_id)
            .await
            .map_err(|e| QueryError::Nameservice(e.to_string()))?
            // A drop leaves the record as a tombstone.
            .filter(|record| !record.retracted)
            .ok_or_else(|| {
                QueryError::InvalidQuery(format!("Graph source '{graph_source_id}' not found"))
            })?;
        #[cfg(feature = "delta")]
        if record.source_type == GraphSourceType::Delta {
            let config =
                fluree_db_delta::DeltaGsConfig::from_json(&record.config).map_err(|e| {
                    QueryError::Internal(format!(
                        "Failed to parse Delta graph source config for '{graph_source_id}': {e}"
                    ))
                })?;
            return Ok(MaterializeOptions {
                delete: config.delete,
                order_by: config.order_by,
                change_feed: true,
            });
        }
        require_iceberg_backed(&record, graph_source_id)?;
        let config = IcebergGsConfig::from_json(&record.config).map_err(|e| {
            QueryError::Internal(format!(
                "Failed to parse Iceberg graph source config for '{graph_source_id}': {e}"
            ))
        })?;
        Ok(MaterializeOptions {
            delete: config.delete,
            order_by: config.order_by,
            change_feed: false,
        })
    }

    /// Scan only the data files ADDED in the snapshot window
    /// `(from_snapshot_id, to_snapshot_id]` (append-only incremental).
    ///
    /// Prefer [`Self::scan_for_materialize_stream`] with an explicit
    /// `to_snapshot_id`: it has the same explicit-window semantics but yields
    /// batches instead of collecting them, so peak memory is bounded by the
    /// scan concurrency rather than the window size. This collecting variant
    /// holds the whole window in memory (a `try_collect()` a streaming caller
    /// could have written for itself) and remains for callers that genuinely
    /// need the `Vec`.
    ///
    /// `from_snapshot_id = None` reads the full live state of `to_snapshot_id`
    /// (initial materialization). The caller must verify the window is
    /// incremental-safe (`TableMetadata::window_is_append_only`, allowing
    /// compaction) and fall back to a full scan otherwise.
    ///
    /// A snapshot id that no longer resolves in the table metadata — typically
    /// expired by the source's snapshot retention — is a typed
    /// [`QueryError::SnapshotNotFound`], never a silent fall-forward.
    pub async fn scan_table_incremental(
        &self,
        graph_source_id: &str,
        table_name: &str,
        projection: &[String],
        from_snapshot_id: Option<i64>,
        to_snapshot_id: i64,
    ) -> QueryResult<Vec<ColumnBatch>> {
        let (storage, metadata, _loc) = self
            .prepare_iceberg_scan(graph_source_id, table_name)
            .await?;

        let snapshot_err_table = if table_name.is_empty() {
            graph_source_id
        } else {
            table_name
        };
        let to_snapshot =
            metadata
                .snapshot(to_snapshot_id)
                .ok_or_else(|| QueryError::SnapshotNotFound {
                    table: snapshot_err_table.to_string(),
                    snapshot_id: to_snapshot_id,
                })?;
        // The mapping names columns as they are now: resolve them through the
        // `to` snapshot's schema under current names, so a column renamed
        // since `to` is still projected.
        let schema = metadata
            .read_schema_for_snapshot(to_snapshot)
            .ok_or_else(|| QueryError::Internal("Table has no current schema".to_string()))?;
        let projected_field_ids = projected_field_ids(&schema, projection);

        let scan_config = ScanConfig::new().with_projection(projected_field_ids);
        let planner = SendScanPlanner::new(storage.as_ref(), &metadata, scan_config);
        let plan = planner
            .plan_incremental(from_snapshot_id, to_snapshot_id)
            .await
            .map_err(|e| match e {
                // `to` was resolved above, so the only snapshot the planner can
                // fail to find is `from` (`None` never reaches this arm: the
                // planner treats it as "since genesis" without a lookup).
                fluree_db_iceberg::IcebergError::SnapshotNotFound(_) => {
                    QueryError::SnapshotNotFound {
                        table: snapshot_err_table.to_string(),
                        snapshot_id: from_snapshot_id.unwrap_or(to_snapshot_id),
                    }
                }
                e => QueryError::Internal(format!("Failed to plan incremental scan: {e}")),
            })?;

        info!(
            from_snapshot_id = ?from_snapshot_id,
            to_snapshot_id,
            files = plan.files_selected,
            estimated_rows = plan.estimated_row_count,
            "Iceberg incremental scan plan created"
        );

        self.read_scan_tasks(&storage, metadata.table_uuid.as_deref(), plan.added_tasks)
            .await
    }

    /// Read the rows to materialize for the window ending at `to_snapshot_id`
    /// (`None` = the source table's current snapshot), choosing incremental vs
    /// full automatically. The choice and its reason are [`ScanChoice`] — read
    /// that first, because "full" covers one routine case and one that should
    /// page someone.
    ///
    /// **Pinned reads.** An explicit `to_snapshot_id` pins the read: the
    /// window `(from, to]` and the projection schema both follow the pinned
    /// snapshot (its `schema-id`, so a historical read under schema evolution
    /// projects the columns its rows were written with). A pin that no longer
    /// resolves in the table metadata — typically expired by the source's
    /// snapshot retention — is a typed [`QueryError::SnapshotNotFound`],
    /// **never** a fall-forward: the from-side fall-forward below is a
    /// deliberate freshness/correctness trade a sync-to-head consumer wants,
    /// but silently moving a caller's `to` pin would change what the caller
    /// asked to read. For the same reason a pinned read is never cut by the
    /// per-pass row budget: that budget paces the tracking worker's unpinned
    /// passes, and a prefix of a pin is a state the caller did not ask for.
    ///
    /// **Delta sources.** `to` names a table version (`None` the latest). With a
    /// `from_snapshot_id`, the window is the table's change data feed after that
    /// version, flagged by [`MaterializeScan::change_feed`] and cut at a commit
    /// boundary by the row budget unless pinned. Without one, or when the feed
    /// cannot serve the window (not enabled, schema changed, log cleaned), the
    /// `to` version is read whole. `from_sequence` is an Iceberg cursor and is
    /// ignored.
    ///
    /// Returns a [`MaterializeScan`]:
    /// - `to_snapshot_id` — the resolved snapshot id of this read (the new
    ///   watermark to persist), or `None` if the table has no snapshots yet
    ///   (nothing to materialize; only possible when the caller didn't pin).
    /// - `incremental` — whether an added-files-only scan was used (vs a full
    ///   read of the live table state).
    /// - `to_sequence` — set only when an unpinned Iceberg pass was cut short.
    /// - `change_feed` / `stopped_at` — a Delta change feed window, and the
    ///   version the row budget cut it at.
    ///
    /// An incremental scan is used when `from_snapshot_id` is set **and** the
    /// window `(from, to]` is incremental-safe — only `append`/`replace`
    /// (compaction) operations, see
    /// [`TableMetadata::window_is_incremental_safe`]. Otherwise a full scan of
    /// `to` is performed: initial materialization (`from = None`), expired or
    /// branched history, or a genuine `overwrite`/`delete` in the window (which
    /// an added-files scan would miss). This keeps routine appends and periodic
    /// compaction on the cheap incremental path while staying correct across
    /// updates/deletes.
    /// Yields batches rather than collecting them, so a consumer that processes and
    /// drops each batch never holds the whole table in memory.
    ///
    /// There is deliberately **no collecting variant of this**. One existed
    /// (`scan_for_materialize`, returning `Vec<ColumnBatch>`) and it was the only
    /// caller's default, which is how the memory problem below shipped. Removing it
    /// rather than leaving it beside this makes the memory shape structural instead
    /// of advisory — collecting is still one `try_collect()` away for a caller that
    /// genuinely needs it, but it has to be asked for.
    ///
    /// **This is the memory-shape difference that matters on a full read.** A full
    /// read is not a degradation to be avoided — it is required whenever the
    /// snapshot window contains `overwrite`/`delete`, which an added-files scan
    /// cannot see (see [`ScanChoice`]). So a deployment can legitimately full-read a
    /// large table on every poll, forever. Collecting that into a `Vec` made peak
    /// memory proportional to the *table*; streaming makes it proportional to
    /// `iceberg_scan_concurrency` file decodes.
    ///
    /// Measured on a 735,446-row source polled every ~50s: collecting drove the
    /// process to 21.4 GiB of anonymous memory against a 24 GiB limit and it was
    /// OOMKilled every 4–6 minutes, which also meant the transaction never committed
    /// and the watermark never advanced — so the next poll re-read the same table.
    pub async fn scan_for_materialize_stream(
        &self,
        graph_source_id: &str,
        table_name: &str,
        projection: &[String],
        from_snapshot_id: Option<i64>,
        to_snapshot_id: Option<i64>,
        from_sequence: Option<i64>,
    ) -> QueryResult<MaterializeScan> {
        // A pinned read is never cut, on every path and for every source. `0`
        // is the disabled budget: neither Iceberg full-read cut takes a prefix
        // under it, the incremental cap is skipped for a pin outright, and a
        // Delta change feed reads its whole window.
        let pinned = to_snapshot_id.is_some();
        let budget_rows = if pinned { 0 } else { self.pass_row_budget() };

        #[cfg(feature = "delta")]
        if let Some(delta) = self.delta_source(graph_source_id).await? {
            return delta
                .materialize_scan(
                    self.fluree,
                    table_name,
                    projection,
                    from_snapshot_id,
                    to_snapshot_id,
                    budget_rows,
                )
                .await;
        }
        let (storage, metadata, _loc) = self
            .prepare_iceberg_scan(graph_source_id, table_name)
            .await?;

        let snapshot_err_table = if table_name.is_empty() {
            graph_source_id
        } else {
            table_name
        };
        let to_snapshot = match to_snapshot_id {
            // A caller's pin must resolve — typed error, never fall-forward
            // (see the doc comment).
            Some(id) => {
                Some(
                    metadata
                        .snapshot(id)
                        .ok_or_else(|| QueryError::SnapshotNotFound {
                            table: snapshot_err_table.to_string(),
                            snapshot_id: id,
                        })?,
                )
            }
            None => metadata.current_snapshot(),
        };
        let Some(head_snapshot) = to_snapshot else {
            // Table has no snapshots: nothing to materialize.
            return Ok(MaterializeScan {
                to_snapshot_id: None,
                incremental: false,
                window_age_ms: None,
                to_sequence: None,
                change_feed: false,
                stopped_at: None,
                stream: empty_batch_stream(),
            });
        };
        let head_snapshot_id = head_snapshot.snapshot_id;

        let choice = ScanChoice::decide(&metadata, from_snapshot_id, head_snapshot_id);
        let incremental = choice.is_incremental();

        // Say WHY, at a level that matches how alarming it is. The routine
        // reasons are `info`; an undeterminable window is `warn` because it is
        // operator-actionable and unbounded in cost.
        match &choice {
            ScanChoice::Incremental | ScanChoice::FullInitial => {}
            ScanChoice::FullUnsafeWindow => info!(
                graph_source_id = %graph_source_id,
                table = %table_name,
                from_snapshot_id = ?from_snapshot_id,
                to_snapshot_id = head_snapshot_id,
                "materialize: window contains overwrite/delete, full read required"
            ),
            ScanChoice::FullUndeterminable(reason) => warn!(
                graph_source_id = %graph_source_id,
                table = %table_name,
                from_snapshot_id = ?from_snapshot_id,
                to_snapshot_id = head_snapshot_id,
                reason = %reason,
                "materialize: CANNOT DETERMINE incremental safety — falling back to a FULL \
                 table read, which loads the whole table into memory. Usually means the stored \
                 watermark snapshot has been expired by the source table's snapshot retention: \
                 either retention is shorter than this job's poll interval, or the job was \
                 stopped for longer than retention."
            ),
        }

        // An UNPINNED incremental window is read in bounded steps.
        //
        // A pass only advances the watermark when its whole window commits, and a
        // window whose flakes exceed the target's novelty ceiling never can: it is
        // deferred, nothing is recorded, and the next poll re-reads a window one
        // poll wider. Left alone, that window outgrows the source's snapshot
        // retention, the watermark stops resolving, and every later poll is a full
        // read of the whole table — bounded, but a drain of the entire table to
        // recover a backlog that was a few snapshots wide. Stopping short of the
        // head keeps the watermark moving, which keeps it inside retention, which
        // is what keeps this path incremental at all.
        //
        // Only when the whole window is incremental-safe: a window with an
        // overwrite anywhere in it full-reads the head regardless, and that read
        // subsumes every prefix, so cutting first would only add passes. Capping
        // only ever moves `to` EARLIER, never later, so no snapshot is skipped —
        // the next poll resumes from the watermark this pass writes. A pinned
        // read is a point-in-time consumer's and is read exactly as asked.
        let to_snapshot = if !pinned && incremental {
            match metadata.cap_window_by_rows(from_snapshot_id, head_snapshot_id, budget_rows) {
                Ok(WindowCap::Capped(id)) => {
                    let capped = metadata.snapshot(id).ok_or_else(|| {
                        QueryError::Internal(format!(
                            "capped window end {id} is not a snapshot of the table"
                        ))
                    })?;
                    info!(
                        graph_source_id = %graph_source_id,
                        table = %table_name,
                        from_snapshot_id = ?from_snapshot_id,
                        head_snapshot_id,
                        to_snapshot_id = id,
                        budget_rows,
                        "materialize: backlog exceeds the per-pass budget; reading a prefix of \
                         it and checkpointing short of the head"
                    );
                    capped
                }
                Ok(WindowCap::Whole) => head_snapshot,
                // Neither decline is alarming on its own — the pass may still commit,
                // and if it cannot, the deferral says so loudly — but a bound that
                // quietly fails to engage is indistinguishable from one that did. Say
                // which reason it was.
                Ok(WindowCap::Unsized(id)) => {
                    info!(
                        graph_source_id = %graph_source_id,
                        table = %table_name,
                        from_snapshot_id = ?from_snapshot_id,
                        to_snapshot_id = head_snapshot_id,
                        unsized_snapshot_id = id,
                        budget_rows,
                        "materialize: incremental window could not be bounded — a snapshot \
                         carries no added-records summary, so the window cannot be sized; \
                         reading it whole"
                    );
                    head_snapshot
                }
                Ok(WindowCap::SingleCommit) => {
                    info!(
                        graph_source_id = %graph_source_id,
                        table = %table_name,
                        from_snapshot_id = ?from_snapshot_id,
                        to_snapshot_id = head_snapshot_id,
                        budget_rows,
                        "materialize: incremental window is a single commit over the per-pass \
                         budget, with no boundary short of the head; reading it whole. If it \
                         cannot commit under the novelty ceiling this repeats every poll"
                    );
                    head_snapshot
                }
                // `ScanChoice::decide` walked this exact window a moment ago and found
                // it incremental-safe, so an unwalkable window here can only mean the
                // metadata changed underneath us. Read to the head, as before.
                Err(e) => {
                    warn!(
                        graph_source_id = %graph_source_id,
                        table = %table_name,
                        from_snapshot_id = ?from_snapshot_id,
                        to_snapshot_id = head_snapshot_id,
                        error = %e,
                        "materialize: could not size the incremental window; reading it whole"
                    );
                    head_snapshot
                }
            }
        } else {
            head_snapshot
        };
        let mut to_snapshot_id = to_snapshot.snapshot_id;

        // Schema AT the `to` snapshot (falls back to current when the snapshot
        // carries no schema-id), under current column names: the mapping names
        // columns as they are now, so a column renamed since `to` (a pinned or
        // capped window) must still be projected. Identical to current for an
        // uncapped, unpinned read.
        let schema = metadata
            .read_schema_for_snapshot(to_snapshot)
            .ok_or_else(|| QueryError::Internal("Table has no current schema".to_string()))?;
        let projected_field_ids = projected_field_ids(&schema, projection);

        let scan_config = ScanConfig::new().with_projection(projected_field_ids);
        let planner = SendScanPlanner::new(storage.as_ref(), &metadata, scan_config);

        // Set only when this pass covers a PREFIX of the plan; see
        // `MaterializeScan::to_sequence` for why `Some` must SUPPRESS the snapshot
        // watermark write rather than accompany it.
        let mut to_sequence: Option<i64> = None;
        let tasks = if incremental {
            let plan = planner
                .plan_incremental(from_snapshot_id, to_snapshot_id)
                .await
                .map_err(|e| match e {
                    // Both window ends resolved before planning (`to` above,
                    // `from` inside the ScanChoice window walk), so this arm is
                    // a should-not-happen backstop — but keep it typed so a pin
                    // that expires between those checks and the manifest read
                    // still surfaces as what it is.
                    fluree_db_iceberg::IcebergError::SnapshotNotFound(_) => {
                        QueryError::SnapshotNotFound {
                            table: snapshot_err_table.to_string(),
                            snapshot_id: from_snapshot_id.unwrap_or(to_snapshot_id),
                        }
                    }
                    e => QueryError::Internal(format!("Failed to plan incremental scan: {e}")),
                })?;
            info!(
                from_snapshot_id = ?from_snapshot_id,
                to_snapshot_id,
                files = plan.files_selected,
                estimated_rows = plan.estimated_row_count,
                "materialize: incremental (added-files) scan plan"
            );
            plan.added_tasks
        } else {
            // Full read of the `to` snapshot's live state — the pinned snapshot
            // when the caller supplied one, the current snapshot otherwise
            // (`plan_scan()` is exactly `plan_scan_for_snapshot(current)`).
            let plan = planner
                .plan_scan_for_snapshot(to_snapshot)
                .await
                .map_err(|e| QueryError::Internal(format!("Failed to plan full scan: {e}")))?;
            info!(
                to_snapshot_id,
                files = plan.files_selected,
                estimated_rows = plan.estimated_row_count,
                "materialize: full scan plan"
            );

            // A full read cannot be bounded by snapshot — there is no `from` to
            // take a prefix after — so bound it by rows instead, and checkpoint
            // at the snapshot that prefix corresponds to.
            //
            // This is the path a source lands on once its watermark has expired,
            // and without a bound it is a trap: the read is the most expensive
            // one the table has, so it is the most likely to exhaust the target's
            // novelty and defer, which writes no watermark, which guarantees the
            // same read next poll. Every later poll is then the same full read,
            // forever. Bounding it means each pass finishes, writes a watermark,
            // and the one after starts incremental.
            //
            // Tasks arrive sorted by `(data_sequence_number, path)`, so a prefix
            // is a prefix in COMMIT order. The cut is then extended to the end of
            // its commit: splitting inside one would leave the target holding
            // part of a commit with no snapshot to name that state, and a
            // checkpoint that cannot be named cannot be resumed from.
            // A stored SEQUENCE cursor takes precedence, and it is the only route
            // that recovers a watermark which has fallen out of retention. The
            // snapshot-checkpoint route below has to name a RETAINED snapshot for
            // its cut; on a table whose old snapshots have been expired away —
            // which is the only reason this full read is happening — there is
            // nothing to name, so it declines and the read stays unbounded. That is
            // the livelock: an unbounded read exceeds the novelty ceiling, a window
            // over the ceiling is deferred, a deferral records no progress, and the
            // next poll performs the identical read. Forever.
            let cursor_cut = from_sequence.and_then(|cursor| {
                sequence_prefix_cut(&plan.tasks, cursor, budget_rows).map(|c| (cursor, c))
            });

            if let Some((cursor, seq_cut)) = cursor_cut {
                let keep_through = match seq_cut {
                    SeqCut::Prefix(sq) => Some(sq),
                    SeqCut::Complete => None,
                };
                let files_total = plan.files_selected;
                let kept: Vec<_> = plan
                    .tasks
                    .into_iter()
                    .filter(|t| {
                        t.data_sequence_number
                            .is_some_and(|sq| sq > cursor && keep_through.is_none_or(|k| sq <= k))
                    })
                    .collect();
                info!(
                    to_snapshot_id,
                    from_sequence = cursor,
                    to_sequence = ?keep_through,
                    files_this_pass = kept.len(),
                    files_total,
                    budget_rows,
                    complete = keep_through.is_none(),
                    "materialize: full read resumed from a sequence cursor"
                );
                // `Some` => prefix only, so the caller persists the cursor and
                // leaves the snapshot watermark alone.
                to_sequence = keep_through;
                kept
            } else {
                let cut = full_read_prefix(&plan.tasks, budget_rows);
                match cut {
                    FullReadCut::Cut(cut_seq) => {
                        // The prefix is the same either way; only how it is RECORDED
                        // differs. `Err` from the walk can only mean `to` itself failed
                        // to resolve, which the lookup above rules out — and the cursor
                        // route needs no snapshot, so it is folded into "nothing
                        // nameable" rather than aborting a read that can still make
                        // progress.
                        let checkpoint = metadata
                            .snapshot_at_or_before_sequence(to_snapshot_id, cut_seq)
                            .ok()
                            .flatten()
                            .map(|s| s.snapshot_id);
                        let files_total = plan.files_selected;
                        let kept: Vec<_> = plan
                            .tasks
                            .into_iter()
                            .filter(|t| t.data_sequence_number.is_some_and(|s| s <= cut_seq))
                            .collect();
                        match route_full_read_cut(checkpoint, to_snapshot_id) {
                            FullReadRoute::Checkpoint(checkpoint_id) => {
                                info!(
                                    to_snapshot_id,
                                    checkpoint_snapshot_id = checkpoint_id,
                                    checkpoint_sequence = cut_seq,
                                    files_this_pass = kept.len(),
                                    files_total,
                                    budget_rows,
                                    "materialize: full read bounded to a commit prefix; \
                                     the watermark will checkpoint short of the head"
                                );
                                // Reporting the checkpoint as this scan's `to` is what
                                // makes the caller's existing watermark write land there —
                                // no new vocabulary, and the crash-safety ordering
                                // (watermark after data) is unchanged.
                                to_snapshot_id = checkpoint_id;
                            }
                            // No retained snapshot names the cut. This is the FIRST pass
                            // on every table whose history has expired — the shape this
                            // bound exists for — and it used to fall through to the
                            // unbounded read. The cursor is what the next pass resumes
                            // from instead; see `route_full_read_cut`.
                            FullReadRoute::Cursor => {
                                info!(
                                    to_snapshot_id,
                                    to_sequence = cut_seq,
                                    files_this_pass = kept.len(),
                                    files_total,
                                    budget_rows,
                                    "materialize: full read bounded to a commit prefix; no \
                                     retained snapshot names it, so the pass records a \
                                     sequence cursor and the snapshot watermark stays put"
                                );
                                to_sequence = Some(cut_seq);
                            }
                        }
                        kept
                    }
                    // Not every decline is news: `PlanFits` is the healthy small read
                    // and `Disabled` is a deliberate choice. The other two mean an
                    // unbounded read, which is the shape that livelocks.
                    decline => {
                        if decline.is_alarming() {
                            warn!(
                                to_snapshot_id,
                                budget_rows,
                                estimated_rows = plan.estimated_row_count,
                                files = plan.files_selected,
                                reason = decline.reason(),
                                "materialize: full read could NOT be bounded — reading the whole \
                             table. If this window exceeds the novelty ceiling it cannot \
                             commit, and an uncommitted window writes no watermark, so this \
                             repeats on every poll"
                            );
                        }
                        plan.tasks
                    }
                }
            }
        };

        // How OLD is the window we are about to read? Measured from Iceberg's own
        // snapshot timestamps, so it survives restarts and needs no bookkeeping.
        //
        // The caller uses this to decide whether to persist a watermark when it
        // wrote NO data. Skipping that write is what stops the state ledger taking
        // ~1,200 empty commits/hour — but skipping it forever is worse than the
        // disease: the stored watermark eventually falls outside the source table's
        // snapshot retention, `snapshot_window` can no longer resolve it, and every
        // subsequent poll degrades to a FULL table read. That is exactly how one
        // source ended up full-reading 739k rows on every poll.
        let window_age_ms = from_snapshot_id
            .and_then(|from| metadata.snapshot(from).map(|s| s.timestamp_ms))
            .map(|from_ms| head_snapshot.timestamp_ms.saturating_sub(from_ms));

        let stream = self.stream_scan_tasks(&storage, metadata.table_uuid.as_deref(), tasks);
        Ok(MaterializeScan {
            to_snapshot_id: Some(to_snapshot_id),
            incremental,
            window_age_ms,
            to_sequence,
            change_feed: false,
            stopped_at: None,
            stream,
        })
    }

    /// The rows a change feed source's table holds at `version`, narrowed by
    /// `filters` where the reader can state them exactly; the caller still
    /// tests every row. Latest-by-key materialization reads a key back this
    /// way when a change feed retraction leaves its fate to the table. Only a
    /// Delta source has a change feed.
    pub async fn rows_at_version(
        &self,
        graph_source_id: &str,
        table_name: &str,
        version: i64,
        filters: &[ScanFilter],
    ) -> QueryResult<ColumnBatchStream> {
        #[cfg(feature = "delta")]
        if let Some(delta) = self.delta_source(graph_source_id).await? {
            return delta
                .rows_at(self.fluree, table_name, version, filters)
                .await;
        }
        let _ = (table_name, version, filters);
        Err(QueryError::Internal(format!(
            "graph source '{graph_source_id}' has no change data feed"
        )))
    }
}

impl std::fmt::Debug for FlureeR2rmlProvider<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FlureeR2rmlProvider")
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl R2rmlProvider for FlureeR2rmlProvider<'_> {
    /// Check if a graph source has an R2RML mapping.
    ///
    /// The probe receives GRAPH IRIs as a query wrote them. One that does not
    /// parse as a graph-source id names no source, so it is `false` without a
    /// lookup. A failed lookup of a well-formed id fails the query: reading it
    /// as "no mapping" would query an R2RML / Iceberg / SQL source as an empty
    /// native graph whenever the nameservice is unavailable. A source no query
    /// can read as a graph (a mapped one with no mapping, an index) fails it
    /// for the same reason ([`served_mapping_of`]).
    async fn has_r2rml_mapping(&self, graph_source_id: &str) -> QueryResult<bool> {
        if let Some(known) = recall(&self.state().mapped, graph_source_id) {
            return Ok(known);
        }
        let mapped = match self.dispatch_record(graph_source_id).await? {
            Some(record) => served_mapping_of(&record)?.is_some(),
            None => false,
        };
        remember(&self.state().mapped, graph_source_id, &mapped);
        Ok(mapped)
    }

    /// Get the compiled R2RML mapping for a graph source.
    ///
    /// This method uses the R2RML cache to avoid repeated parsing and
    /// compilation, and resolves each source once per query session: every
    /// schema probe and key lookup would otherwise repeat the nameservice
    /// lookup.
    async fn compiled_mapping(
        &self,
        graph_source_id: &str,
        _as_of_t: Option<i64>,
    ) -> QueryResult<Arc<CompiledR2rmlMapping>> {
        if let Some(mapping) = self.state().session.mapping(graph_source_id) {
            return Ok(mapping);
        }
        // Look up the graph source record
        let record = self
            .fluree
            .nameservice()
            .lookup_graph_source(graph_source_id)
            .await
            .map_err(|e| QueryError::Nameservice(e.to_string()))?
            // A drop leaves the record as a tombstone.
            .filter(|record| !record.retracted)
            .ok_or_else(|| {
                QueryError::InvalidQuery(format!("Graph source '{graph_source_id}' not found"))
            })?;

        if !record
            .source_type
            .kind()
            .eq(&fluree_db_nameservice::GraphSourceKind::Mapped)
        {
            return Err(QueryError::InvalidQuery(format!(
                "Graph source '{}' is not an R2RML graph source (type: {:?})",
                graph_source_id, record.source_type
            )));
        }

        #[cfg(feature = "http")]
        if record.source_type == GraphSourceType::Api {
            let source = self.api_source(graph_source_id).await?;
            let source = source.ok_or_else(|| {
                QueryError::InvalidQuery(format!("Graph source '{graph_source_id}' not found"))
            })?;
            return Ok(Arc::clone(&source.mappings.compiled));
        }

        let mapping_config = served_mapping_of(&record)?.ok_or_else(|| {
            QueryError::InvalidQuery(format!(
                "Graph source '{}' is not an R2RML graph source (type: {:?})",
                graph_source_id, record.source_type
            ))
        })?;
        let mapping_config = &mapping_config;

        let mapping_source = &mapping_config.source;
        let media_type = mapping_config.media_type.as_deref();

        // A CID names its content, so it keys the compiled mapping alone. An
        // address (a legacy address-based mapping) names a place whose content
        // can be replaced, so its bytes are read on every resolution and the
        // compiled mapping is keyed by them too: a mapping rewritten at its
        // address is compiled again, never served from the old one.
        enum Mapping {
            Stored(fluree_db_core::ContentId),
            Read(Vec<u8>),
        }
        let mapping = match mapping_source.parse::<fluree_db_core::ContentId>() {
            Ok(cid) => Mapping::Stored(cid),
            Err(_) => {
                let storage = self.fluree.admin_storage().ok_or_else(|| {
                    QueryError::InvalidQuery(format!(
                        "Cannot load R2RML mapping from address '{mapping_source}': address-based reads are not supported on this backend",
                    ))
                })?;
                Mapping::Read(storage.read_bytes(mapping_source).await.map_err(|e| {
                    QueryError::InvalidQuery(format!(
                        "Failed to load R2RML mapping from '{mapping_source}': {e}"
                    ))
                })?)
            }
        };
        let identity = match &mapping {
            Mapping::Stored(_) => std::borrow::Cow::Borrowed(mapping_source.as_str()),
            Mapping::Read(bytes) => std::borrow::Cow::Owned(format!(
                "{mapping_source}#xxh64={:016x}",
                xxhash_rust::xxh64::xxh64(bytes, 0)
            )),
        };

        // Check cache first
        let cache = self.fluree.r2rml_cache();
        let cache_key = R2rmlCache::mapping_cache_key(graph_source_id, &identity, media_type);

        if let Some(cached) = cache.get_mapping(&cache_key).await {
            debug!(
                graph_source_id = %graph_source_id,
                cache_key = %cache_key,
                "R2RML mapping cache hit"
            );
            self.state()
                .session
                .memo_mapping(graph_source_id, Arc::clone(&cached));
            return Ok(cached);
        }

        debug!(
            graph_source_id = %graph_source_id,
            cache_key = %cache_key,
            "R2RML mapping cache miss - loading from storage"
        );

        // Cache miss - load the mapping content: from the source's content
        // store for a CAS-stored mapping, else the address's bytes read above.
        let mapping_bytes = match mapping {
            Mapping::Stored(cid) => {
                let cs = self
                    .fluree
                    .graph_source_store(graph_source_id)
                    .map_err(|e| QueryError::Internal(e.to_string()))?;
                cs.get(&cid)
                    .await
                    .map_err(|e| {
                        QueryError::InvalidQuery(format!(
                            "Failed to load R2RML mapping (CID {mapping_source}): {e}"
                        ))
                    })?
                    .into_vec()
            }
            Mapping::Read(bytes) => bytes,
        };

        let mapping_content = String::from_utf8(mapping_bytes).map_err(|e| {
            QueryError::InvalidQuery(format!(
                "R2RML mapping at '{mapping_source}' is not valid UTF-8: {e}"
            ))
        })?;

        // Parse and compile the mapping. Format selection goes through the same
        // shared resolver the registration path uses, so a mapping stored
        // without an explicit media type (e.g. a CAS CID) defaults to Turtle
        // here too instead of erroring as JSON-LD (issue #1397).
        use fluree_db_r2rml::loader::MappingFormat;
        let compiled = match MappingFormat::resolve(media_type, mapping_source) {
            MappingFormat::Turtle => {
                fluree_db_r2rml::loader::R2rmlLoader::from_turtle(&mapping_content)
                    .map_err(|e| {
                        QueryError::InvalidQuery(format!(
                            "Failed to parse R2RML Turtle from '{mapping_source}': {e}"
                        ))
                    })?
                    .compile()
                    .map_err(|e| {
                        QueryError::InvalidQuery(format!(
                            "Failed to compile R2RML mapping from '{mapping_source}': {e}"
                        ))
                    })?
            }
            MappingFormat::JsonLd => {
                return Err(QueryError::InvalidQuery(format!(
                    "R2RML mapping for '{graph_source_id}' uses JSON-LD format, which is not yet supported. \
                     Please use Turtle format (.ttl)."
                )));
            }
        };

        // A mapping that defines nothing has nothing to answer from; a source
        // registered before registration refused one keeps it.
        if compiled.is_empty() {
            return Err(QueryError::GraphSourceUnmapped {
                graph_source_id: graph_source_id.to_string(),
                empty_mapping: true,
            });
        }
        let compiled = Arc::new(compiled);

        // Cache the compiled mapping
        cache
            .put_mapping(cache_key.clone(), Arc::clone(&compiled))
            .await;

        info!(
            graph_source_id = %graph_source_id,
            cache_key = %cache_key,
            triples_maps = compiled.triples_maps.len(),
            "Loaded, compiled, and cached R2RML mapping"
        );

        self.state()
            .session
            .memo_mapping(graph_source_id, Arc::clone(&compiled));
        Ok(compiled)
    }

    #[cfg(feature = "http")]
    async fn lookup_source(
        &self,
        graph_source_id: &str,
    ) -> QueryResult<Option<Arc<fluree_db_query::lookup::LookupDescription>>> {
        let source = self.api_source(graph_source_id).await?;
        Ok(source.map(|source| Arc::new(source.describe())))
    }

    /// Report the per-table build watermark from this provider's catalog session
    /// (DEC-003). Every scan of a table this build touches records its pinned
    /// snapshot into `self.state().session` (see `scan_table_inner`); this surfaces those
    /// captures as `{table → snapshot}` for `graph_source_id`. The bulk builder
    /// fails loud if this is empty for a non-empty table set, so a provider that
    /// never scanned (or a session that lost its pins) cannot publish an unstamped
    /// twin.
    fn build_watermark(
        &self,
        graph_source_id: &str,
    ) -> std::collections::HashMap<String, fluree_db_query::r2rml::TableWatermark> {
        self.state().session.pinned_tables(graph_source_id)
    }

    /// MAJOR-2 (#1529 review): refuse a materialize build whose stamped watermark
    /// could not be trusted. (1) With the loadTable metadata cache disabled the pin
    /// machinery is a documented no-op, so no snapshot is actually held for the
    /// build. (2) If any table yielded a second distinct `metadata_location` during
    /// the build, the source committed mid-build and the twin would be stamped with a
    /// snapshot it does not contain. Checked at the build's start (cache) and again
    /// before the completion stamp (conflicts).
    fn verify_build_snapshot_integrity(
        &self,
        graph_source_id: &str,
    ) -> std::result::Result<(), fluree_db_r2rml::R2rmlError> {
        use fluree_db_r2rml::R2rmlError;
        // A SQL source pins nothing (its watermark is endpoint+table+time), so
        // the loadTable-cache precondition is meaningless for it. Known only
        // once a scan has run, which is fine: the up-front check at build start
        // still applies to a mixed session's Iceberg sources.
        if !super::catalog_session::cache_enabled()
            && !self.state().session.is_sql_source(graph_source_id)
        {
            return Err(R2rmlError::BuildSnapshotIntegrity(
                "the loadTable metadata cache is disabled (FLUREE_ICEBERG_LOADTABLE_CACHE=0), so \
                 Iceberg snapshot pinning is a no-op and the twin's stamped watermark cannot be \
                 guaranteed to describe its contents; re-enable the cache to materialize"
                    .to_string(),
            ));
        }
        let conflicts = self
            .state()
            .session
            .observed_snapshot_conflicts(graph_source_id);
        if let Some((table, first, second)) = conflicts.first() {
            return Err(R2rmlError::BuildSnapshotIntegrity(format!(
                "table '{table}' moved snapshots during the build (read metadata_location \
                 '{first}' then '{second}'): the source committed mid-build, so the twin's stamped \
                 watermark would not describe its contents. Re-run against a quiesced source.{}",
                if conflicts.len() > 1 {
                    format!(" ({} tables affected)", conflicts.len())
                } else {
                    String::new()
                }
            )));
        }
        Ok(())
    }
}

/// Bounded concurrency for warming per-table catalog contexts in
/// [`FlureeR2rmlProvider::prefetch_tables`] (PR-8 slice 1). Matches the
/// generate-path preview fan-out (`0ade90c59`); the catalog-request semaphore
/// (PR-8 slice 3) is the global Horizon-QPS bound, this is the per-query width.
const CATALOG_PREFETCH_CONCURRENCY: usize = 8;

#[async_trait]
impl R2rmlTableProvider for FlureeR2rmlProvider<'_> {
    /// Scan an Iceberg table, streaming column batches as data files are read.
    ///
    /// This method connects to the Iceberg catalog, plans the scan with the
    /// specified projection/filters, and returns a [`ColumnBatchStream`] that
    /// yields one file's batches at a time (bounded-parallel reads) so a
    /// streaming consumer never holds the whole table in memory.
    async fn scan_table(
        &self,
        graph_source_id: &str,
        table_name: &str,
        projection: &[String],
        filters: &[ScanFilter],
        topk: Option<&ScanTopK>,
        as_of_t: Option<i64>,
    ) -> QueryResult<ColumnBatchStream> {
        self.scan_table_ordered(
            graph_source_id,
            table_name,
            projection,
            filters,
            topk,
            as_of_t,
            ScanOrder::Deterministic,
            &QueryCancellation::disabled(),
        )
        .await
    }

    /// [`Self::scan_table`] under `order`: a deterministic scan emits its files
    /// smallest first; an [`ScanOrder::Any`] scan emits them as their reads
    /// finish. The files decoded ahead of the consumer are charged to
    /// `memory` until the stream hands their batches on.
    async fn scan_table_ordered(
        &self,
        graph_source_id: &str,
        table_name: &str,
        projection: &[String],
        filters: &[ScanFilter],
        topk: Option<&ScanTopK>,
        _as_of_t: Option<i64>,
        order: ScanOrder,
        memory: &QueryCancellation,
    ) -> QueryResult<ColumnBatchStream> {
        // Time the whole scan SETUP (loadTable + planning) as one span; it closes
        // when the stream is constructed. Per-file Parquet decode happens later,
        // while the returned stream is consumed, and is timed separately by the
        // `iceberg.parquet_read` spans, so a bare wrapper here would not (and must
        // not) cover decode.
        let span = tracing::debug_span!(
            "r2rml.scan_table",
            graph_source_id,
            table_name,
            projection_len = projection.len()
        );
        self.scan_table_inner(
            graph_source_id,
            table_name,
            projection,
            filters,
            topk,
            _as_of_t,
            order,
            memory,
        )
        .instrument(span)
        .await
    }

    #[cfg(feature = "http")]
    async fn lookup(
        &self,
        graph_source_id: &str,
        reads: Vec<fluree_db_query::r2rml::LookupRead>,
        memory: &QueryCancellation,
    ) -> QueryResult<std::collections::HashMap<String, Vec<fluree_db_tabular::ColumnBatch>>> {
        let source = self.api_source(graph_source_id).await?.ok_or_else(|| {
            QueryError::Internal(format!("graph source '{graph_source_id}' is not an API"))
        })?;
        source
            .lookup(self.fluree, &self.state().api_session, reads, memory)
            .await
    }

    #[cfg(feature = "http")]
    fn set_caller(&self, graph_source_id: &str, caller: Arc<dyn std::any::Any + Send + Sync>) {
        self.state()
            .api_session
            .set_caller(graph_source_id.to_string(), caller);
    }

    fn limit_sources(&self, readable: Arc<std::collections::HashSet<fluree_db_core::LedgerId>>) {
        // One provider serves one query, whose limit does not change.
        let _ = self.readable.set(readable);
    }

    async fn pushdown_capabilities(
        &self,
        graph_source_id: &str,
    ) -> QueryResult<Option<fluree_db_query::r2rml::PushdownCapabilities>> {
        #[cfg(feature = "sql")]
        if let Some(sql) = self.sql_source(graph_source_id).await? {
            return Ok(Some(sql.pushdown_capabilities()));
        }
        let _ = graph_source_id;
        Ok(None)
    }

    async fn source_schema(
        &self,
        graph_source_id: &str,
        source: &fluree_db_query::r2rml::RelSource,
    ) -> QueryResult<Option<Arc<fluree_db_query::r2rml::BatchSchema>>> {
        #[cfg(feature = "sql")]
        if let Some(sql) = self.sql_source(graph_source_id).await? {
            let mapping = self.compiled_mapping(graph_source_id, None).await?;
            return sql
                .source_schema(&self.state().session, &mapping, source)
                .await
                .map(Some);
        }
        let _ = (graph_source_id, source);
        Ok(None)
    }

    async fn execute_plan(
        &self,
        graph_source_id: &str,
        plan: &fluree_db_query::r2rml::RelPlan,
    ) -> QueryResult<(String, ColumnBatchStream)> {
        #[cfg(feature = "sql")]
        if let Some(sql) = self.sql_source(graph_source_id).await? {
            let mapping = self.compiled_mapping(graph_source_id, None).await?;
            return sql
                .execute_plan(&self.state().session, &mapping, plan)
                .await;
        }
        let _ = plan;
        Err(QueryError::Internal(format!(
            "graph source '{graph_source_id}' cannot execute a pushed-down plan"
        )))
    }

    /// The table's exact live row count from the pinned Iceberg manifest — **only
    /// when it provably equals a full-scan `COUNT(*)`** (see the trait contract).
    ///
    /// Resolves the SAME per-query pinned table context the scan uses (via
    /// [`Self::load_table_context`], sharing `self.state().session`), so a `COUNT` and a
    /// scan in one query read one Iceberg snapshot. It then reads that snapshot's
    /// manifest-list + manifest Avro (never a Parquet/data file), and returns the
    /// `record_count` sum only if [`sound_manifest_row_count`] proves it equals a
    /// full scan: no delete manifests, and every `non_null_col` provably zero-null.
    /// Otherwise `Ok(None)` and the caller falls back to the scan.
    async fn table_row_count(
        &self,
        graph_source_id: &str,
        table_name: &str,
        non_null_cols: &[String],
        equal: &[ScanFilter],
        _as_of_t: Option<i64>,
    ) -> QueryResult<Option<u64>> {
        // Time the manifest-only read as one span (the same `.instrument` split as
        // `scan_table` / `scan_table_inner`). `fired` records answered (true) vs
        // declined-to-scan (false). The name is allowlisted in
        // `fluree-bench-virtual::spans`, so the vbench pathway counters show the
        // shortcut directly instead of inferring it from `files_selected=0` plus
        // scan-span absence.
        let span = tracing::debug_span!(
            "r2rml.count_manifest",
            graph_source_id,
            table_name,
            fired = tracing::field::Empty
        );
        self.table_row_count_inner(graph_source_id, table_name, non_null_cols, equal, _as_of_t)
            .instrument(span)
            .await
    }

    /// The keys the pinned snapshot's schema states: its identifier fields,
    /// under the names a mapping reads them by, when the table's format still
    /// has readers honor them (version 3 or older) and every one is a flat
    /// column that can identify a row. Refuses the query when a key the
    /// mapping declares on the table (`f:key`) names a column the snapshot
    /// lacks or one whose values cannot identify a row, so no lane trusts a
    /// key the table cannot hold. A SQL source reports the key its
    /// duplicate-subject probe verified; a Delta source reports none.
    async fn table_keys(
        &self,
        graph_source_id: &str,
        table_name: &str,
        as_of_t: Option<i64>,
    ) -> QueryResult<Option<Vec<Vec<String>>>> {
        #[cfg(feature = "sql")]
        if let Some(sql) = self.sql_source(graph_source_id).await? {
            let mapping = self.compiled_mapping(graph_source_id, as_of_t).await?;
            return sql
                .table_keys(&self.state().session, &mapping, table_name)
                .await;
        }
        #[cfg(feature = "delta")]
        if self.delta_source(graph_source_id).await?.is_some() {
            return Ok(None);
        }
        // An `rr:sqlQuery` alias names the query's rows: its keys are the ones
        // declared on it, checked against the table it reads and its select
        // list.
        let logical = self.logical_scan(graph_source_id, table_name).await?;
        let table = logical.table.as_str();
        let TableContext { metadata, .. } = self.load_table_context(graph_source_id, table).await?;
        let schema = match self.select_snapshot(graph_source_id, table, &metadata)? {
            Some(selected) => metadata.read_schema_for_snapshot(selected.snapshot),
            // No snapshot holds no row; the declared keys are still checked.
            None => metadata.current_schema().map(std::borrow::Cow::Borrowed),
        };
        let Some(schema) = schema else {
            return Ok(None);
        };
        let mapping = self.compiled_mapping(graph_source_id, as_of_t).await?;
        let declared = mapping.declared_keys(table_name);
        let described = mapping
            .sql_query_for_table(table_name)
            .map_or(table_name, str::trim);
        iceberg_table_keys(
            metadata.format_version,
            &schema,
            described,
            &declared,
            |column| logical.selects(column),
        )
        .map_err(|e| QueryError::InvalidQuery(format!("Graph source '{graph_source_id}': {e}")))
    }

    /// The schema of the snapshot a scan of the table reads, resolved as the
    /// scan resolves it (the table's pin, else its current snapshot): its
    /// metadata only.
    async fn read_columns(
        &self,
        graph_source_id: &str,
        table_name: &str,
    ) -> QueryResult<Option<Vec<String>>> {
        #[cfg(feature = "sql")]
        if self.sql_source(graph_source_id).await?.is_some() {
            return Ok(None);
        }
        #[cfg(feature = "delta")]
        if self.delta_source(graph_source_id).await?.is_some() {
            return Ok(None);
        }
        let logical = self.logical_scan(graph_source_id, table_name).await?;
        let table_name = logical.table.as_str();
        let TableContext { metadata, .. } =
            self.load_table_context(graph_source_id, table_name).await?;
        // The schema of the snapshot a scan reads, as a scan resolves it.
        let schema = match self.select_snapshot(graph_source_id, table_name, &metadata)? {
            Some(selected) => metadata.read_schema_for_snapshot(selected.snapshot),
            None => metadata.current_schema().map(std::borrow::Cow::Borrowed),
        };
        Ok(schema.map(|schema| table_columns(&metadata, &schema)))
    }

    /// The pinned snapshot's row count from what is already at hand, never
    /// reading manifests to find out: the snapshot's kept file list (in
    /// memory, from a scan of the table earlier in this process, then on
    /// disk), else the snapshot summary's `total-records` (most writers record
    /// it).
    async fn known_row_count(
        &self,
        graph_source_id: &str,
        table_name: &str,
        _as_of_t: Option<i64>,
    ) -> QueryResult<Option<u64>> {
        #[cfg(feature = "sql")]
        if self.sql_source(graph_source_id).await?.is_some() {
            return Ok(None);
        }
        #[cfg(feature = "delta")]
        if self.delta_source(graph_source_id).await?.is_some() {
            return Ok(None);
        }
        // A filtered logical table keeps at most its table's rows: the table's
        // count bounds it, which is all a caller sizing a cache needs.
        let logical = self.logical_scan(graph_source_id, table_name).await?;
        let table_name = logical.table.as_str();
        let TableContext {
            metadata,
            metadata_key,
            scope,
            ..
        } = self.load_table_context(graph_source_id, table_name).await?;
        let Some(selected) = self.select_snapshot(graph_source_id, table_name, &metadata)? else {
            return Ok(Some(0));
        };
        let cache_key = snapshot_cache_key(&metadata_key, selected);
        if let Some(files) = self
            .fluree
            .r2rml_cache()
            .get_scan_files(&scope, &cache_key)
            .await
        {
            return Ok(u64::try_from(files.record_count()).ok());
        }
        if let Some(files) = self.catalog_disk_cache().get_scan_files(&scope, &cache_key) {
            return Ok(u64::try_from(files.record_count()).ok());
        }
        Ok(selected
            .snapshot
            .total_records()
            .and_then(|total| u64::try_from(total).ok()))
    }

    /// Plan the filtered scan against the same pinned snapshot the scan reads,
    /// from the snapshot's kept file list as a scan would
    /// (`plan_from_kept_files`): a warm snapshot reads nothing, and a cold one
    /// reads its manifests once and keeps the list for the scan that follows.
    /// Filters with nothing the planner can prune on report no file skipped;
    /// SQL and Delta sources cannot tell.
    async fn scan_file_counts(
        &self,
        graph_source_id: &str,
        table_name: &str,
        filters: &[ScanFilter],
        _as_of_t: Option<i64>,
    ) -> QueryResult<Option<ScanFileCounts>> {
        #[cfg(feature = "sql")]
        if self.sql_source(graph_source_id).await?.is_some() {
            return Ok(None);
        }
        #[cfg(feature = "delta")]
        if self.delta_source(graph_source_id).await?.is_some() {
            return Ok(None);
        }
        // A filtered logical table plans `filters` against the table it reads.
        // Its row filter may prune more files than these counts show; they
        // only decide whether a keyed read is worth making.
        let logical = self.logical_scan(graph_source_id, table_name).await?;
        let table_name = logical.table.as_str();
        let TableContext {
            storage,
            metadata,
            metadata_key,
            scope,
        } = self.load_table_context(graph_source_id, table_name).await?;
        let Some(selected) = self.select_snapshot(graph_source_id, table_name, &metadata)? else {
            return Ok(Some(ScanFileCounts {
                selected: 0,
                pruned: 0,
            }));
        };
        let snapshot = selected.snapshot;
        let Some(schema) = metadata.read_schema_for_snapshot(snapshot) else {
            return Ok(None);
        };
        let Some(filter) = build_iceberg_filter(filters, schema.as_ref()) else {
            return Ok(Some(ScanFileCounts {
                selected: 0,
                pruned: 0,
            }));
        };
        let cache_key = snapshot_cache_key(&metadata_key, selected);
        let planner = SendScanPlanner::new(
            storage.as_ref(),
            &metadata,
            ScanConfig::new().with_filter(filter),
        );
        let plan = self
            .plan_from_kept_files(
                &planner,
                snapshot,
                &scope,
                &cache_key,
                metadata_key.location(),
            )
            .await?;
        Ok(Some(ScanFileCounts {
            selected: plan.files_selected as u64,
            pruned: plan.files_pruned as u64,
        }))
    }

    fn pin_source_time(&self, graph_source_id: &str, time: SourceTime) -> QueryResult<()> {
        let mut pins = self
            .state()
            .source_times
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match pins.insert(Self::pin_key(graph_source_id), time) {
            // One source, one state per query: `from` and `fromNamed` naming the
            // same source at different times would otherwise race for the pin.
            Some(prior) if prior != time => Err(QueryError::InvalidQuery(format!(
                "graph source '{graph_source_id}' is pinned to two different states in one \
                 query ({prior:?} and {time:?})"
            ))),
            _ => Ok(()),
        }
    }

    /// Warm the per-query catalog session pin + cross-query caches for a set of
    /// tables concurrently (PR-8 slice 1). Best-effort and side-effect-only: each
    /// `load_table_context` populates `self.state().session` + the moka caches, so the
    /// query's following *serial* scans resolve from the pin and skip the
    /// `loadTable` GET. Resolution errors are intentionally swallowed — the real
    /// scan re-resolves and surfaces them — so a warm failure degrades to today's
    /// serial GET, never a changed result.
    async fn prefetch_tables(&self, graph_source_id: &str, table_names: &[String]) {
        #[cfg(feature = "delta")]
        if let Ok(Some(delta)) = self.delta_source(graph_source_id).await {
            delta
                .prefetch(
                    self.fluree,
                    &self.state().session,
                    table_names,
                    self.source_time(graph_source_id),
                )
                .await;
            return;
        }
        // Dedup, preserving first-seen order, AND skip tables already resolved
        // (with unexpired creds) in this query's session pin — re-warming a
        // pinned table would issue a wasted `loadTable` GET. Collect OWNED names:
        // a `Vec<&str>` here makes the `buffered` fan-out closure take a borrowed
        // argument, which trips rustc's "FnOnce is not general enough" HRTB check.
        // An `rr:sqlQuery` alias warms the table it scans; one that does not
        // resolve is skipped (the scan reports why).
        let mut seen = std::collections::HashSet::new();
        let mut to_warm: Vec<String> = Vec::new();
        for t in table_names {
            let Ok(scan) = self.logical_scan(graph_source_id, t).await else {
                continue;
            };
            let t = scan.table;
            if !seen.contains(&t) && !self.is_table_pinned(graph_source_id, &t) {
                seen.insert(t.clone());
                to_warm.push(t);
            }
        }

        // Engagement + measurement span (allowlisted as `r2rml.prefetch`): its
        // presence proves the prefetch path ran, and `warmed`/`requested` show the
        // fan-out width vs how many were skipped as already-pinned. Emitted even
        // for a no-op fan-out so "ran but skipped" is distinguishable from
        // "never ran".
        let span = tracing::debug_span!(
            "r2rml.prefetch",
            requested = table_names.len(),
            warmed = to_warm.len(),
        );
        if to_warm.len() < 2 {
            // Nothing to overlap. Enter/drop the span (no `.await` under it) so a
            // no-op prefetch is still visible in the counters.
            let _entered = span.entered();
            return;
        }
        // `buffered` polls these futures COOPERATIVELY on one task (no spawn), and
        // the REST-client build inside `load_table_context` is synchronous, so the
        // first future polled builds + caches the process-wide client before any
        // other future resumes past its (async) nameservice lookup — every later
        // table then reuses that one client and its cached OAuth token. Verified
        // live: a cold 3-table fan-out does exactly ONE `iceberg.oauth_token`
        // exchange, not one per table. (If the client build ever becomes async,
        // this dedup breaks and a serial first-table warm would be needed.)
        //
        // The `buffered` width here is the per-query fan-out ceiling; the true
        // bound on concurrent catalog QPS is the process-wide catalog-request
        // semaphore (PR-8 slice 3, `rest.rs`), which every `loadTable` GET this
        // fan-out issues must acquire — so the prefetch cannot defeat the 429
        // protection it runs ahead of, and a lower `FLUREE_ICEBERG_CATALOG_CONCURRENCY`
        // transparently throttles it.
        futures::stream::iter(to_warm)
            .map(|table| async move {
                let _ = self.load_table_context(graph_source_id, &table).await;
            })
            .buffered(CATALOG_PREFETCH_CONCURRENCY)
            .for_each(|()| async {})
            .instrument(span)
            .await;
    }
}

/// Build the catalog auth provider for a REST client, hydrating any
/// `ConfigValue::SecretRef` first (§3 of fluree/db#1500).
///
/// **Every query-path provider build goes through this**, never through a bare
/// `create_provider_arc`: that resolves `ConfigValue`s SYNCHRONOUSLY, so a `SecretRef`
/// reaching it un-hydrated hard-errors via `resolve()`'s fail-closed arm. Pairing the
/// two here means a NEW client-construction site cannot silently ship without
/// hydration — which is exactly how the pointer rung's copy arrived.
///
/// ⚠️ ORDERING: the caller MUST already have computed its `catalog_client_cache_key`
/// fingerprint over the RAW, reference-bearing config BEFORE calling this. Hydrating
/// before the fingerprint re-keys the client cache on every secret rotation, turning
/// one resolver call + OAuth exchange per client lifetime into one PER QUERY. Pinned
/// by `secret_ref_fingerprint_is_rotation_stable`.
async fn hydrated_auth_provider(
    auth: &fluree_db_iceberg::auth::AuthConfig,
    identity: &fluree_db_iceberg::IdentityContext,
) -> QueryResult<Arc<dyn fluree_db_iceberg::auth::SendCatalogAuth>> {
    let hydrated = auth
        .hydrate(identity.secret_resolver.as_ref())
        .await
        .map_err(|e| QueryError::Internal(format!("Failed to resolve catalog auth secret: {e}")))?;
    hydrated.create_provider_arc(identity).map_err(|e| {
        super::iceberg_catalog::identity_query_error(e).unwrap_or_else(|e| {
            QueryError::Internal(format!("Failed to create auth provider: {e}"))
        })
    })
}

/// The store a table is read with: the query session's, when this table was
/// already resolved this query, else one built from `plan` (the source's
/// storage decision, see [`super::storage`]) and the catalog's `grant`.
///
/// **Both** the eager `load_table_context` arm and the deferred [`LazyS3Storage`]
/// builder (via [`resolve_catalog_load_and_storage`]) construct storage for the same
/// table under the same config, so they MUST make the same credential decision.
/// They do, because both build from the one plan the source's configuration
/// decided, and §2 is part of it: a source that reads with vended credentials,
/// granted none, is refused — checked BEFORE the session reuse, so a cached
/// store can never stand in for a refusal. The loadTable caches preserve
/// `credentials` verbatim and only ever MISS-and-reload on expiry, so a resolved
/// `credentials == None` always means the catalog genuinely vended nothing.
///
/// Reusing the session's store matters: building one (`aws_config` load + S3
/// client + HTTP client) is not free, and a correlated join — or the slice-1
/// prefetch→scan — resolves the same table repeatedly. Any fresh loadTable
/// dropped the entry via `store_load_table`, so a hit here always corresponds to
/// the current pinned credentials.
async fn session_storage(
    session: &super::catalog_session::IcebergCatalogSession,
    lt_key: &str,
    plan: &StoragePlan,
    grant: &CatalogGrant,
) -> QueryResult<Arc<IcebergStorageBackend>> {
    session_storage_inner(session, lt_key, plan, grant)
        .await
        .map_err(step_query_error)
}

/// [`session_storage`], failing with the store's own error.
async fn session_storage_inner(
    session: &super::catalog_session::IcebergCatalogSession,
    lt_key: &str,
    plan: &StoragePlan,
    grant: &CatalogGrant,
) -> StepResult<Arc<IcebergStorageBackend>> {
    plan.check_grant(grant)
        .map_err(|e| ("Failed to create storage", e))?;
    if let Some(cached) = session.cached_storage(lt_key) {
        debug!("storage client reused (query-scoped)");
        return Ok(cached);
    }
    let built = fresh_storage_inner(plan, grant).await?;
    session.store_storage(lt_key.to_string(), Arc::clone(&built));
    Ok(built)
}

/// [`session_storage`] without the query session: a store built from `plan`
/// and `grant`, for the incremental / materialize scans
/// ([`FlureeR2rmlProvider::prepare_iceberg_scan`]) and the `/info` row counts,
/// which load the catalog's current pointer each time and so reuse no
/// per-query client.
async fn fresh_storage(
    plan: &StoragePlan,
    grant: &CatalogGrant,
) -> QueryResult<Arc<IcebergStorageBackend>> {
    fresh_storage_inner(plan, grant)
        .await
        .map_err(step_query_error)
}

/// [`fresh_storage`], failing with the store's own error.
async fn fresh_storage_inner(
    plan: &StoragePlan,
    grant: &CatalogGrant,
) -> StepResult<Arc<IcebergStorageBackend>> {
    let resolved = plan
        .build(grant)
        .await
        .map_err(|e| ("Failed to create storage", e))?;
    Ok(Arc::new(resolved.backend))
}

/// A storage step's failure before it is a query's: the step, as the eager
/// arm names it, and the store's own error. The eager arm converts it once,
/// at its edge ([`step_query_error`]). The deferred [`LazyS3Storage`] builder
/// hands the error itself to the read that forced it, which converts it as it
/// converts any store error: there is no conversion back from a
/// [`QueryError`] to flatten a typed refusal on the way.
type StepError = (&'static str, IcebergError);
type StepResult<T> = std::result::Result<T, StepError>;

/// The query error a failed storage step reports on the eager arm.
fn step_query_error((context, error): StepError) -> QueryError {
    storage_query_error(context, error)
}

/// The storage plan for a read of `location` by the source `config`, under
/// the instance's identity context; see [`super::storage::plan_storage`].
async fn plan_for(
    fluree: &crate::Fluree,
    config: &IcebergGsConfig,
    location: &str,
) -> QueryResult<StoragePlan> {
    plan_storage(
        &config.catalog,
        &config.storage_io(),
        location,
        fluree.identity_context(),
    )
    .await
    .map_err(|e| storage_query_error("Failed to decide storage", e))
}

/// The lower bound a cached pointer's current snapshot must meet to answer
/// `pin` (the `min_snapshot_ms` rider of `disk_catalog_cache::pointer_is_usable`).
fn pin_min_snapshot_ms(pin: Option<SourceTime>) -> Option<i64> {
    match pin {
        Some(SourceTime::AsOfTimestampMs(ms)) => Some(ms),
        Some(SourceTime::SnapshotId(_)) | None => None,
    }
}

/// Whether metadata served by a cross-query cache is new enough to answer `pin`.
/// Such metadata may predate the catalog's current state, so an as-of instant
/// past its current snapshot, or a snapshot id it does not list, needs a fresh
/// `loadTable` rather than a `NoSnapshotAtTime`/`SnapshotNotFound` or an older
/// snapshot read off stale metadata.
fn cached_metadata_serves_pin(pin: Option<SourceTime>, metadata: &TableMetadata) -> bool {
    match pin {
        None => true,
        Some(SourceTime::SnapshotId(id)) => metadata.snapshot(id).is_some(),
        Some(SourceTime::AsOfTimestampMs(ms)) => metadata
            .current_snapshot()
            .is_some_and(|s| s.timestamp_ms >= ms),
    }
}

/// The deferred builder of a table's store on the pointer rung: the same
/// session-pin ladder as the eager arm ([`resolve_catalog_load_and_storage`]),
/// run by the first read that misses every cache. A typed refusal is the
/// store's own [`IcebergError`], unconverted (see [`StepError`]), so the read
/// reports the same type, status and wire code the eager arm would; any other
/// failure keeps its message and gains the step's name.
#[allow(clippy::too_many_arguments)] // the owned captures of a `'static` builder
fn deferred_storage_builder(
    catalog: Arc<dyn SendCatalogClient>,
    catalog_vends: bool,
    cache: Arc<R2rmlCache>,
    session: Arc<super::catalog_session::IcebergCatalogSession>,
    table_id: TableIdentifier,
    lt_key: String,
    xq_key: String,
    plan: StoragePlan,
    loc: String,
) -> super::lazy_storage::StorageBuilder<'static, IcebergStorageBackend> {
    Arc::new(move || {
        let catalog = Arc::clone(&catalog);
        let cache = Arc::clone(&cache);
        let session = Arc::clone(&session);
        let table_id = table_id.clone();
        let lt_key = lt_key.clone();
        let xq_key = xq_key.clone();
        let plan = plan.clone();
        let loc = loc.clone();
        Box::pin(async move {
            let built = if catalog_vends {
                resolve_catalog_load_and_storage(
                    catalog, cache, session, table_id, lt_key, xq_key, plan,
                )
                .await
                .map(|(storage, _)| storage)
            } else {
                // A catalog that never vends (Glue, S3 Tables) grants nothing
                // beyond the location, and the pointer already pinned this
                // snapshot: a forced build needs no catalog call at all.
                session_storage_inner(&session, &lt_key, &plan, &CatalogGrant::unvended(loc)).await
            };
            built.map_err(|(step, error)| {
                if super::iceberg_catalog::is_typed_storage_error(&error) {
                    error
                } else {
                    // Not a refusal of its own, so the read reports it as an
                    // internal error: name the step that failed in it, as the
                    // eager arm's message does.
                    IcebergError::Storage(format!("{step}: {error}"))
                }
            })
        })
    })
}

/// Resolve `loadTable` (the catalog call — REST GET, Glue `GetTable`, or S3 Tables
/// `GetTableMetadataLocation` — honoring the query pin + the cross-query cache) and
/// build the S3 storage — the SAME session-pin path the eager scan used before the
/// lazy split (PR-8 loadTable-metadata cache, `21-loadtable-metadata-cache.md`).
///
/// Takes OWNED handles (Arcs + owned config) so it can be called BOTH eagerly and
/// from the deferred [`LazyS3Storage`] builder — which must be `'static`, because
/// the Parquet reads `Arc::clone` the storage into `tokio::spawn` (in
/// `fluree-db-iceberg/src/io/send_parquet.rs`) and the provider holds `fluree: &'a`
/// (a borrow that cannot cross the spawn). A future refactor that narrows this back
/// to `&'a` will not fail here — it surfaces as a `'static`-bound lifetime error at
/// that spawn site, so the ownership is load-bearing, not incidental. This runs ONLY when
/// a real S3 read is needed: its `r2rml.load_table` span, and the REST client's
/// first-use OAuth token exchange, are exactly what the deterministic cache gate
/// proves absent (`load_table.n=0` AND `oauth_token.n=0`) on a fully disk-cached
/// query. No duplicate ladder — this IS the ladder both paths share.
#[allow(clippy::too_many_arguments)] // owned captures of the `'static` deferred builder
async fn resolve_catalog_load_and_storage(
    catalog: Arc<dyn SendCatalogClient>,
    cache: Arc<R2rmlCache>,
    session: Arc<super::catalog_session::IcebergCatalogSession>,
    table_id: TableIdentifier,
    lt_key: String,
    cross_query_key: String,
    plan: StoragePlan,
) -> StepResult<(Arc<IcebergStorageBackend>, LoadTableResponse)> {
    // (1) Resolve the loadTable response, cheapest first: the per-query pin, then
    // the cross-query cache (skips the ~1–3s GET), then a real catalog load.
    let load_response = if let Some(cached) = session.cached_load_table(&lt_key) {
        cached
    } else {
        let pinned = session.pinned_metadata_location(&lt_key);
        let cross_query = if pinned.is_none() {
            cache.get_rest_load_table(&cross_query_key)
        } else {
            None
        };
        let mut resp = if let Some(cq) = cross_query {
            cq.to_response()
        } else {
            // The cold REST/OAuth catalog round-trip — the `r2rml.load_table` span
            // the cache gate proves absent when disk-warm.
            let actual = catalog
                .load_table(&table_id, plan.reads_vended())
                .instrument(tracing::debug_span!(
                    "r2rml.load_table",
                    namespace = %table_id.namespace,
                    table = %table_id.table,
                ))
                .await
                .map_err(|e| ("Failed to load table from catalog", e))?;
            cache.put_rest_load_table(
                cross_query_key.clone(),
                Arc::new(super::catalog_session::CachedLoadTable::from_response(
                    &actual,
                )),
            );
            let mut r = actual;
            if let Some(ref pinned_loc) = pinned {
                if *pinned_loc != r.metadata_location {
                    r.metadata_location = pinned_loc.clone();
                }
            }
            r
        };
        session.store_load_table(lt_key.clone(), &resp);
        if let Some(pinned_loc) = session.pinned_metadata_location(&lt_key) {
            resp.metadata_location = pinned_loc;
        }
        resp
    };

    // (2) Build (or reuse the query session's) storage from the source's plan —
    // §2 fail-closed and session reuse included, shared verbatim with the eager
    // arm.
    let grant = CatalogGrant::from_load(&load_response, Some((&catalog, &table_id)));
    let storage = session_storage_inner(&session, &lt_key, &plan, &grant).await?;

    Ok((storage, load_response))
}

/// A table resolved for one query: its store (built only when a read misses
/// every cache, on the pointer rung), the snapshot-pinned metadata and its
/// location, and the storage scope every cache of the table is keyed by.
#[derive(Clone)]
struct TableContext {
    storage: Arc<LazyS3Storage<'static>>,
    metadata: Arc<TableMetadata>,
    /// The metadata's location and, for a name that is not unique, the
    /// content read there: what every cache of the table's layers is keyed by.
    metadata_key: MetadataKey,
    scope: StorageScope,
}

impl FlureeR2rmlProvider<'_> {
    /// Body of [`R2rmlTableProvider::table_row_count`], split out so the trait
    /// method can wrap it in the `r2rml.count_manifest` timing span via
    /// `.instrument()` (the same pattern as [`Self::scan_table_inner`]).
    async fn table_row_count_inner(
        &self,
        graph_source_id: &str,
        table_name: &str,
        non_null_cols: &[String],
        equal: &[ScanFilter],
        _as_of_t: Option<i64>,
    ) -> QueryResult<Option<u64>> {
        #[cfg(feature = "delta")]
        if let Some(delta) = self.delta_source(graph_source_id).await? {
            return delta
                .row_count(
                    self.fluree,
                    &self.state().session,
                    table_name,
                    non_null_cols,
                    equal,
                    self.source_time(graph_source_id),
                )
                .await;
        }
        // Only a Delta log is read for which rows meet a condition.
        if !equal.is_empty() {
            tracing::Span::current().record("fired", false);
            return Ok(None);
        }
        #[cfg(feature = "sql")]
        if let Some(sql) = self.sql_source(graph_source_id).await? {
            self.refuse_pin_on_sql_source(graph_source_id)?;
            let mapping = self.compiled_mapping(graph_source_id, None).await?;
            return sql
                .row_count(&self.state().session, &mapping, table_name, non_null_cols)
                .await;
        }
        // A filtered map counts the rows its filter keeps, which no manifest
        // statistic knows: decline, and the caller counts them by scanning.
        let logical = self.logical_scan(graph_source_id, table_name).await?;
        if logical.is_filtered() {
            tracing::Span::current().record("fired", false);
            debug!(
                table_name = %table_name,
                "COUNT(*) manifest shortcut declined: the triples map filters its table"
            );
            return Ok(None);
        }
        let table_name = logical.table.as_str();
        // Same pinned context as the scan: one Iceberg snapshot per query (the
        // shared `self.state().session` pin), so a count and a scan cannot disagree.
        // GREP: r2rml-as-of-t — `as_of_t` is a Fluree `t` and is ignored here as in
        // `scan_table_inner`; a time pin is resolved by the same `select_snapshot`
        // the scan uses, so a COUNT and a scan in one query read the same snapshot.
        let TableContext {
            storage,
            metadata,
            metadata_key,
            scope,
        } = self.load_table_context(graph_source_id, table_name).await?;

        // The count must equal a full scan of THIS snapshot — the one the scan
        // planner reads from the same pinned metadata. No snapshot (an empty
        // table) or no schema: decline and let the scan handle it (an empty scan
        // folds to 0; a missing schema surfaces the scan's own error).
        let Some(selected) = self.select_snapshot(graph_source_id, table_name, &metadata)? else {
            return Ok(None);
        };
        let snapshot = selected.snapshot;
        let Some(schema) = metadata.read_schema_for_snapshot(snapshot) else {
            return Ok(None);
        };
        let schema = schema.as_ref();
        // An unfiltered `rr:sqlQuery` still names columns; refuse one the table
        // lacks here as the scan does.
        logical.row_filter(schema).map_err(|e| {
            QueryError::InvalidQuery(format!("Graph source '{graph_source_id}': {e}"))
        })?;
        let cache_key = snapshot_cache_key(&metadata_key, selected);

        // Manifest-only read (never a Parquet/data file): the live data files, and
        // whether the snapshot carries merge-on-read delete manifests.
        //
        // PR-8 slice 2: this manifest read (the COUNT(*) path's, ~450ms cold) is
        // keyed by the metadata's content (`MetadataKey`), so persist it to the
        // disk catalog cache and serve it from there on a warm-catalog cold
        // process (no S3 read, no `r2rml.count_manifest_read` span).
        //
        // Measurement sub-span (PR-8 cold decomposition): the COUNT(*) path's
        // manifest-list + manifest read (the scan path's equivalent is
        // `iceberg.scan_plan`). For a bare `COUNT(*)` (q036) this plus
        // `r2rml.load_table` + `r2rml.read_metadata` accounts for the entire cold
        // wall — no data file is read. Allowlisted in `fluree-bench-virtual::spans`.
        let catalog_cache = self.catalog_disk_cache();
        let (data_files, has_delete_manifests) = if let Some(hit) =
            catalog_cache.get_count_stats(&scope, &cache_key)
        {
            debug!(table_name = %table_name, "COUNT(*) manifest stats disk-cache hit");
            hit
        } else {
            let (data_files, _manifests_read, has_delete_manifests) =
                send_read_snapshot_data_files(storage.as_ref(), snapshot)
                    .instrument(tracing::debug_span!(
                        "r2rml.count_manifest_read",
                        table_name
                    ))
                    .await
                    .map_err(|e| {
                        storage_query_error(
                            &format!("Failed to read manifests for row count of '{table_name}'"),
                            e,
                        )
                    })?;
            catalog_cache.put_count_stats(&scope, &cache_key, &data_files, has_delete_manifests);
            (data_files, has_delete_manifests)
        };

        let count =
            sound_manifest_row_count(schema, &data_files, has_delete_manifests, non_null_cols);
        // Recorded on the `r2rml.count_manifest` span wrapping this body.
        tracing::Span::current().record("fired", count.is_some());
        match count {
            Some(n) => debug!(
                table_name = %table_name,
                count = n,
                non_null_cols = non_null_cols.len(),
                "COUNT(*) manifest shortcut: answered from manifest record_count sum"
            ),
            None => debug!(
                table_name = %table_name,
                has_delete_manifests,
                "COUNT(*) manifest shortcut declined; falling back to scan"
            ),
        }
        Ok(count)
    }

    /// Whether `table_name` is already resolved (with unexpired credentials) in
    /// this query's session pin, so [`R2rmlTableProvider::prefetch_tables`] can
    /// skip re-warming it. A name that fails to parse is reported as NOT pinned so
    /// prefetch still attempts it and the real scan surfaces any error.
    fn is_table_pinned(&self, graph_source_id: &str, table_name: &str) -> bool {
        use fluree_db_iceberg::catalog::parse_table_identifier;
        let Ok(id) = parse_table_identifier(table_name) else {
            return false;
        };
        let key = super::catalog_session::IcebergCatalogSession::load_table_key(
            graph_source_id,
            &id.namespace,
            &id.table,
        );
        self.state().session.is_pinned(&key)
    }

    /// The persistent on-disk catalog cache (PR-8 slice 2), rooted in a dedicated
    /// dir sibling to this instance's Parquet/binary artifact cache so the cold
    /// benchmark protocol can clear data while keeping catalog persistence. Cheap
    /// to build per call (a `create_dir_all` that no-ops once the dir exists).
    fn catalog_disk_cache(&self) -> super::disk_catalog_cache::DiskCatalogCache {
        let artifact_dir = self.fluree.binary_store_cache_dir();
        super::disk_catalog_cache::DiskCatalogCache::for_dir(
            &super::disk_catalog_cache::catalog_cache_dir(&artifact_dir),
        )
    }

    /// Resolve a graph source down to its pinned Iceberg table context: the S3
    /// storage, the (metadata-location-pinned) [`TableMetadata`], and that metadata
    /// location. Shared by [`Self::scan_table_inner`] and
    /// [`R2rmlTableProvider::table_row_count`] so a `COUNT` and a scan in the same
    /// query read ONE Iceberg snapshot — the whole `loadTable` resolution (the
    /// per-query snapshot pin in [`super::catalog_session::IcebergCatalogSession`]
    /// plus the cross-query / metadata caches) runs here, through the shared
    /// `self.state().session`, exactly as the scan did before this was extracted. It
    /// excludes the scan-only concerns — the "Starting Iceberg table scan" log and
    /// the Parquet disk cache — which stay in `scan_table_inner`.
    /// Warm the in-memory + disk metadata caches for `metadata_location` WITHOUT
    /// any S3 read — the in-memory moka first, then the persistent slice-2 disk
    /// cache (warming the moka layer on a disk hit). `None` when neither has it (a
    /// real S3 read would be required, which the caller does via `storage`). Used
    /// by the pointer rung to serve metadata with zero storage. Both layers are
    /// keyed by `scope`, the storage identity the source reads as.
    async fn metadata_from_caches(
        &self,
        scope: &StorageScope,
        key: &MetadataKey,
    ) -> Option<Arc<TableMetadata>> {
        cached_metadata(
            self.fluree.r2rml_cache(),
            &self.catalog_disk_cache(),
            scope,
            key,
        )
        .await
    }

    /// Resolve the effective table location for a Direct-mode scan. When
    /// `table_location` is a warehouse ROOT (a catalog-less multi-table copy) —
    /// detected because its leaf directory does not name the requested table —
    /// LIST the root once (session-cached, one LIST per build) and match THIS
    /// table's own `<name>.<suffix>/` (or bare `<name>/`) directory beneath it,
    /// case-insensitively on the name part. A root laid out by namespace
    /// (`<root>/<namespace>/<table>`, or `<namespace>.db/`) is searched there
    /// and only there, so same-named tables in different namespaces stay
    /// distinct; a root with no directory for the namespace is matched flat. Ambiguity or a miss fails loud, naming
    /// the candidates. Otherwise (a single-table direct location) returns
    /// `table_location` unchanged, so the caller's resolution is byte-identical.
    ///
    /// Detection is pure string logic; a table literally named after its parent
    /// directory reads as single-table (documented in `iceberg map --help`).
    async fn resolve_direct_table_location(
        &self,
        table_location: &str,
        table_id: &TableIdentifier,
        lt_key: &str,
        plan: &StoragePlan,
    ) -> QueryResult<String> {
        let trimmed = table_location.trim_end_matches('/');
        let leaf = trimmed.rsplit('/').next().unwrap_or("");
        let leaf_name = leaf.split('.').next().unwrap_or("");
        let requested = table_id.table.trim();
        let is_warehouse = !requested.is_empty() && !leaf_name.eq_ignore_ascii_case(requested);
        if !is_warehouse {
            return Ok(table_location.to_string());
        }

        let root = trimmed.to_string();
        let listing = self.warehouse_listing(&root, lt_key, plan).await?;

        // Namespaced layout first: `<root>/<namespace>/<table>`, one directory
        // per namespace level. Without it two namespaces holding a same-named
        // table collide on the table name. A root with no directory for the
        // namespace is the flat layout below (a Snowflake-style copy, where the
        // namespace names no directory at all). A directory that is itself a
        // table (a flat root's `sales/` for a mapping naming `sales.orders`)
        // is no namespace either. A namespace directory is authoritative: a
        // table missing from it is a miss, never a match on a stray
        // `<root>/<table>`.
        if let Some(ns_dir) = self
            .resolve_namespace_dir(&root, &listing, &table_id.namespace, lt_key, plan)
            .await?
        {
            let ns_listing = self.warehouse_listing(&ns_dir, lt_key, plan).await?;
            let candidates = if listing_is_single_table(&ns_listing) {
                None
            } else {
                Some(fluree_db_iceberg::catalog::warehouse_table_dir_candidates(
                    requested,
                    &ns_listing,
                ))
            };
            match candidates.as_deref() {
                None => {}
                Some([one]) => return Ok(format!("{ns_dir}/{}", one.trim_end_matches('/'))),
                Some([]) => {
                    return Err(QueryError::InvalidQuery(format!(
                        "warehouse-root resolution for table '{table_id}': no directory under \
                         namespace directory {ns_dir} matches '{requested}' (matched on the name \
                         before '.', case-insensitive). Found {} directories: [{}]",
                        ns_listing.len(),
                        ns_listing.join(", ")
                    )));
                }
                Some(many) => {
                    return Err(QueryError::InvalidQuery(format!(
                        "warehouse-root resolution for table '{table_id}': AMBIGUOUS under \
                         {ns_dir} — {} directories match: [{}]",
                        many.len(),
                        many.iter()
                            .map(|d| d.as_str())
                            .collect::<Vec<_>>()
                            .join(", ")
                    )));
                }
            }
        }

        let matched =
            match fluree_db_iceberg::catalog::match_warehouse_table_dir(requested, &listing) {
                Ok(m) => m,
                Err(e) => {
                    // MAJOR-3 (#1529 review): the leaf-name heuristic (split on the
                    // FIRST '.') can misclassify a legitimate SINGLE-table direct
                    // location as a warehouse root — a table dir suffixed like
                    // `orders-1a2b3c4d`, or a dir literally `DW.FACT_ORDER`. A real
                    // Iceberg table directory has a `metadata/` child; if the listing
                    // has one, this IS a single table, so return the location
                    // unchanged rather than fail with a confusing "no directory
                    // matches" error.
                    if listing_is_single_table(&listing) {
                        return Ok(table_location.to_string());
                    }
                    return Err(QueryError::InvalidQuery(format!(
                        "warehouse-root resolution for table '{}': {e}",
                        table_id.table
                    )));
                }
            };
        Ok(format!("{root}/{matched}"))
    }

    /// The child-directory listing of a warehouse directory: one LIST per
    /// directory per build, session-cached.
    async fn warehouse_listing(
        &self,
        dir: &str,
        lt_key: &str,
        plan: &StoragePlan,
    ) -> QueryResult<Arc<Vec<String>>> {
        if let Some(listing) = self.state().session.cached_warehouse_listing(dir) {
            return Ok(listing);
        }
        let storage =
            session_storage(&self.state().session, lt_key, plan, &CatalogGrant::direct()).await?;
        let dirs = storage
            .list_dir(dir)
            .await
            .map_err(|e| storage_query_error(&format!("Failed to LIST warehouse root {dir}"), e))?;
        info!(
            warehouse_root = %dir,
            tables_found = dirs.len(),
            "Listed catalog-less warehouse root (direct mode)"
        );
        Ok(self
            .state()
            .session
            .store_warehouse_listing(dir.to_string(), dirs))
    }

    /// The directory under `root` for `namespace`, descending one directory per
    /// dot-separated level. `None` when any level has no directory — the root
    /// is not laid out by namespace.
    async fn resolve_namespace_dir(
        &self,
        root: &str,
        root_listing: &Arc<Vec<String>>,
        namespace: &str,
        lt_key: &str,
        plan: &StoragePlan,
    ) -> QueryResult<Option<String>> {
        let mut dir = root.to_string();
        let mut listing = Arc::clone(root_listing);
        let levels: Vec<&str> = namespace
            .split('.')
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .collect();
        if levels.is_empty() {
            return Ok(None);
        }
        for (i, level) in levels.iter().enumerate() {
            let Some(child) =
                fluree_db_iceberg::catalog::match_warehouse_namespace_dir(level, &listing)
                    .map_err(|e| {
                        QueryError::InvalidQuery(format!(
                            "warehouse-root resolution for namespace '{namespace}' under {dir}: {e}"
                        ))
                    })?
            else {
                return Ok(None);
            };
            dir = format!("{dir}/{child}");
            if i + 1 < levels.len() {
                listing = self.warehouse_listing(&dir, lt_key, plan).await?;
            }
        }
        Ok(Some(dir))
    }

    /// Plan a scan of `snapshot` from its kept file list, the one path every
    /// plan of a snapshot goes through (a scan's, and a keyed read's file
    /// counts): the in-memory scan-files cache, then the disk catalog cache
    /// (promoted into memory), else the manifests, read once and kept in both.
    /// Whatever the planner's filter, the list kept is the whole unfiltered
    /// one; `plan_from_files` prunes it with the same file test the manifest
    /// walk uses, and re-applies the merge-on-read refusal.
    async fn plan_from_kept_files<S: SendIcebergStorage>(
        &self,
        planner: &SendScanPlanner<'_, S>,
        snapshot: &fluree_db_iceberg::metadata::Snapshot,
        scope: &StorageScope,
        cache_key: &SnapshotFilesKey,
        metadata_location: &str,
    ) -> QueryResult<ScanPlan> {
        let cache = self.fluree.r2rml_cache();
        let plan = if let Some(cached) = cache.get_scan_files(scope, cache_key).await {
            debug!(
                metadata_location = %metadata_location,
                cached_files = cached.data_files.len(),
                "Iceberg scan-files cache hit"
            );
            planner
                .plan_from_files(snapshot, cached.kept())
                .map_err(|e| storage_query_error("Failed to plan scan", e))?
        } else if let Some(disk) = self.catalog_disk_cache().get_scan_files(scope, cache_key) {
            // PR-8 slice 2: in-memory miss, but the persistent disk catalog
            // cache has this snapshot's file list — a warm-catalog cold process
            // skips the manifest read. The plan re-applies the merge-on-read
            // refusal (F-AUD-1, the cross-process case: an entry written under
            // the override by an earlier process) before the list is promoted
            // into the in-memory cache.
            debug!(
                metadata_location = %metadata_location,
                cached_files = disk.data_files.len(),
                "Iceberg scan-files disk-cache hit"
            );
            let plan = planner
                .plan_from_files(snapshot, disk.kept())
                .map_err(|e| storage_query_error("Failed to plan scan", e))?;
            cache.put_scan_files(scope, cache_key, disk).await;
            plan
        } else {
            debug!(metadata_location = %metadata_location, "Iceberg scan-files cache miss");
            let (plan, files) = planner
                .plan_scan_for_snapshot_retaining_files(snapshot)
                .await
                .map_err(|e| storage_query_error("Failed to plan scan", e))?;
            let cached = Arc::new(CachedScanFiles::new(files, plan.has_delete_manifests));
            // Persist to the disk catalog cache (keyed by content, immutable),
            // also when the list is too large for the in-memory cache. Written
            // off this query's path: thousands of files are megabytes of JSON.
            self.catalog_disk_cache().put_scan_files_in_background(
                scope.clone(),
                cache_key.clone(),
                Arc::clone(&cached),
            );
            cache.put_scan_files(scope, cache_key, cached).await;
            plan
        };
        Ok(plan)
    }

    /// Build (or find cached) the shared catalog client a source's table loads
    /// use, so loads issued together share one. A Direct source has none.
    async fn warm_catalog_client(
        &self,
        graph_source_id: &str,
        config: SourceConfig<'_>,
    ) -> QueryResult<()> {
        shared_catalog_client(self.fluree, graph_source_id, config.json, config.iceberg)
            .await
            .map(drop)
    }

    /// Resolve `table_name` of `graph_source_id`: its metadata, the snapshot
    /// pin, and its store. A table this provider resolved under the same pin
    /// within [`RECENT_CONTEXT_REUSE`] is served from that resolution: within
    /// one query every touch of a table reads one snapshot anyway, and
    /// resolving repeats the catalog bookkeeping (a pointer write to the disk
    /// cache, local path checks) for each scan, count, file count and key
    /// check of the table.
    async fn load_table_context(
        &self,
        graph_source_id: &str,
        table_name: &str,
    ) -> QueryResult<TableContext> {
        let key = (graph_source_id.to_string(), table_name.to_string());
        let pin = self.source_time(graph_source_id);
        {
            let recent = self
                .state()
                .recent_contexts
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(r) = recent.get(&key) {
                if recent_context_serves(r.at, r.pin, pin, std::time::Instant::now()) {
                    return Ok(r.context.clone());
                }
            }
        }
        let context = self
            .resolve_table_context(graph_source_id, table_name)
            .await?;
        self.remember_context(graph_source_id, table_name, &context);
        Ok(context)
    }

    /// Keep `context`, just resolved for `table_name` of `graph_source_id`,
    /// for [`Self::load_table_context`] to serve within
    /// [`RECENT_CONTEXT_REUSE`].
    fn remember_context(&self, graph_source_id: &str, table_name: &str, context: &TableContext) {
        self.state()
            .recent_contexts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(
                (graph_source_id.to_string(), table_name.to_string()),
                RecentContext {
                    at: std::time::Instant::now(),
                    pin: self.source_time(graph_source_id),
                    context: context.clone(),
                },
            );
    }

    /// [`Self::load_table_context`] without the reuse: resolve the table now,
    /// from the source's published record.
    async fn resolve_table_context(
        &self,
        graph_source_id: &str,
        table_name: &str,
    ) -> QueryResult<TableContext> {
        // Look up the graph source record to get Iceberg connection info
        let record = self
            .fluree
            .nameservice()
            .lookup_graph_source(graph_source_id)
            .await
            .map_err(|e| QueryError::Nameservice(e.to_string()))?
            // A drop leaves the record as a tombstone.
            .filter(|record| !record.retracted)
            .ok_or_else(|| {
                QueryError::InvalidQuery(format!("Graph source '{graph_source_id}' not found"))
            })?;

        // Parse the Iceberg graph source config
        require_iceberg_backed(&record, graph_source_id)?;
        let iceberg_config = IcebergGsConfig::from_json(&record.config).map_err(|e| {
            QueryError::Internal(format!(
                "Failed to parse Iceberg graph source config for '{graph_source_id}': {e}"
            ))
        })?;
        let config = SourceConfig {
            json: &record.config,
            iceberg: &iceberg_config,
        };
        self.load_table_context_in(graph_source_id, config, table_name)
            .await
    }

    /// [`Self::resolve_table_context`] for a source whose configuration is
    /// `config`, published or not: registration loads a source's tables
    /// before publishing it, the way its queries will.
    async fn load_table_context_in(
        &self,
        graph_source_id: &str,
        config: SourceConfig<'_>,
        table_name: &str,
    ) -> QueryResult<TableContext> {
        // Callers resolve a logical table first (`logical_scan`): an alias here
        // would read the table without the map's row filter.
        if fluree_db_r2rml::mapping::LogicalTable::is_sql_query_alias(table_name) {
            return Err(QueryError::Internal(format!(
                "Graph source '{graph_source_id}': rr:sqlQuery logical table '{table_name}' \
                 reached the table loader unresolved"
            )));
        }
        let (record_config, iceberg_config) = (config.json, config.iceberg);

        // Validate the config
        iceberg_config.validate().map_err(|e| {
            QueryError::InvalidQuery(format!(
                "Invalid Iceberg graph source config for '{graph_source_id}': {e}"
            ))
        })?;

        // Branch on catalog mode: REST vs Direct
        use fluree_db_iceberg::config::CatalogConfig;
        use fluree_db_iceberg::SendDirectCatalogClient;

        // Parse the table identifier
        use fluree_db_iceberg::catalog::parse_table_identifier;
        let table_id = if !table_name.is_empty() {
            parse_table_identifier(table_name).map_err(|e| {
                QueryError::Internal(format!(
                    "Failed to parse table identifier '{table_name}': {e}"
                ))
            })?
        } else {
            iceberg_config.table_identifier().map_err(|e| {
                QueryError::Internal(format!("Failed to parse table identifier: {e}"))
            })?
        };

        // PR-8 loadTable-metadata cache: before building storage, try to resolve
        // this table WITHOUT the ~1–3s loadTable REST GET. The persisted pointer
        // (credential-free) gives the `metadata_location`; slice-2 gives the parsed
        // metadata — both with zero S3. When they hit, storage construction (and
        // thus the GET + its OAuth token exchange) is DEFERRED behind a
        // `LazyS3Storage` and never forced if every Parquet file is also disk-
        // cached → the deterministic gate's `load_table.n=0` AND `oauth_token.n=0`.
        // Catalog-backed sources only (REST, Glue, S3 Tables); Direct mode has its
        // own metadata-location cache.
        let lt_key = super::catalog_session::IcebergCatalogSession::load_table_key(
            graph_source_id,
            &table_id.namespace,
            &table_id.table,
        );
        let xq_key = cross_query_key(&lt_key, record_config, self.fluree.identity_context());
        let disk = self.catalog_disk_cache();
        let source_time = self.source_time(graph_source_id);
        let catalog_label = iceberg_config.catalog.catalog_label().to_string();
        let catalog_vends = iceberg_config.catalog.vends_credentials();
        if !matches!(iceberg_config.catalog, CatalogConfig::Direct { .. }) {
            // A snapshot pin from an EARLIER touch of this table THIS query wins
            // unconditionally over the disk pointer (correlated re-loads must read
            // ONE snapshot). Only when unpinned do we consult the disk pointer.
            // GREP: r2rml-as-of-t — a time-pinned query only takes the pointer
            // when its metadata can answer the pin, so bounded staleness never
            // downgrades a time-travel request; otherwise it falls through to a
            // fresh `loadTable`.
            //
            // The pin and the pointer name the metadata by its `MetadataKey`, so a
            // location whose name is not unique still names the content they saw
            // there. A session pin of such a name that recorded no content names
            // nothing; the eager path below reads it again.
            let from_session = self
                .state()
                .session
                .pinned_metadata_location(&lt_key)
                .is_some();
            let candidate = if from_session {
                self.state().session.pinned_metadata_key(&lt_key)
            } else {
                disk.get_metadata_location(&xq_key, pin_min_snapshot_ms(source_time))
            };
            if let Some(key) = candidate {
                let loc = key.location().to_string();
                // The storage decision comes first: the policy applies and a
                // Google identity is proven before anything cached is served, and
                // its scope is what every cache below is keyed by.
                let plan = plan_for(self.fluree, iceberg_config, &loc).await?;
                let cached = self
                    .metadata_from_caches(plan.scope(), &key)
                    .await
                    .filter(|md| from_session || cached_metadata_serves_pin(source_time, md));
                if let Some(md) = cached {
                    // Pin the location BEFORE serving: a later touch whose disk
                    // pointer has since expired (TTL boundary mid-query) then still
                    // resolves THIS snapshot via `pinned_metadata_location` — the
                    // eager path reloads only credentials and re-pins here. Without
                    // this, the never-forced metadata path could read two snapshots
                    // in one query (the pin contract, `catalog_session.rs`).
                    self.state()
                        .session
                        .pin_metadata_location(lt_key.clone(), key.clone());
                    // Build/get the process-wide catalog client. Client construction
                    // does NO network; the REST OAuth token exchange rides the first
                    // catalog op (the loadTable GET, deferred) — a property ENFORCED
                    // by the cache gate's `oauth_token.n=0`, which fails forever if
                    // construction ever starts doing the token exchange.
                    let catalog = shared_catalog_client(
                        self.fluree,
                        graph_source_id,
                        record_config,
                        iceberg_config,
                    )
                    .await?
                    .expect("a non-Direct source has a catalog client");
                    // Owned captures for the `'static` deferred builder (the
                    // provider's `fluree: &'a` borrow can't cross the Parquet
                    // `tokio::spawn`).
                    let builder = deferred_storage_builder(
                        catalog,
                        catalog_vends,
                        Arc::clone(self.fluree.r2rml_cache()),
                        Arc::clone(&self.state().session),
                        table_id.clone(),
                        lt_key.clone(),
                        xq_key.clone(),
                        plan.clone(),
                        loc.clone(),
                    );
                    return Ok(TableContext {
                        storage: Arc::new(LazyS3Storage::deferred(builder)),
                        metadata: md,
                        metadata_key: key,
                        scope: plan.scope().clone(),
                    });
                }
            }
        }

        // Resolve metadata location and create storage based on catalog mode.
        // `mut` so we can move the REST catalog's inline metadata out of the
        // response below (see the metadata resolution) without cloning it.
        let mut direct_location: Option<String> = None;
        // The metadata a recent resolution of this table recorded: the Direct
        // location cache's entry (bounded by its TTL), else this query's pin.
        // Its caches are asked for it before the file is read.
        let mut known_key: Option<MetadataKey> = None;
        let mut direct_resolved = false;
        let (mut load_response, storage, plan) = match &iceberg_config.catalog {
            CatalogConfig::Rest { .. }
            | CatalogConfig::Glue { .. }
            | CatalogConfig::S3Tables { .. } => {
                let cache = self.fluree.r2rml_cache();

                // Process-wide catalog client keyed by the source config
                // fingerprint: a REST client's OAuth `CachedToken` and every
                // client's HTTPS connection pool are reused across queries, so a
                // warm server does one token exchange per ~hour instead of one per
                // query. The fingerprint hashes the full source config, so a
                // rotated PAT (or any config change) builds a fresh client.
                let catalog = shared_catalog_client(
                    self.fluree,
                    graph_source_id,
                    record_config,
                    iceberg_config,
                )
                .await?
                .expect("a non-Direct source has a catalog client");

                let lt_key = super::catalog_session::IcebergCatalogSession::load_table_key(
                    graph_source_id,
                    &table_id.namespace,
                    &table_id.table,
                );

                // Resolve `loadTable`, cheapest first: (1) the per-query pin (one
                // snapshot for the whole query); (2) the cross-query cache (skips
                // the ~1.3–3s catalog GET, TTL + creds gated); (3) a real catalog
                // load, which populates both caches.
                let load_response = if let Some(cached) =
                    self.state().session.cached_load_table(&lt_key)
                {
                    debug!(namespace = %table_id.namespace, table = %table_id.table,
                        "loadTable pin hit (query-scoped)");
                    cached
                } else {
                    let pinned = self.state().session.pinned_metadata_location(&lt_key);
                    // A cross-query hit applies only on the FIRST resolution of
                    // this table in the query. Once pinned, a reload is a creds
                    // refresh that must keep the pinned snapshot. A time-pinned
                    // query skips it too: the entry carries only a location, so
                    // whether it is new enough for the pin can't be checked.
                    let cross_query = if pinned.is_none() && source_time.is_none() {
                        cache.get_rest_load_table(&xq_key)
                    } else {
                        None
                    };
                    let mut resp = if let Some(cq) = cross_query {
                        debug!(namespace = %table_id.namespace, table = %table_id.table,
                            "loadTable cache hit (cross-query)");
                        cq.to_response()
                    } else {
                        info!(catalog = %catalog_label, namespace = %table_id.namespace,
                            table = %table_id.table, "Loading table from catalog");
                        // The cold REST/OAuth catalog round-trip (~1-3s) — the
                        // highest-value span for attributing a slow virtual-dataset
                        // query to cold-remote-retrieval vs. caching vs. decode.
                        let actual = catalog
                            .load_table(
                                &table_id,
                                iceberg_config
                                    .io
                                    .requests_vended_credentials(&iceberg_config.catalog),
                            )
                            .instrument(tracing::debug_span!(
                                "r2rml.load_table",
                                namespace = %table_id.namespace,
                                table = %table_id.table,
                            ))
                            .await
                            .map_err(|e| {
                                storage_query_error("Failed to load table from catalog", e)
                            })?;
                        // The cross-query cache reflects the CURRENT catalog state
                        // (never this query's pin), so other queries see the newest
                        // snapshot within the TTL.
                        cache.put_rest_load_table(
                            xq_key.clone(),
                            Arc::new(super::catalog_session::CachedLoadTable::from_response(
                                &actual,
                            )),
                        );
                        // This query keeps its pinned snapshot across a creds
                        // refresh: vended creds are bucket/prefix-scoped, so the
                        // fresh creds still read the pinned snapshot's immutable
                        // data files.
                        let mut r = actual;
                        if let Some(ref pinned_loc) = pinned {
                            if *pinned_loc != r.metadata_location {
                                debug!(pinned = %pinned_loc, reloaded = %r.metadata_location,
                                    "Refreshed vended credentials; keeping the query's pinned snapshot");
                                r.metadata_location = pinned_loc.clone();
                            }
                        }
                        info!(metadata_location = %r.metadata_location,
                            has_credentials = r.credentials.is_some(), "Loaded table metadata location");
                        r
                    };
                    self.state().session.store_load_table(lt_key.clone(), &resp);
                    // Converge on the pinned snapshot. `store_load_table` keeps the
                    // first writer's `metadata_location`, so if a concurrent first
                    // load of this table pinned a different location between our
                    // pin check above and this store, adopt the winning pin rather
                    // than scan our own freshly loaded location — otherwise two
                    // scans in one query could read different snapshots
                    // (fluree/db#1406 review). Sequential execution makes this a
                    // no-op; it holds the invariant unconditionally.
                    if let Some(pinned_loc) = self.state().session.pinned_metadata_location(&lt_key)
                    {
                        resp.metadata_location = pinned_loc;
                    }
                    resp
                };

                // The source's storage decision for the table, then §2 fail-closed +
                // query-session reuse + construction, shared verbatim with the
                // deferred `LazyS3Storage` builder's path so the two can never make
                // different credential decisions for the same table (see
                // `session_storage`).
                let plan = plan_for(
                    self.fluree,
                    iceberg_config,
                    &load_response.metadata_location,
                )
                .await?;
                let grant = CatalogGrant::from_load(&load_response, Some((&catalog, &table_id)));
                let storage =
                    session_storage(&self.state().session, &lt_key, &plan, &grant).await?;

                (load_response, storage, plan)
            }
            CatalogConfig::Direct { table_location } => {
                // Session cache key for this table's storage client — the same
                // key the REST branch uses (source id + fully-qualified table),
                // so repeated scans of one Direct table in a query reuse a single
                // S3 client instead of rebuilding it (credential-chain resolution
                // + a fresh connection pool) per scan (fluree/db#1498).
                let lt_key = super::catalog_session::IcebergCatalogSession::load_table_key(
                    graph_source_id,
                    &table_id.namespace,
                    &table_id.table,
                );

                // One storage decision for the whole Direct table (the root and the
                // table beneath it share a scheme and bucket).
                let plan = plan_for(self.fluree, iceberg_config, table_location).await?;

                // Warehouse-root resolution: when `table_location` is a warehouse
                // ROOT (a catalog-less multi-table copy) rather than a single
                // table dir, resolve THIS table's own directory beneath it via one
                // session-cached LIST. Single-table direct returns `table_location`
                // unchanged, so its behavior below is byte-identical.
                let effective_location = self
                    .resolve_direct_table_location(table_location, &table_id, &lt_key, &plan)
                    .await?;
                let table_location = &effective_location;
                direct_location = Some(effective_location.clone());

                info!(
                    table_location = %table_location,
                    "Loading table via direct S3 access"
                );

                let cache = self.fluree.r2rml_cache();
                // Storage construction sits BELOW the metadata-location check so a
                // hit resolves through `session_storage`, which serves the
                // session-cached client when this table was already resolved this
                // query and skips the client build entirely. Both arms still
                // need storage (the scan reads data files; the miss arm also reads
                // version-hint/metadata via the direct catalog), so this is a
                // reordering — the session cache covers it, not an elision.
                let (load_response, storage) = if let Some(metadata) = cache
                    .get_direct_metadata_location(plan.scope(), table_location)
                    .await
                {
                    debug!(
                        table_location = %table_location,
                        metadata_location = %metadata.location(),
                        "Direct metadata-location cache hit"
                    );
                    let storage = session_storage(
                        &self.state().session,
                        &lt_key,
                        &plan,
                        &CatalogGrant::direct(),
                    )
                    .await?;
                    let load_response = fluree_db_iceberg::catalog::LoadTableResponse {
                        metadata_location: metadata.location().to_string(),
                        config: std::collections::HashMap::default(),
                        credentials: None,
                        metadata: None,
                    };
                    known_key = Some(metadata);
                    (load_response, storage)
                } else {
                    debug!(table_location = %table_location, "Direct metadata-location cache miss");

                    // The direct catalog reads version-hint.text + metadata from
                    // storage, so it needs the storage client up front.
                    let storage = session_storage(
                        &self.state().session,
                        &lt_key,
                        &plan,
                        &CatalogGrant::direct(),
                    )
                    .await?;

                    let direct_catalog =
                        SendDirectCatalogClient::new(table_location.clone(), Arc::clone(&storage));

                    let load_response =
                        direct_catalog
                            .load_table(&table_id, false)
                            .await
                            .map_err(|e| {
                                storage_query_error(
                                    &format!(
                                        "Failed to resolve table metadata from {table_location}"
                                    ),
                                    e,
                                )
                            })?;
                    // Cached below, once the content read there is known.
                    direct_resolved = true;
                    (load_response, storage)
                };

                info!(
                    metadata_location = %load_response.metadata_location,
                    "Resolved table metadata via version-hint.text"
                );

                (load_response, storage, plan)
            }
        };

        // Resolve the table metadata from the cheapest available source: the
        // in-memory cache, the REST catalog's inline `metadata`, the disk catalog
        // cache, then a fresh S3 GET. Extracted into `resolve_table_metadata` so the
        // resolution order — in particular that an inline `loadTable` copy
        // short-circuits the disk/S3 fetch and its `r2rml.read_metadata` span — is
        // unit-testable against a storage stub. The inline metadata is moved out of
        // `load_response` (never cloned — it replaces an S3 GET) and is `None` for
        // Direct mode and cache-reconstructed responses (per-query pin / cross-query
        // cache), which is precisely why the disk/S3 fallback in the helper must stay
        // intact. It seeds BOTH cache layers — the disk write is what lets the pointer
        // rung above serve the NEXT process with zero REST (see the fn doc).
        let inline_metadata = load_response.metadata.take();
        // A catalog-mode table this query already pinned keeps the content the
        // pin recorded (one snapshot per query).
        if known_key.is_none() {
            known_key = self
                .state()
                .session
                .pinned_metadata_key(&lt_key)
                .filter(|pin| pin.location() == load_response.metadata_location);
        }
        let (metadata, metadata_key) = resolve_table_metadata(
            self.fluree.r2rml_cache(),
            storage.as_ref(),
            &load_response.metadata_location,
            known_key.as_ref(),
            inline_metadata,
            &disk,
            plan.scope(),
        )
        .await?;
        let pinned = self
            .state()
            .session
            .pin_metadata_location(lt_key.clone(), metadata_key.clone());
        if direct_resolved {
            if let Some(table_location) = &direct_location {
                self.fluree
                    .r2rml_cache()
                    .put_direct_metadata_location(
                        plan.scope(),
                        table_location,
                        metadata_key.clone(),
                    )
                    .await;
            }
        }
        // Persist the credential-free pointer so the NEXT process resolves this
        // table's `metadata_location` without a loadTable GET. `snapshot_ms` feeds
        // the as_of_t rider (grep r2rml-as-of-t). The eager `storage` is already
        // built (a pointer/metadata miss forced the GET), so it wraps in `ready`.
        disk.put_metadata_location(
            &xq_key,
            &metadata_key,
            metadata
                .current_snapshot()
                .map(|s| s.timestamp_ms)
                .unwrap_or(0),
        );
        // Another scan of this table pinned first, with other content (a
        // path-based table rewritten between the two reads): read what it
        // pinned, so the query reads one content. The caches above keep this
        // read, the newer one, for later queries.
        let (metadata, metadata_key) = if pinned == metadata_key {
            (metadata, metadata_key)
        } else {
            resolve_table_metadata(
                self.fluree.r2rml_cache(),
                storage.as_ref(),
                pinned.location(),
                Some(&pinned),
                None,
                &disk,
                plan.scope(),
            )
            .await?
        };
        // Relocated local table: remap manifest file references (no-op for
        // REST/S3 and locally-written tables) BEFORE the ready-wrap.
        let storage = remap_local_storage(storage, &metadata, direct_location.as_deref());
        Ok(TableContext {
            storage: Arc::new(LazyS3Storage::ready(storage)),
            metadata,
            metadata_key,
            scope: plan.scope().clone(),
        })
    }

    /// Inner implementation of [`R2rmlTableProvider::scan_table`], split out so the
    /// trait method can wrap the setup in an `r2rml.scan_table` timing span via
    /// `.instrument()` (the codebase's established pattern for timing an async body
    /// without holding a span guard across an `.await`). The shared `loadTable`
    /// resolution (and its per-query snapshot pin) lives in
    /// [`Self::load_table_context`]; this adds the scan-only concerns — the
    /// scan-start log and the Parquet disk cache — and the streaming scan plan.
    #[allow(clippy::too_many_arguments)]
    async fn scan_table_inner(
        &self,
        graph_source_id: &str,
        table_name: &str,
        projection: &[String],
        filters: &[ScanFilter],
        topk: Option<&ScanTopK>,
        _as_of_t: Option<i64>,
        order: ScanOrder,
        memory: &QueryCancellation,
    ) -> QueryResult<ColumnBatchStream> {
        // GREP: r2rml-as-of-t — `_as_of_t` is a Fluree `t`, which names no Iceberg
        // state; it is ignored. A time-pinned read arrives as this query's
        // `SourceTime` pin instead, and `select_snapshot` resolves it for BOTH this
        // scan and `table_row_count_inner`, so a COUNT and a scan in one query
        // read the same snapshot.
        #[cfg(feature = "http")]
        if let Some(api) = self.api_source(graph_source_id).await? {
            return Err(api.no_scan());
        }
        #[cfg(feature = "sql")]
        if let Some(sql) = self.sql_source(graph_source_id).await? {
            self.refuse_pin_on_sql_source(graph_source_id)?;
            let mapping = self.compiled_mapping(graph_source_id, None).await?;
            return sql
                .scan(
                    &self.state().session,
                    &mapping,
                    table_name,
                    projection,
                    filters,
                )
                .await;
        }
        // `filters` are applied where the reader can state them exactly, and
        // `topk` narrows the read where the table's statistics order the
        // column; the operator above enforces both. `order` is kept.
        #[cfg(feature = "delta")]
        if let Some(delta) = self.delta_source(graph_source_id).await? {
            return delta
                .scan(
                    self.fluree,
                    &self.state().session,
                    table_name,
                    projection,
                    filters,
                    topk,
                    order,
                    self.source_time(graph_source_id),
                )
                .await;
        }
        // An `rr:sqlQuery` logical table scans its FROM table, narrowed by its
        // WHERE. From here on `table_name` is the real table, so the snapshot
        // pin, the caches and the build watermark are keyed by it: two maps
        // over one table read one snapshot.
        let logical = self.logical_scan(graph_source_id, table_name).await?;
        let table_name = logical.table.as_str();
        info!(
            graph_source_id = %graph_source_id,
            table_name = %table_name,
            projection = ?projection,
            filtered = logical.is_filtered(),
            "Starting Iceberg table scan"
        );

        // Resolve the pinned table context (S3 storage + the snapshot-pinned
        // metadata) shared with the COUNT(*) manifest shortcut, so a count and a
        // scan in one query read the same pinned Iceberg snapshot.
        let TableContext {
            storage,
            metadata,
            metadata_key,
            scope,
        } = self.load_table_context(graph_source_id, table_name).await?;

        // The snapshot this query reads: the source's time pin, else current.
        let selected = self.select_snapshot(graph_source_id, table_name, &metadata)?;
        let snapshot = selected.map(|s| s.snapshot);

        // Capture this table's pinned snapshot into the build watermark (DEC-003).
        // The single caller of `load_table_context` records here (first-writer-wins),
        // avoiding the multiple resolution paths inside it; the ids come straight off
        // the already-parsed metadata (no extra I/O). Harmless for ordinary queries —
        // `build_watermark` only reads it during a materialize build.
        self.state().session.record_snapshot(
            super::catalog_session::IcebergCatalogSession::snapshot_key(
                graph_source_id,
                table_name,
            ),
            fluree_db_query::r2rml::TableWatermark {
                metadata_location: metadata_key.location().to_string(),
                snapshot_id: snapshot.map(|s| s.snapshot_id),
                sequence_number: snapshot.map(|s| s.sequence_number),
            },
        );

        // A table that has never committed has no files to read. Its map's
        // row filter still has to type against the table, as registration
        // and the validate dry-run checked it: an empty table is no reason to
        // accept a filter that every later read would refuse.
        let Some(selected) = selected else {
            if let Some(schema) = metadata.current_schema() {
                logical.row_filter(schema).map_err(|e| {
                    QueryError::InvalidQuery(format!("Graph source '{graph_source_id}': {e}"))
                })?;
            }
            info!("Table has no snapshots - returning empty result");
            return Ok(empty_batch_stream());
        };
        let snapshot = selected.snapshot;
        // The scan-files caches describe one snapshot's live file set, so a
        // historical pin gets its own key and warms like the current snapshot.
        let cache_key = snapshot_cache_key(&metadata_key, selected);

        // Shared on-disk cache for data files (one global byte budget, deduped per
        // directory). Threaded into the Parquet readers, which apply a
        // whole-file-vs-range policy per file based on how much each query reads.
        // Scan-only: the COUNT shortcut reads no data files, so it never builds it.
        let cache_dir = self.fluree.binary_store_cache_dir();
        let disk_cache = fluree_db_iceberg::DiskArtifactCache::for_dir(&cache_dir);
        // The table the files belong to: the readers' caches keep a file whose
        // name is not unique only under it (`fluree_db_iceberg::TableFileKey`).
        let table_uuid: Option<Arc<str>> = metadata.table_uuid.as_deref().map(Arc::from);

        let cache = self.fluree.r2rml_cache();

        // The schema at the snapshot being read (current for an unpinned read),
        // under current column names.
        let schema = metadata
            .read_schema_for_snapshot(snapshot)
            .ok_or_else(|| QueryError::Internal("Table has no current schema".to_string()))?;
        let schema = schema.as_ref();

        info!(
            format_version = metadata.format_version,
            schema_id = schema.schema_id,
            field_count = schema.fields.len(),
            "Parsed table metadata"
        );

        // The map's row filter, typed against the schema of the snapshot being
        // read. A column or literal it cannot decide exactly is refused, never
        // skipped: unlike a pushed query FILTER, nothing re-checks these rows.
        let row_filter = logical.row_filter(schema).map_err(|e| {
            QueryError::InvalidQuery(format!("Graph source '{graph_source_id}': {e}"))
        })?;

        // Resolve column names to field IDs for projection
        let mut projected_field_ids: Vec<i32> = if projection.is_empty() {
            schema
                .fields
                .iter()
                .filter(|f| !f.is_nested())
                .map(|f| f.id)
                .collect()
        } else {
            projection
                .iter()
                .filter_map(|col_name| schema.field_by_name(col_name).map(|f| f.id))
                .collect()
        };

        if projected_field_ids.is_empty() && !projection.is_empty() {
            return Err(QueryError::InvalidQuery(format!(
                "None of the projected columns {:?} exist in table schema. Available: {:?}",
                projection,
                schema.field_names()
            )));
        }
        // A mapped column the table lacks (one dropped after the source was
        // mapped) maps to no triples. A live read degrades as it would for a
        // NULL rather than failing every query of the source; registration and
        // materialization refuse it instead. Said once per column per process.
        for column in projection {
            if !table_has_column(&metadata, schema, column) {
                warn_missing_column_once(graph_source_id, table_name, column, schema);
            }
        }
        // The reader enforces the row filter on decoded columns, so it decodes
        // every column the filter tests, whether or not a term map reads it.
        if let Some(filter) = &row_filter {
            for id in filter.field_ids() {
                if !projected_field_ids.contains(&id) {
                    projected_field_ids.push(id);
                }
            }
        }

        // Build an Iceberg pushdown predicate for file pruning. Filters resolve
        // to fields by name; unknown fields are skipped (conservative).
        let filter_expr = build_iceberg_filter(filters, schema);
        let mut scan_config = ScanConfig::new().with_projection(projected_field_ids.clone());
        if let Some(filter) = filter_expr {
            scan_config = scan_config.with_filter(filter);
        }
        let planner = SendScanPlanner::new(storage.as_ref(), &metadata, scan_config);

        // A snapshot's live file list never changes, so it is read from the
        // manifests once and kept, and every scan of the snapshot plans from it
        // (see `plan_from_kept_files`).
        let plan = self
            .plan_from_kept_files(
                &planner,
                snapshot,
                &scope,
                &cache_key,
                metadata_key.location(),
            )
            .await?;
        let ScanPlan {
            tasks,
            files_selected,
            files_pruned,
            estimated_row_count,
            ..
        } = plan;

        let (tasks, files_selected, files_pruned) = match &row_filter {
            None => (tasks, files_selected, files_pruned),
            Some(filter) => {
                let tasks = narrow_to_row_filter(tasks, filter, schema);
                let pruned = files_selected - tasks.len();
                (tasks, files_selected - pruned, files_pruned + pruned)
            }
        };

        info!(
            files_selected,
            files_pruned,
            estimated_rows = estimated_row_count,
            "Scan plan created"
        );

        if tasks.is_empty() {
            info!("Scan plan has no files - returning empty result");
            return Ok(empty_batch_stream());
        }

        // Read data files with bounded parallelism, streaming each file's batches
        // to the consumer in a fixed order (`read_files_in_order`: an unordered
        // query answers the same rows in the same order every time, so LIMIT /
        // OFFSET pages partition its answer). Concurrency is capped (see
        // `iceberg_scan_concurrency`) so only O(concurrency) file decodes are
        // resident — the consumer (R2rmlScanOperator) materializes and aggregates
        // incrementally instead of the whole table being collected here.
        let footers = cache.parquet_footers();

        // PR-5 / item 8 scan-side top-k. When a resolvable single-column directive
        // is present, read files best-first (DESC by `upper_bound`, ASC by
        // `lower_bound`) with a running k-th bound and stop once no unread file can
        // beat it — streaming a strict SUPERSET of the top-k (the `SortOperator`
        // above is authoritative). ASC is admitted only for a required column. The
        // pruned subset MUST bypass the operator's scan cache (handled by its
        // `cacheable` guard gaining `&& topk.is_none()`); the disk *artifact* cache
        // is keyed by file path+size with whole-file entries, so a pruned subset
        // never poisons it. Falls through to the parallel path if the sort column
        // is unresolvable. Sequential reads are bounded by `TOPK_SEQUENTIAL_CAP`:
        // if the prune is ineffective (adversarial layout / all files tie at the
        // bound / a heap that can't fill), the remaining files are handed to the
        // normal parallel reader so the topk path can never be slower than it.
        if let Some(tk) = topk {
            // Item 8 (F-AUD-6): ASC top-k is SOUND ONLY for a REQUIRED (non-nullable)
            // column — SPARQL orders unbound values FIRST under ASC, so a nullable
            // column could hold an unread NULL row that belongs ahead of the top-k.
            // DESC is sound for any column (unbound sorts last). A declined directive
            // simply falls through to the normal parallel scan below (ignoring a
            // top-k is always correct — the `SortOperator` above is authoritative).
            // The bounds must sort as the terms do: a string column's "9" bound
            // sits above its "100", an integer column's 10 above its 9.
            // The bound counts only rows that yield a solution: a row with a
            // NULL in a column the solution needs is dropped after the scan.
            // A required column this table lacks declines the directive.
            let required_ids: Option<Vec<i32>> = tk
                .required_columns
                .iter()
                .map(|name| schema.field_by_name(name).map(|f| f.id))
                .collect();
            let admitted = schema
                .field_by_name(&tk.sort_column)
                .filter(|field| !tk.ascending || field.required)
                .filter(|field| bound_order(field.type_string()) == Some(tk.order))
                .zip(required_ids);
            if let Some((field, required_ids)) = admitted {
                let sort_field_id = field.id;
                let sort_type = field.type_string().map(str::to_string);
                let order = plan_topk_read(
                    tasks.iter().map(|t| &t.data_file),
                    sort_field_id,
                    sort_type.as_deref(),
                    tk.ascending,
                );

                let mut bound = TopKBound::new(tk.k, tk.ascending);
                // Read before the stream starts: charged as each file is read,
                // released as the stream hands its batches on.
                let mut collected = DecodedFiles::new(memory);
                let mut tail: Vec<FileScanTask> = Vec::new();
                let mut reads = 0usize;
                for pos in 0..order.len() {
                    if pos >= TOPK_SEQUENTIAL_CAP {
                        // Prune ineffective after the cap — finish in parallel so
                        // the topk path is never slower than the full parallel scan.
                        tail = order[pos..]
                            .iter()
                            .map(|(orig, _)| tasks[*orig].clone())
                            .collect();
                        break;
                    }
                    let (orig, _) = order[pos];
                    let read_span = tracing::debug_span!(
                        "iceberg.parquet_read",
                        path = %tasks[orig].data_file.file_path,
                        file_size = tasks[orig].data_file.file_size_in_bytes,
                    );
                    let batches = SendParquetReader::with_caches(
                        storage.as_ref(),
                        footers.as_ref(),
                        &disk_cache,
                        &cache_dir,
                        &scope,
                    )
                    .in_table(table_uuid.as_deref())
                    .read_task(&tasks[orig])
                    .instrument(read_span)
                    .await
                    .map_err(|e| {
                        storage_query_error(
                            &format!(
                                "Failed to read Parquet file '{}'",
                                tasks[orig].data_file.file_path
                            ),
                            e,
                        )
                    })?;
                    // SOUNDNESS INVARIANT: the heap is fed the sort values of the
                    // rows this scan EMITS that yield a result row, which must be
                    // exactly the QUALIFYING result rows, one per solution. Rows
                    // with a NULL in a `required_columns` column mint no solution
                    // and are not fed. The directive is declined upstream
                    // whenever a row could still be dropped otherwise (a residual
                    // filter, a join with the child on a shared variable, any
                    // pushed filter, which this reader may apply only partly, or
                    // a star member no column decides), and where the map's rows
                    // can repeat a solution, which deduplication emits once.
                    // Feeding those rows would ride the k-th bound too high and
                    // prune files whose qualifying rows belong in the true top-k.
                    for b in &batches {
                        bound.observe_all(batch_sort_values_where(b, sort_field_id, &required_ids));
                    }
                    collected.push(batches);
                    reads += 1;
                    // These reads all finish before the stream is returned, so
                    // no operator checkpoint sees them: a query cancelled or
                    // past its budget stops reading here, and the files read
                    // so far drop with `collected`, returning their charge.
                    fluree_db_query::context::checkpoint_handle(memory)?;
                    // Stop iff the heap is full and the NEXT (best-remaining) file's
                    // bound is strictly WORSE than the k-th (below it for DESC, above
                    // it for ASC; over-keep on ties; a no-bound next → never stops).
                    // See `TopKBound::can_stop`.
                    if let Some((_, next_bound)) = order.get(pos + 1) {
                        if bound.can_stop(next_bound.as_ref()) {
                            break;
                        }
                    }
                }

                // Report the topk file selection through the SAME span the bench
                // harness sums (`iceberg.scan_plan`) — the planner's span does not
                // fire on this path, so without this the `files_selected` /
                // `files_pruned` counters would read 0. `files_selected` is the
                // files actually read (the sequential prefix plus any parallel
                // tail); the rest were provably unable to beat the k-th bound.
                let files_selected = reads + tail.len();
                let files_pruned = order.len().saturating_sub(files_selected);
                tracing::debug_span!(
                    "iceberg.scan_plan",
                    files_selected = files_selected as u64,
                    files_pruned = files_pruned as u64,
                )
                .in_scope(|| {});
                debug!(
                    files_selected,
                    files_pruned,
                    total_files = order.len(),
                    k = tk.k,
                    "scan-side top-k prune"
                );
                let prefix = futures::stream::iter(collected);
                if tail.is_empty() {
                    return Ok(Box::pin(prefix));
                }
                // Parallel fallback tail (same bounded-parallel read as the normal
                // path, still in best-first order). The bound still holds; we just
                // stop paying sequentiality.
                let concurrency = iceberg_scan_concurrency(tail.len());
                let tail_stream = read_files_in_order(
                    tail,
                    EmitOrder::AsListed,
                    concurrency,
                    memory.clone(),
                    move |task| {
                        let storage = Arc::clone(&storage);
                        let footers = Arc::clone(&footers);
                        let disk_cache = Arc::clone(&disk_cache);
                        let cache_dir = cache_dir.clone();
                        let scope = scope.clone();
                        let table_uuid = table_uuid.clone();
                        let read_span = tracing::debug_span!(
                            "iceberg.parquet_read",
                            path = %task.data_file.file_path,
                            file_size = task.data_file.file_size_in_bytes,
                        );
                        async move {
                            let reader = SendParquetReader::with_caches(
                                storage.as_ref(),
                                footers.as_ref(),
                                &disk_cache,
                                &cache_dir,
                                &scope,
                            )
                            .in_table(table_uuid.as_deref());
                            reader
                                .read_task(&task)
                                .instrument(read_span)
                                .await
                                .map_err(|e| {
                                    storage_query_error(
                                        &format!(
                                            "Failed to read Parquet file '{}'",
                                            task.data_file.file_path
                                        ),
                                        e,
                                    )
                                })
                        }
                    },
                );
                return Ok(Box::pin(prefix.chain(tail_stream)));
            }
        }

        let concurrency = iceberg_scan_concurrency(tasks.len());
        // T2.3: split the vCPU budget between the file-level fan-out and per-file
        // row-group parallelism. A single-file table (file concurrency 1) grants
        // all cores to its row groups; a many-file scan (file concurrency already
        // ≈ cores) grants 1 — no oversubscription. Deterministic integer division.
        let rowgroup_concurrency = (std::thread::available_parallelism()
            .map(std::num::NonZeroUsize::get)
            .unwrap_or(4)
            / concurrency)
            .max(1);
        debug!(
            files = tasks.len(),
            concurrency, rowgroup_concurrency, "streaming Parquet files (bounded parallel)"
        );

        Ok(read_files_in_order(
            tasks,
            EmitOrder::for_query(order),
            concurrency,
            memory.clone(),
            move |task| {
                let storage = Arc::clone(&storage);
                let footers = Arc::clone(&footers);
                let disk_cache = Arc::clone(&disk_cache);
                let cache_dir = cache_dir.clone();
                let scope = scope.clone();
                let table_uuid = table_uuid.clone();
                // Create the per-file span HERE, before the read is spawned, so it is
                // parented under the consumer's current span: `tokio::spawn` does
                // NOT propagate the current span into the spawned task, but a span
                // records its parent at creation time. Instrumenting the read
                // future inside the task then times the actual read+decode while
                // keeping the correct parent (and gives each concurrent read a
                // distinct span).
                let read_span = tracing::debug_span!(
                    "iceberg.parquet_read",
                    path = %task.data_file.file_path,
                    file_size = task.data_file.file_size_in_bytes,
                );
                async move {
                    let reader = SendParquetReader::with_caches(
                        storage.as_ref(),
                        footers.as_ref(),
                        &disk_cache,
                        &cache_dir,
                        &scope,
                    )
                    .in_table(table_uuid.as_deref())
                    .with_rowgroup_concurrency(rowgroup_concurrency);
                    reader
                        .read_task(&task)
                        .instrument(read_span)
                        .await
                        .map_err(|e| {
                            storage_query_error(
                                &format!(
                                    "Failed to read Parquet file '{}'",
                                    task.data_file.file_path
                                ),
                                e,
                            )
                        })
                }
            },
        ))
    }
}

/// Narrow a planned scan to a triples map's row filter: drop each file whose
/// statistics prove no row passes, and make the reader enforce the filter on
/// every row of the rest.
///
/// Applied to whatever the planning arms produced, the scan-files cache hits
/// included, so a filtered map keeps the cached file list (the filter is fixed
/// per map; re-planning from manifests on every query would cost a manifest
/// read for no change in the answer).
pub(crate) fn narrow_to_row_filter(
    tasks: Vec<FileScanTask>,
    filter: &fluree_db_iceberg::scan::ExactRowFilter,
    schema: &fluree_db_iceberg::metadata::Schema,
) -> Vec<FileScanTask> {
    let expr = filter.pruning_expression();
    tasks
        .into_iter()
        .filter(|task| {
            expr.as_ref().is_none_or(|expr| {
                fluree_db_iceberg::scan::can_contain_file(expr, &task.data_file, schema)
            })
        })
        .map(|task| task.with_exact_filter(Some(filter.clone())))
        .collect()
}

/// An empty [`ColumnBatchStream`], used when a scan plan selects no files.
fn empty_batch_stream() -> ColumnBatchStream {
    Box::pin(futures::stream::empty())
}

/// The order a scan emits its data files in.
///
/// `AsListed` and `SmallestFirst` are total orders over one snapshot's plan, so
/// two executions of one query emit the same rows in the same order whatever
/// order the reads finish in: a client paging an unordered answer with
/// LIMIT/OFFSET neither skips nor repeats a row. `Completion` is for a query
/// with no slice, which cannot observe the order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EmitOrder {
    /// The order the caller lists the files in: the planner's (commit
    /// sequence, then path), which a resumable materialize read depends on, or
    /// the top-k read's best-first order.
    AsListed,
    /// Smallest data file first (the manifest's `file_size_in_bytes`), ties in
    /// listed order: a deterministic query scan. The file at the head of the
    /// read window is the cheapest to read, so a LIMIT is answered from small
    /// files and a large file never holds back the files behind it for long.
    SmallestFirst,
    /// Each file as its read finishes. Varies from run to run with I/O timing;
    /// only for a query with no LIMIT or OFFSET (`ScanOrder::Any`).
    Completion,
}

impl EmitOrder {
    /// The order a query scan emits in for the `ScanOrder` the query owes it.
    pub(crate) fn for_query(order: ScanOrder) -> Self {
        match order {
            ScanOrder::Deterministic => Self::SmallestFirst,
            ScanOrder::Any => Self::Completion,
        }
    }
}

/// Read a scan's data files with up to `concurrency` reads in flight, and emit
/// each file's batches in `order`.
///
/// Every Iceberg scan that emits rows reads its files through here. In a fixed
/// order (`AsListed`, `SmallestFirst`), a read that finishes ahead of the
/// earliest pending one holds its slot until that one is emitted (head-of-line
/// blocking), so resident decodes stay bounded by `concurrency` either way.
///
/// `read` builds one file's read; it runs on its own task, so up to
/// `concurrency` reads progress in parallel while the consumer drains them.
/// Each read's task is held by an `AbortOnDropHandle`, so dropping the stream
/// aborts the reads in flight: a scan dropped early (its LIMIT is met, or the
/// query is cancelled) leaves no read running to the end of its file.
///
/// A file decoded ahead of the consumer is the query's memory: each read
/// charges its batches to `memory` when it finishes decoding them, and the
/// stream releases each batch's share as it hands the batch on (see
/// [`DecodedFiles`]), so the query's budget sees up to `concurrency` whole
/// decoded files waiting for the consumer, and only those.
pub(crate) fn read_files_in_order<R, Fut>(
    mut tasks: Vec<FileScanTask>,
    order: EmitOrder,
    concurrency: usize,
    memory: QueryCancellation,
    read: R,
) -> ColumnBatchStream
where
    R: Fn(FileScanTask) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = QueryResult<Vec<ColumnBatch>>> + Send + 'static,
{
    match order {
        EmitOrder::AsListed | EmitOrder::Completion => {}
        // Stable: equal sizes keep the listed order.
        EmitOrder::SmallestFirst => tasks.sort_by_key(|t| t.data_file.file_size_in_bytes),
    }
    // Each file's read is built here, when the window admits the file (so its
    // span is parented under the consumer's), and spawned on its first poll;
    // both combinators below poll every admitted file, so the reads behind the
    // earliest one run meanwhile. This is the shape the scan had before it
    // took an order. (Spawning eagerly as the stream is pulled raised peak RSS
    // under glibc malloc on a decode-bound COUNT.) The mutex only makes the
    // pending read `Sync`, as the stream must be; it is never contended.
    let reads = futures::stream::iter(tasks).map(move |task| {
        let read = read(task);
        let memory = memory.clone();
        // Charged in the read's task as soon as the file is decoded, so a
        // decode waiting on a slow consumer is never uncharged.
        let read = std::sync::Mutex::new(async move {
            let mut file = DecodedFiles::new(&memory);
            file.push(read.await?);
            Ok::<_, QueryError>(file)
        });
        async move {
            let read = read
                .into_inner()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            AbortOnDropHandle::new(tokio::spawn(read))
                .await
                .map_err(|e| QueryError::Internal(format!("Parquet read worker failed: {e}")))?
        }
    });
    let concurrency = concurrency.max(1);
    let files: std::pin::Pin<
        Box<dyn futures::Stream<Item = QueryResult<DecodedFiles>> + Send + Sync>,
    > = match order {
        EmitOrder::AsListed | EmitOrder::SmallestFirst => Box::pin(reads.buffered(concurrency)),
        EmitOrder::Completion => Box::pin(reads.buffer_unordered(concurrency)),
    };
    // One file's batches become individual `Result<ColumnBatch>` items; a read
    // error becomes one error item.
    Box::pin(files.flat_map(|res: QueryResult<DecodedFiles>| {
        futures::stream::iter(res.unwrap_or_else(DecodedFiles::failed))
    }))
}

/// Decoded batches a scan holds before its stream hands them on, charged to
/// the query's memory budget: recorded when a file's batches are pushed,
/// released one batch's share at a time as they are yielded, and whatever is
/// left when dropped (the scan stopped early). Yields the batches in the
/// order pushed, as `Ok` items, or the one read error it was built from.
pub(crate) struct DecodedFiles {
    batches: std::collections::VecDeque<(ColumnBatch, usize)>,
    error: Option<QueryError>,
    charge: fluree_db_core::MemoryCharge,
    /// Whether the handle accounts at all: sizing a batch walks its string
    /// columns, which a disabled handle never needs.
    sized: bool,
}

impl DecodedFiles {
    pub(crate) fn new(memory: &QueryCancellation) -> Self {
        Self {
            batches: std::collections::VecDeque::new(),
            error: None,
            charge: fluree_db_core::MemoryCharge::new(memory),
            sized: memory.is_enabled(),
        }
    }

    /// The stream item for a read that failed.
    fn failed(error: QueryError) -> Self {
        let mut files = Self::new(&QueryCancellation::disabled());
        files.error = Some(error);
        files
    }

    /// Hold one file's batches, charging their decoded size.
    pub(crate) fn push(&mut self, batches: Vec<ColumnBatch>) {
        let mut total = 0usize;
        for batch in batches {
            let bytes = if self.sized { batch.byte_size() } else { 0 };
            total = total.saturating_add(bytes);
            self.batches.push_back((batch, bytes));
        }
        self.charge.record(total);
    }
}

impl Iterator for DecodedFiles {
    type Item = QueryResult<ColumnBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(error) = self.error.take() {
            return Some(Err(error));
        }
        let (batch, bytes) = self.batches.pop_front()?;
        self.charge.release(bytes);
        Some(Ok(batch))
    }
}

/// Decide whether a pinned snapshot's manifest `record_count` sum is a sound
/// answer to a bare `COUNT(*)`, and if so return it. Pure over the manifest read
/// result (no I/O), so the soundness gates are unit-tested directly against
/// hand-built [`fluree_db_iceberg::DataFile`]s.
///
/// Returns `Some(n)` only when both hold:
/// 1. the snapshot has **no delete manifests** — a merge-on-read position/equality
///    delete would make the `record_count` sum an over-count; and
/// 2. **every** `non_null_col` is provably zero-null from the manifest stats.
///    `aggregate_column_stats`' coverage gate makes `null_count` `Some(0)` only
///    when EVERY data file reported a null count for the column and they sum to
///    zero; an absent or partially-covered stat is `None` (unknown) and a positive
///    count is `Some(n>0)` — both decline. An unknown null count is **never**
///    treated as zero. A column absent from the schema is likewise unproven.
/// 3. the per-file `record_count`s are well-formed — a negative per-file count,
///    or a sum that would overflow `u64` (both only possible in a corrupt
///    manifest), declines rather than serving a wrapped/bogus "exact" count.
///
/// An empty `non_null_cols` is a constant-subject mapping (a row is produced for
/// every table row), so the count is sound with no null proof required.
fn sound_manifest_row_count(
    schema: &fluree_db_iceberg::metadata::Schema,
    data_files: &[fluree_db_iceberg::DataFile],
    has_delete_manifests: bool,
    non_null_cols: &[String],
) -> Option<u64> {
    if has_delete_manifests {
        return None;
    }
    let agg = aggregate_column_stats(data_files, schema);
    for col in non_null_cols {
        let field = schema.field_by_name(col)?;
        match agg.columns.get(&field.id).and_then(|c| c.null_count) {
            Some(0) => {}
            _ => return None,
        }
    }
    // `record_count` is non-negative in real Iceberg metadata; a corrupt manifest
    // must decline rather than feed a bogus "exact" count. Re-summed here with
    // per-file checked u64 arithmetic instead of trusting `agg.row_count`, whose
    // plain i64 sum saturates on corrupt input and cannot distinguish a per-file
    // negative from a smaller valid total: a negative per-file count, or a sum
    // that would overflow `u64`, declines.
    let mut total: u64 = 0;
    for df in data_files {
        total = total.checked_add(u64::try_from(df.record_count).ok()?)?;
    }
    Some(total)
}

/// The table metadata a catalog `loadTable` named, for a reader outside the query
/// path (the `/info` row counts): the inline copy (a REST catalog's), else the
/// in-memory and disk caches the query path fills, and only on a full miss an S3
/// read, through storage built with the source's own §2 decision and seeding both
/// caches as a query would. AWS Glue and S3 Tables return no inline copy, so this
/// is how they are counted at all. The caches answer without a read only for a
/// location whose name identifies its content ([`MetadataKey::by_name`]); any
/// other is read, as a query reads it.
pub(crate) async fn catalog_table_metadata(
    fluree: &crate::Fluree,
    cfg: &IcebergGsConfig,
    load: &mut LoadTableResponse,
) -> QueryResult<Arc<TableMetadata>> {
    if let Some(inline) = load.metadata.take() {
        return Ok(Arc::new(inline));
    }
    // The decision (policy, scheme, a Google identity's proof) before any
    // cache: a cached copy is served only under the identity that read it.
    let plan = plan_for(fluree, cfg, &load.metadata_location).await?;
    let scope = plan.scope();
    let cache = fluree.r2rml_cache();
    let disk = super::disk_catalog_cache::DiskCatalogCache::for_dir(
        &super::disk_catalog_cache::catalog_cache_dir(&fluree.binary_store_cache_dir()),
    );
    if let Some(key) = MetadataKey::by_name(&load.metadata_location) {
        if let Some(cached) = cached_metadata(cache, &disk, scope, &key).await {
            return Ok(cached);
        }
    }
    let storage = fresh_storage(&plan, &CatalogGrant::from_load(load, None)).await?;
    let (metadata, _) = resolve_table_metadata(
        cache,
        storage.as_ref(),
        &load.metadata_location,
        None,
        None,
        &disk,
        scope,
    )
    .await?;
    Ok(metadata)
}

/// The storage plan a reader outside the query path (the `/info` row counts)
/// reads a catalog-loaded table's files under: the source's own decision for
/// its metadata location, under the instance's identity context, as
/// [`catalog_table_metadata`] makes it. Its scope keys every cache that reader
/// consults; a Google identity is proven here (its token is cached
/// process-wide, so a warm plan makes no remote call).
pub(crate) async fn catalog_read_plan(
    fluree: &crate::Fluree,
    cfg: &IcebergGsConfig,
    load: &LoadTableResponse,
) -> QueryResult<StoragePlan> {
    plan_for(fluree, cfg, &load.metadata_location).await
}

/// The store `plan` decided, built from what the catalog granted.
pub(crate) async fn catalog_read_storage(
    plan: &StoragePlan,
    grant: &CatalogGrant,
) -> QueryResult<Arc<IcebergStorageBackend>> {
    fresh_storage(plan, grant).await
}

/// The totals a snapshot's manifest list states ([`ManifestListTotals`]), for
/// a reader that needs a table's size when its snapshot summary leaves the
/// totals out: virtual `/info` and the Schema-tier preview.
///
/// Served from `cache` when it holds them, keyed by the manifest-list
/// location under `scope`, the identity the caller's storage plan reads with:
/// a total read under one identity is never served to another. A manifest list
/// never changes once written, so a hit is always current. Otherwise
/// `open_storage` builds the storage for one read of the list (never a
/// manifest) and the result is cached for the next caller under the same
/// scope. `None` when the snapshot has no manifest list (v1) or the storage or
/// read fails. A failure is logged at debug and caches nothing.
///
/// [`ManifestListTotals`]: fluree_db_iceberg::ManifestListTotals
pub(crate) async fn cached_manifest_list_totals<S, E, F, Fut>(
    cache: Option<&R2rmlCache>,
    scope: &StorageScope,
    table: &str,
    snapshot: &fluree_db_iceberg::metadata::Snapshot,
    open_storage: F,
) -> Option<fluree_db_iceberg::ManifestListTotals>
where
    S: SendIcebergStorage + ?Sized,
    E: std::fmt::Display,
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = std::result::Result<Arc<S>, E>>,
{
    if let Some(hit) = cached_manifest_list_totals_hit(cache, scope, snapshot) {
        return Some(hit);
    }
    read_manifest_list_totals(cache, scope, table, snapshot, open_storage).await
}

/// The cache half of [`cached_manifest_list_totals`]: the totals `cache`
/// holds for the snapshot's manifest list, with no I/O. A caller that bounds
/// only the read (virtual `/info`) looks here first and times only
/// [`read_manifest_list_totals`].
pub(crate) fn cached_manifest_list_totals_hit(
    cache: Option<&R2rmlCache>,
    scope: &StorageScope,
    snapshot: &fluree_db_iceberg::metadata::Snapshot,
) -> Option<fluree_db_iceberg::ManifestListTotals> {
    cache?.get_manifest_list_totals(scope, snapshot.manifest_list_location()?)
}

/// The read half of [`cached_manifest_list_totals`]: build the storage, read
/// the snapshot's manifest list once and cache the totals. Does not consult
/// the cache first.
pub(crate) async fn read_manifest_list_totals<S, E, F, Fut>(
    cache: Option<&R2rmlCache>,
    scope: &StorageScope,
    table: &str,
    snapshot: &fluree_db_iceberg::metadata::Snapshot,
    open_storage: F,
) -> Option<fluree_db_iceberg::ManifestListTotals>
where
    S: SendIcebergStorage + ?Sized,
    E: std::fmt::Display,
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = std::result::Result<Arc<S>, E>>,
{
    let list = snapshot.manifest_list_location()?;
    let storage = match open_storage().await {
        Ok(storage) => storage,
        Err(e) => {
            debug!(table, error = %e, "manifest-list totals: no storage to read the list");
            return None;
        }
    };
    match fluree_db_iceberg::stats::send_read_manifest_list_totals(storage.as_ref(), snapshot).await
    {
        Ok(totals) => {
            if let Some(cache) = cache {
                cache.put_manifest_list_totals(scope, list, totals);
            }
            Some(totals)
        }
        Err(e) => {
            debug!(table, manifest_list = list, error = %e, "manifest-list totals: list unreadable");
            None
        }
    }
}

/// The metadata the in-memory and disk caches hold for `key`, read under
/// `scope`, with no storage read. A disk hit is promoted into memory.
async fn cached_metadata(
    cache: &R2rmlCache,
    disk: &super::disk_catalog_cache::DiskCatalogCache,
    scope: &StorageScope,
    key: &MetadataKey,
) -> Option<Arc<TableMetadata>> {
    if let Some(m) = cache.get_metadata(scope, key).await {
        return Some(m);
    }
    let m = disk.get_metadata(scope, key)?;
    cache.put_metadata(scope, key, Arc::clone(&m)).await;
    Some(m)
}

/// Resolve a table's [`TableMetadata`] at `metadata_location`, and the
/// [`MetadataKey`] every cache of its layers is keyed by, from the cheapest
/// available source.
///
/// Order, cheapest first:
/// 1. the in-memory moka cache (`cache`), under the key known without a read:
///    `known` (what a pointer or this query's pin recorded the location held),
///    else the location itself when its name is unique;
/// 2. `inline_metadata` — the parsed `metadata` a real REST `loadTable` already
///    handed us in `LoadTableResponse` (populated in `catalog/rest.rs`). It is
///    `None` for Direct mode and for cache-reconstructed responses (per-query pin
///    / cross-query cache), which carry only a metadata location;
/// 3. the persistent disk catalog cache (`disk`), under the same key as (1);
/// 4. a fresh S3 GET of the metadata JSON, timed under the `r2rml.read_metadata`
///    span. A location whose name is not unique (a path-based table's
///    `v1.metadata.json`) and that no pointer recorded comes here every time:
///    the bytes read are what identify its content. The parse is still
///    skipped when that content is cached in memory.
///
/// The inline short-circuit is §1 of fluree/db#1500: a REST catalog that vends
/// metadata inline never re-fetches it from S3, and emits NO `r2rml.read_metadata`
/// span (that span must fire only on a real S3 read; the live gate asserts n=0 for
/// inline-vending REST catalogs).
///
/// The inline result seeds BOTH cache layers, and the disk write is LOAD-BEARING —
/// not bookkeeping. The pointer rung in `load_table_context` serves a cross-process
/// zero-REST resolve only when it finds BOTH a persisted `metadata_location` pointer
/// AND the metadata itself via `metadata_from_caches`, which reads the in-memory
/// cache then **this disk layer**. A fresh process has an empty in-memory cache, so
/// skipping the disk write here would starve the pointer rung for exactly the
/// catalogs that vend inline metadata (Snowflake Horizon / Polaris) — silently
/// converting their zero-REST first-ask back into a ~1–3 s `loadTable` GET, with the
/// regression visible only in the cache gate's `load_table.n` counter. Seeding from
/// the free inline copy is strictly better than the pre-§1 behaviour, where this
/// layer could only be populated by first paying an S3 GET.
async fn resolve_table_metadata<S: SendIcebergStorage>(
    cache: &R2rmlCache,
    storage: &S,
    metadata_location: &str,
    known: Option<&MetadataKey>,
    inline_metadata: Option<TableMetadata>,
    disk: &super::disk_catalog_cache::DiskCatalogCache,
    scope: &StorageScope,
) -> QueryResult<(Arc<TableMetadata>, MetadataKey)> {
    let named = known
        .filter(|k| k.location() == metadata_location)
        .cloned()
        .or_else(|| MetadataKey::by_name(metadata_location));
    if let Some(key) = &named {
        if let Some(cached) = cache.get_metadata(scope, key).await {
            debug!(metadata_location = %metadata_location, "Table metadata cache hit");
            return Ok((cached, key.clone()));
        }
    }

    if let Some(inline) = inline_metadata {
        debug!(
            metadata_location = %metadata_location,
            "Table metadata used inline from loadTable response (no S3 fetch)"
        );
        let key = MetadataKey::of_metadata(metadata_location, &inline);
        let metadata = Arc::new(inline);
        // Seed the disk layer too: this is what the next process's pointer rung
        // reads (see the fn doc). Keyed by the content, so the entry is
        // immutable and always current for that snapshot.
        disk.put_metadata(scope, &key, metadata.as_ref());
        cache.put_metadata(scope, &key, Arc::clone(&metadata)).await;
        return Ok((metadata, key));
    }

    debug!(metadata_location = %metadata_location, "Table metadata cache miss");

    // PR-8 slice 2: on the in-memory miss, try the persistent disk catalog cache
    // before hitting S3. The key identifies the content, so a hit is always
    // current for that snapshot. A cold process with a warm catalog dir serves
    // the parsed metadata from local disk (no S3 GET, no `r2rml.read_metadata`
    // span).
    if let Some(key) = &named {
        if let Some(cached) = disk.get_metadata(scope, key) {
            debug!(metadata_location = %metadata_location, "Table metadata disk-cache hit");
            cache.put_metadata(scope, key, Arc::clone(&cached)).await;
            return Ok((cached, key.clone()));
        }
    }

    // Measurement sub-span (PR-8 cold decomposition): isolate the metadata-JSON
    // S3 GET + parse — the `load_table_context` component between the loadTable
    // REST GET (`r2rml.load_table`) and the manifest read (`iceberg.scan_plan` /
    // `r2rml.count_manifest_read`). Allowlisted in `fluree-bench-virtual::spans`.
    let (metadata, key, parsed) = async {
        let metadata_bytes = storage
            .read(metadata_location)
            .await
            .map_err(|e| storage_query_error("Failed to read table metadata", e))?;
        let key = MetadataKey::of_bytes(metadata_location, &metadata_bytes);
        if let Some(cached) = cache.get_metadata(scope, &key).await {
            return Ok::<_, QueryError>((cached, key, false));
        }
        let parsed = TableMetadata::from_json(&metadata_bytes)
            .map_err(|e| QueryError::Internal(format!("Failed to parse table metadata: {e}")))?;
        Ok((Arc::new(parsed), key, true))
    }
    .instrument(tracing::debug_span!(
        "r2rml.read_metadata",
        metadata_location = %metadata_location,
    ))
    .await?;
    if !parsed {
        debug!(metadata_location = %metadata_location, "Table metadata read; its content was cached");
        return Ok((metadata, key));
    }
    disk.put_metadata(scope, &key, metadata.as_ref());
    cache.put_metadata(scope, &key, Arc::clone(&metadata)).await;

    info!(
        metadata_location = %metadata_location,
        format_version = metadata.format_version,
        "Loaded and cached table metadata"
    );

    Ok((metadata, key))
}

/// Infer the location remap for a RELOCATED local Direct table — one copied or
/// moved after being written, so its metadata/manifests reference the ORIGINAL
/// root. Both ends of the mapping are already known: the metadata's own
/// `location` (the old root — possibly an `s3://` URI, the copied-from-S3
/// case) and the configured `table_location` (where the table sits now). So
/// "copy the table directory, point at it" needs zero configuration. Identical
/// roots — the common locally-written case — leave the storage untouched, as
/// does any non-local backend.
fn remap_local_storage(
    storage: Arc<IcebergStorageBackend>,
    metadata: &TableMetadata,
    direct_location: Option<&str>,
) -> Arc<IcebergStorageBackend> {
    let Some(configured) = direct_location else {
        return storage;
    };
    if !matches!(storage.as_ref(), IcebergStorageBackend::File(_)) {
        return storage;
    }
    // `file:///x`, `file:/x`, and `/x` are the same local root spelled three
    // ways — never remap between spellings of one root.
    fn local_path(s: &str) -> &str {
        s.strip_prefix("file://")
            .or_else(|| s.strip_prefix("file:"))
            .unwrap_or(s)
    }
    let declared = metadata.location.trim_end_matches('/');
    let configured = configured.trim_end_matches('/');
    if local_path(declared) == local_path(configured) {
        return storage;
    }
    debug!(
        declared = %declared,
        configured = %configured,
        "local Direct table is relocated; remapping manifest file references"
    );
    Arc::new(IcebergStorageBackend::File(FileIcebergStorage::with_remap(
        declared, configured,
    )))
}

/// MAJOR-3 (#1529 review): whether a listing of immediate child directory names
/// denotes a SINGLE Iceberg table rather than a warehouse root. Every Iceberg
/// table directory carries a `metadata/` child (its table metadata); a warehouse
/// root instead holds per-table subdirectories. Used to recover the single-table
/// case when the leaf-name warehouse heuristic misfires.
fn listing_is_single_table(listing: &[String]) -> bool {
    listing.iter().any(|d| {
        d.trim_end_matches('/')
            .rsplit('/')
            .next()
            .unwrap_or(d)
            .eq_ignore_ascii_case("metadata")
    })
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_recent_table_resolution_serves_only_its_own_pin_and_window() {
        use std::time::{Duration, Instant};
        let at = Instant::now();
        let pin = Some(SourceTime::SnapshotId(7));
        assert!(recent_context_serves(at, None, None, at));
        assert!(recent_context_serves(
            at,
            pin,
            pin,
            at + Duration::from_secs(9)
        ));
        // A pin set after an unpinned resolution, or a different pin, resolves again.
        assert!(!recent_context_serves(at, None, pin, at));
        assert!(!recent_context_serves(at, pin, None, at));
        assert!(!recent_context_serves(
            at,
            pin,
            Some(SourceTime::SnapshotId(8)),
            at
        ));
        // Past the window a provider that outlives a query resolves afresh.
        assert!(!recent_context_serves(
            at,
            None,
            None,
            at + RECENT_CONTEXT_REUSE
        ));
        assert!(!recent_context_serves(
            at,
            None,
            None,
            at + Duration::from_secs(60)
        ));
    }

    use super::*;
    use fluree_db_iceberg::config::IoConfig;

    /// A failed table load counts as answered by the catalog only with
    /// evidence of an answer, as the real conversions render it: not-found,
    /// any other REST status, and the typed refusals. A connection-level
    /// failure (refused, DNS, TLS, timeout) and an untyped AWS failure are
    /// not.
    #[test]
    fn catalog_answer_classification() {
        use fluree_db_iceberg::IcebergError as E;
        let via = |e: E| storage_query_error("Failed to load table from catalog", e);
        let answered = [
            via(E::TableNotFound(
                "Resource not found at v1/ns/tables/t: {}".into(),
            )),
            via(E::TableNotFound(
                "Glue table ns.t not found: EntityNotFoundException".into(),
            )),
            via(E::Catalog(
                "Catalog request failed (500 Internal Server Error): boom".into(),
            )),
            via(E::CatalogAccessDenied {
                table: "ns.t".into(),
                message: "Catalog request failed (403 Forbidden): no".into(),
            }),
            via(E::CatalogCredentialsNotVended {
                catalog_uri: "https://c".into(),
            }),
        ];
        for error in &answered {
            assert!(catalog_answered(error), "answered: {error}");
        }
        let unanswered = [
            via(E::Http(
                "Connection error: error sending request: connection refused".into(),
            )),
            via(E::Http("Request timeout: operation timed out".into())),
            via(E::Http("HTTP error: invalid peer certificate".into())),
            via(E::Catalog(
                "GetTable on Glue table ns.t failed: dispatch failure".into(),
            )),
            QueryError::Nameservice("down".into()),
        ];
        for error in &unanswered {
            assert!(!catalog_answered(error), "not answered: {error}");
        }
    }
    use fluree_db_iceberg::metadata::{Schema, SchemaField};
    use fluree_db_query::r2rml::{ScanCmpOp, ScanFilter, ScanValue};
    use serde_json::json;

    fn field(id: i32, name: &str, ty: serde_json::Value) -> SchemaField {
        SchemaField {
            id,
            name: name.to_string(),
            required: false,
            field_type: ty,
            doc: None,
        }
    }

    fn key_schema() -> Schema {
        Schema {
            schema_id: 0,
            identifier_field_ids: vec![],
            fields: vec![
                field(1, "int_key", json!("int")),
                field(2, "long_key", json!("long")),
                field(3, "dec_key", json!("decimal(38,0)")),
                field(4, "str_key", json!("string")),
                field(5, "date_key", json!("date")),
                field(6, "double_key", json!("double")),
                field(7, "float_key", json!("float")),
            ],
        }
    }

    /// A customers table whose identifier field is `customer_id`.
    fn identified_schema(identifier_field_ids: Vec<i32>) -> Schema {
        Schema {
            schema_id: 0,
            identifier_field_ids,
            fields: vec![
                field(1, "customer_id", json!("long")),
                field(2, "name", json!("string")),
                field(3, "score", json!("double")),
                field(
                    4,
                    "address",
                    json!({"type": "struct", "fields": [
                        {"id": 5, "name": "city", "required": false, "type": "string"}
                    ]}),
                ),
                field(6, "valid_from", json!("date")),
            ],
        }
    }

    fn reported(format_version: i32, ids: Vec<i32>) -> Option<Vec<Vec<String>>> {
        iceberg_table_keys(
            format_version,
            &identified_schema(ids),
            "sets.customers_current",
            &fluree_db_r2rml::TableKeys::none(),
            |_| true,
        )
        .expect("no declared key to refuse")
    }

    #[test]
    fn identifier_fields_are_a_key_through_format_version_3() {
        let one = Some(vec![vec!["customer_id".to_string()]]);
        for v in [1, 2, 3] {
            assert_eq!(reported(v, vec![1]), one, "format version {v}");
        }
        // A version-4 reader must ignore identifier fields.
        assert_eq!(reported(4, vec![1]), None);
        // None declared, none reported.
        assert_eq!(reported(2, vec![]), None);
        // A composite identifier is one key.
        assert_eq!(
            reported(2, vec![6, 1]),
            Some(vec![vec![
                "customer_id".to_string(),
                "valid_from".to_string()
            ]])
        );
    }

    #[test]
    fn an_identifier_that_cannot_identify_a_row_is_not_reported() {
        // A floating-point field (the spec forbids it; a writer may not).
        assert_eq!(reported(2, vec![1, 3]), None);
        // A field nested in a struct is no column a template can read.
        assert_eq!(reported(2, vec![5]), None);
        // An id the schema does not hold.
        assert_eq!(reported(2, vec![1, 99]), None);
    }

    #[test]
    fn a_key_over_a_column_the_query_does_not_select_is_no_key() {
        let selects = |column: &str| column != "customer_id";
        let declared = iceberg_table_keys(
            2,
            &identified_schema(vec![]),
            "SELECT name FROM sets.customers_current",
            &fluree_db_r2rml::TableKeys::new([vec!["customer_id"]]),
            selects,
        )
        .expect_err("a declared key the query does not select is refused")
        .to_string();
        assert!(
            declared.contains("\"customer_id\", which the query does not select")
                && declared.contains("SELECT name FROM sets.customers_current"),
            "{declared}"
        );
        // An identifier field the query does not select is not reported.
        let reported = iceberg_table_keys(
            2,
            &identified_schema(vec![1]),
            "SELECT name FROM sets.customers_current",
            &fluree_db_r2rml::TableKeys::none(),
            selects,
        )
        .expect("nothing declared");
        assert_eq!(reported, None);
    }

    #[test]
    fn a_declared_key_is_checked_against_the_snapshot_schema() {
        let check = |cols: &[&str]| {
            iceberg_table_keys(
                2,
                &identified_schema(vec![]),
                "sets.customers_current",
                &fluree_db_r2rml::TableKeys::new([cols.to_vec()]),
                |_| true,
            )
        };
        assert_eq!(check(&["customer_id", "valid_from"]).unwrap(), None);
        for (cols, says) in [
            (&["customer_idx"][..], "which the table does not have"),
            (&["Customer_ID"][..], "which the table does not have"),
            (&["customer_id", "score"][..], "floating-point"),
            (&["address"][..], "nested"),
        ] {
            let err = check(cols).expect_err("refused").to_string();
            assert!(
                err.contains(says) && err.contains("sets.customers_current"),
                "{cols:?}: {err}"
            );
        }
    }

    /// Build `TableMetadata` from a snapshot chain, through the real JSON
    /// deserializer rather than a struct literal — `meta_with` in the iceberg
    /// crate is `#[cfg(test)]`-private, and going through `from_json_str` has
    /// the side benefit of exercising the path production actually takes.
    ///
    /// `chain` is `(snapshot_id, parent_id, operation)`.
    fn meta_with_chain(chain: &[(i64, Option<i64>, Option<&str>)]) -> TableMetadata {
        let snapshots: Vec<serde_json::Value> = chain
            .iter()
            .enumerate()
            .map(|(i, (id, parent, op))| {
                let mut s = json!({
                    "snapshot-id": id,
                    "sequence-number": i as i64 + 1,
                    "timestamp-ms": 0,
                    "manifest-list": format!("s3://b/t/snap-{id}.avro"),
                    "summary": match op {
                        Some(o) => json!({"operation": o}),
                        // A snapshot with no recorded operation is a real
                        // Iceberg shape and must stay representable: the
                        // safety check treats it as unsafe (fail closed).
                        None => json!({}),
                    },
                });
                if let Some(pid) = parent {
                    s["parent-snapshot-id"] = json!(pid);
                }
                s
            })
            .collect();

        let current = chain.last().map(|(id, _, _)| *id);
        let doc = json!({
            "format-version": 2,
            "location": "s3://b/t",
            "last-sequence-number": chain.len() as i64,
            "last-updated-ms": 0,
            "last-column-id": 1,
            "current-schema-id": 0,
            "schemas": [],
            "current-snapshot-id": current,
            "snapshots": snapshots,
            "snapshot-log": [],
            "default-spec-id": 0,
            "partition-specs": [],
            "last-partition-id": 0,
            "sort-orders": [],
            "default-sort-order-id": 0,
            "properties": {}
        });
        TableMetadata::from_json_str(&doc.to_string()).expect("metadata fixture must parse")
    }

    /// An append-only window takes the cheap path. The baseline: if this ever
    /// stops holding, every poll is reading whole tables.
    #[test]
    fn append_only_window_scans_incrementally() {
        let meta = meta_with_chain(&[
            (1, None, Some("append")),
            (2, Some(1), Some("append")),
            (3, Some(2), Some("replace")),
        ]);
        assert_eq!(
            ScanChoice::decide(&meta, Some(1), 3),
            ScanChoice::Incremental
        );
        assert!(ScanChoice::decide(&meta, Some(1), 3).is_incremental());
    }

    /// No watermark is a FIRST RUN, not a failure to classify. It must not be
    /// reported as undeterminable, or every new source looks like an incident.
    #[test]
    fn missing_watermark_is_initial_not_a_failure() {
        let meta = meta_with_chain(&[(1, None, Some("append"))]);
        assert_eq!(ScanChoice::decide(&meta, None, 1), ScanChoice::FullInitial);
        assert!(!ScanChoice::decide(&meta, None, 1).is_incremental());
    }

    /// `overwrite` in the window: a full read is CORRECT here, and must be
    /// distinguishable from the case below. Both were `false` before.
    #[test]
    fn overwrite_window_is_unsafe_not_undeterminable() {
        let meta = meta_with_chain(&[(1, None, Some("append")), (2, Some(1), Some("overwrite"))]);
        assert_eq!(
            ScanChoice::decide(&meta, Some(1), 2),
            ScanChoice::FullUnsafeWindow
        );
    }

    /// THE REGRESSION TEST. An expired watermark — the snapshot is simply gone
    /// from the table's history, which is what aggressive snapshot retention
    /// does — must be `FullUndeterminable` carrying a reason, NOT silently
    /// folded in with the routine case.
    ///
    /// This is the exact production failure: retention expired the stored
    /// watermark, `.unwrap_or(false)` turned the resulting error into "not
    /// safe", every poll full-read a 728,876-row table, and the process was
    /// OOMKilled every 8-17 minutes with no log line explaining why.
    #[test]
    fn expired_watermark_is_undeterminable_with_a_reason() {
        // Current history is 10 -> 11. Snapshot 1 has been expired away.
        let meta = meta_with_chain(&[(10, None, Some("append")), (11, Some(10), Some("append"))]);

        let choice = ScanChoice::decide(&meta, Some(1), 11);
        match &choice {
            ScanChoice::FullUndeterminable(reason) => {
                assert!(
                    !reason.is_empty(),
                    "the reason is the whole point — it is what tells an operator \
                     retention is shorter than the poll interval"
                );
            }
            other => panic!("expired watermark must be FullUndeterminable, got {other:?}"),
        }
        assert!(
            !choice.is_incremental(),
            "must not attempt an incremental scan"
        );
    }

    /// A watermark from a different lineage (branch/rewind) is also
    /// undeterminable rather than unsafe — same treatment, different cause.
    #[test]
    fn non_ancestor_watermark_is_undeterminable() {
        let meta = meta_with_chain(&[(1, None, Some("append")), (2, Some(1), Some("append"))]);
        // 2 is a DESCENDANT of 1, so asking for the window (2, 1] walks off the
        // root without finding 2 -> not an ancestor.
        assert!(matches!(
            ScanChoice::decide(&meta, Some(2), 1),
            ScanChoice::FullUndeterminable(_)
        ));
    }

    /// The four outcomes must stay four. Collapsing any two back together is
    /// how the original bug is reintroduced, so assert they are all distinct.
    #[test]
    fn the_four_outcomes_are_distinguishable() {
        let ok = meta_with_chain(&[(1, None, Some("append")), (2, Some(1), Some("append"))]);
        let bad = meta_with_chain(&[(1, None, Some("append")), (2, Some(1), Some("delete"))]);
        let gone = meta_with_chain(&[(9, None, Some("append")), (10, Some(9), Some("append"))]);

        let all = [
            ScanChoice::decide(&ok, Some(1), 2),
            ScanChoice::decide(&ok, None, 2),
            ScanChoice::decide(&bad, Some(1), 2),
            ScanChoice::decide(&gone, Some(1), 10),
        ];
        for (i, a) in all.iter().enumerate() {
            for (j, b) in all.iter().enumerate() {
                if i != j {
                    assert_ne!(a, b, "outcomes {i} and {j} collapsed into one another");
                }
            }
        }
    }

    /// A comparison of terms is pushed as the comparison of cells that keeps
    /// the same rows, and not at all under a datatype that makes other values
    /// of the cells: a decimal `-0.05` read as `xsd:float` is below `-0.05`.
    #[test]
    fn a_numeric_filter_is_pushed_on_the_cells_whose_terms_pass_it() {
        use fluree_vocab::xsd;
        let s = key_schema();
        let under = |col: &str, datatype: &str, op, value| {
            let filter = ScanFilter {
                datatype: Some(datatype.to_string()),
                ..cmp_filter(col, op, value)
            };
            build_iceberg_filter(&[filter], &s)
        };
        let bound = || ScanValue::Decimal {
            unscaled: -5,
            scale: 2,
        };

        // Under a datatype that rounds the cells, a bound a little past the
        // value: a decimal -0.05 is below -0.05 as a float, and stays under it.
        for rounding in [xsd::FLOAT, xsd::DOUBLE] {
            assert!(
                matches!(
                    under("dec_key", rounding, ScanCmpOp::Lt, bound()),
                    Some(Expression::Comparison {
                        op: ComparisonOp::LtEq,
                        value: LiteralValue::Decimal { unscaled, scale: 0 },
                        ..
                    }) if (0..=1).contains(&unscaled)
                ),
                "a decimal column as {rounding}"
            );
        }
        assert!(matches!(
            under("double_key", xsd::FLOAT, ScanCmpOp::Lt, bound()),
            Some(Expression::Comparison {
                op: ComparisonOp::LtEq,
                value: LiteralValue::Float64(v),
                ..
            }) if v > -0.05 && v < -0.049_999
        ));
        // A term that is no number passes no comparison, and a `float`
        // column's bounds the reader does not compare.
        assert!(under("dec_key", xsd::STRING, ScanCmpOp::Lt, bound()).is_none());
        assert!(under("float_key", xsd::FLOAT, ScanCmpOp::Lt, bound()).is_none());
        // 16777217 is 16777216 as a float, and passes a bound it is not under.
        assert!(under(
            "long_key",
            xsd::FLOAT,
            ScanCmpOp::Lt,
            ScanValue::Int(16_777_217)
        )
        .is_none());

        // Where the terms are the cells, the comparison is the one given.
        assert!(matches!(
            under("dec_key", xsd::DECIMAL, ScanCmpOp::Lt, bound()),
            Some(Expression::Comparison {
                op: ComparisonOp::LtEq,
                value: LiteralValue::Decimal {
                    unscaled: -1,
                    scale: 0
                },
                ..
            })
        ));
        assert!(matches!(
            under("long_key", xsd::LONG, ScanCmpOp::Lt, ScanValue::Int(7)),
            Some(Expression::Comparison {
                op: ComparisonOp::Lt,
                value: LiteralValue::Int64(7),
                ..
            })
        ));
        assert!(matches!(
            under("double_key", xsd::DOUBLE, ScanCmpOp::GtEq, ScanValue::Double(0.5)),
            Some(Expression::Comparison {
                op: ComparisonOp::GtEq,
                value: LiteralValue::Float64(v),
                ..
            }) if v == 0.5
        ));
    }

    fn key_filter(col: &str, raw: &str) -> ScanFilter {
        ScanFilter {
            column: col.to_string(),
            op: ScanCmpOp::Eq,
            value: ScanValue::TemplateKey(raw.to_string()),
            datatype: None,
        }
    }

    fn only_literal(filters: &[ScanFilter], schema: &Schema) -> Option<LiteralValue> {
        match build_iceberg_filter(filters, schema)? {
            Expression::Comparison { value, .. } => Some(value),
            other => panic!("expected a single comparison, got {other:?}"),
        }
    }

    #[test]
    fn template_key_coerces_by_physical_type() {
        let s = key_schema();
        assert!(matches!(
            only_literal(&[key_filter("int_key", "5")], &s),
            Some(LiteralValue::Int32(5))
        ));
        assert!(matches!(
            only_literal(&[key_filter("long_key", "5")], &s),
            Some(LiteralValue::Int64(5))
        ));
        // Integer key on a Decimal column pushes as Int64 — the Arrow reader casts
        // it to the Decimal column (the validated integer-vs-decimal path).
        assert!(matches!(
            only_literal(&[key_filter("dec_key", "5")], &s),
            Some(LiteralValue::Int64(5))
        ));
        // The raw string is already percent-decoded upstream.
        assert!(matches!(
            only_literal(&[key_filter("str_key", "west/5")], &s),
            Some(LiteralValue::String(v)) if v == "west/5"
        ));
    }

    fn cmp_filter(col: &str, op: ScanCmpOp, value: ScanValue) -> ScanFilter {
        ScanFilter {
            column: col.to_string(),
            op,
            value,
            datatype: None,
        }
    }

    /// A string literal compares as a string, so it pushes to a string column,
    /// and to another column only by equality with a cell that renders as
    /// exactly that string. An un-annotated integer column's literal is "10",
    /// and "10" < "5": casting the literal to the column's type and comparing
    /// values would prune rows the FILTER keeps.
    #[test]
    fn string_literal_pushes_only_where_it_compares_as_a_string() {
        let s = key_schema();
        let str_lit = |v: &str| ScanValue::Str(v.to_string());
        assert!(matches!(
            only_literal(&[cmp_filter("str_key", ScanCmpOp::Lt, str_lit("5"))], &s),
            Some(LiteralValue::String(v)) if v == "5"
        ));
        for col in [
            "int_key",
            "long_key",
            "dec_key",
            "date_key",
            "double_key",
            "float_key",
        ] {
            for op in [ScanCmpOp::Lt, ScanCmpOp::GtEq, ScanCmpOp::NotEq] {
                assert!(
                    build_iceberg_filter(&[cmp_filter(col, op, str_lit("5"))], &s).is_none(),
                    "{col} {op:?}"
                );
            }
        }
        // Equality with an integer's own rendering is equality with the integer.
        assert!(matches!(
            only_literal(&[cmp_filter("int_key", ScanCmpOp::Eq, str_lit("10"))], &s),
            Some(LiteralValue::Int32(10))
        ));
        assert!(matches!(
            only_literal(&[cmp_filter("long_key", ScanCmpOp::Eq, str_lit("-3"))], &s),
            Some(LiteralValue::Int64(-3))
        ));
        assert!(matches!(
            only_literal(
                &[cmp_filter("date_key", ScanCmpOp::Eq, str_lit("1969-12-31"))],
                &s
            ),
            Some(LiteralValue::Date(-1))
        ));
        // No cell renders as these, so there is no value to push.
        for (col, v) in [
            ("int_key", "010"),
            ("int_key", "+10"),
            ("long_key", "1e3"),
            ("date_key", "2024-01-15Z"),
            ("double_key", "1.50"),
            ("double_key", "1e1"),
            ("dec_key", "5.0"),
            ("dec_key", "05"),
        ] {
            assert!(
                build_iceberg_filter(&[cmp_filter(col, ScanCmpOp::Eq, str_lit(v))], &s).is_none(),
                "{col} = {v:?}"
            );
        }
        // A set pushes whole only when every member does.
        let set = |vs: &[&str]| ScanValue::Set(vs.iter().map(|v| str_lit(v)).collect());
        assert!(matches!(
            build_iceberg_filter(&[cmp_filter("long_key", ScanCmpOp::In, set(&["9", "10"]))], &s),
            Some(Expression::In { values, .. })
                if values.values() == [LiteralValue::Int64(9), LiteralValue::Int64(10)]
        ));
        assert!(build_iceberg_filter(
            &[cmp_filter("long_key", ScanCmpOp::In, set(&["9", "09"]))],
            &s
        )
        .is_none());
    }

    /// A scan-side top-k prunes by bounds only when the column's type sorts its
    /// bounds as the engine sorts the terms.
    #[test]
    fn bound_order_by_iceberg_type() {
        for (ty, order) in [
            ("string", Some(TermOrder::Lexical)),
            ("int", Some(TermOrder::Numeric)),
            ("long", Some(TermOrder::Numeric)),
            ("double", Some(TermOrder::Numeric)),
            ("decimal(38,9)", Some(TermOrder::Numeric)),
            ("date", Some(TermOrder::Date)),
            ("timestamp", Some(TermOrder::Instant)),
            ("timestamptz", Some(TermOrder::Instant)),
            ("boolean", Some(TermOrder::Boolean)),
            ("timestamp_ns", None),
            ("binary", None),
            ("uuid", None),
        ] {
            assert_eq!(bound_order(Some(ty)), order, "{ty}");
        }
        assert_eq!(bound_order(None), None);
    }

    /// Equality with a cell's own rendering pushes as that cell's value for
    /// every type with an exact round trip; a float only when finite and
    /// non-zero.
    #[test]
    fn string_equality_round_trips_through_the_rendering() {
        let s = Schema {
            schema_id: 0,
            identifier_field_ids: vec![],
            fields: vec![
                field(1, "flag", json!("boolean")),
                field(2, "amt", json!("decimal(38,9)")),
                field(3, "at", json!("timestamp")),
                field(4, "at_tz", json!("timestamptz")),
                field(5, "d", json!("double")),
                field(6, "f", json!("float")),
            ],
        };
        let eq = |col: &str, v: &str| {
            only_literal(
                &[cmp_filter(
                    col,
                    ScanCmpOp::Eq,
                    ScanValue::Str(v.to_string()),
                )],
                &s,
            )
        };
        assert_eq!(eq("flag", "true"), Some(LiteralValue::Boolean(true)));
        assert_eq!(eq("flag", "1"), None);
        assert_eq!(
            eq("amt", "-0.050000000"),
            Some(LiteralValue::Decimal {
                unscaled: -50_000_000,
                scale: 9
            })
        );
        assert_eq!(eq("amt", "0.05"), None);
        assert_eq!(
            eq("at", "1969-12-31T23:59:59.999999Z"),
            Some(LiteralValue::Timestamp(-1))
        );
        assert_eq!(
            eq("at_tz", "1970-01-01T00:00:00Z"),
            Some(LiteralValue::TimestampTz(0))
        );
        assert_eq!(eq("at", "1970-01-01T00:00:00.000000Z"), None);
        assert_eq!(eq("at", "1970-01-01T00:00:00+00:00"), None);
        assert_eq!(
            eq("d", "1000000000000000000000"),
            Some(LiteralValue::Float64(1e21))
        );
        assert_eq!(eq("f", "0.1"), Some(LiteralValue::Float32(0.1)));
        for v in ["0", "-0", "NaN", "INF", "-INF"] {
            assert_eq!(eq("d", v), None, "{v}");
        }
        // Ordering by a string never pushes to these columns.
        for col in ["flag", "amt", "at", "d"] {
            let lt = cmp_filter(col, ScanCmpOp::Lt, ScanValue::Str("5".into()));
            assert!(build_iceberg_filter(&[lt], &s).is_none(), "{col}");
        }
    }

    /// A boolean or integer constant is matched loosely by the operator (`"1"`
    /// is true, `"010"` is 10), which the cast text compared against a string
    /// column would miss.
    #[test]
    fn typed_scalar_skips_a_string_column() {
        let s = key_schema();
        for v in [ScanValue::Bool(true), ScanValue::Int(10)] {
            assert!(build_iceberg_filter(&[cmp_filter("str_key", ScanCmpOp::Eq, v)], &s).is_none());
        }
        assert!(matches!(
            only_literal(
                &[cmp_filter("long_key", ScanCmpOp::Eq, ScanValue::Int(10))],
                &s
            ),
            Some(LiteralValue::Int64(10))
        ));
    }

    #[test]
    fn date_scalar_pushed_only_against_date_column() {
        let s = key_schema();
        let date_filter = |col: &str| ScanFilter {
            column: col.to_string(),
            op: ScanCmpOp::Eq,
            value: ScanValue::Date(19_737), // 2024-01-15, days since epoch
            datatype: None,
        };
        // Physically-`date` column: the scan filter compares like the operator.
        assert!(matches!(
            only_literal(&[date_filter("date_key")], &s),
            Some(LiteralValue::Date(19_737))
        ));
        // Physically-`string` column: skip. The operator's lenient `Date::parse`
        // keeps `"2024-01-15Z"`/offset forms that the exact row filter (Date32 →
        // Utf8 `"2024-01-15"`) would drop — pushing here would remove an
        // operator-kept row.
        assert!(build_iceberg_filter(&[date_filter("str_key")], &s).is_none());
    }

    #[test]
    fn double_pushed_only_against_double_column() {
        let s = key_schema();
        let dbl = |col: &str| ScanFilter {
            column: col.to_string(),
            op: ScanCmpOp::Lt,
            value: ScanValue::Double(9.99),
            datatype: None,
        };
        // Physically-`double`: pushes as an exact f64 bound.
        assert!(matches!(
            only_literal(&[dbl("double_key")], &s),
            Some(LiteralValue::Float64(v)) if v == 9.99
        ));
        // Physically-`float`: skipped (an f64→f32 narrowing could round the
        // literal and over-prune a range).
        assert!(build_iceberg_filter(&[dbl("float_key")], &s).is_none());
        // Non-numeric column: skipped.
        assert!(build_iceberg_filter(&[dbl("str_key")], &s).is_none());
    }

    fn in_filter(col: &str, values: Vec<ScanValue>) -> ScanFilter {
        ScanFilter {
            column: col.to_string(),
            op: ScanCmpOp::In,
            value: ScanValue::Set(values),
            datatype: None,
        }
    }

    #[test]
    fn in_set_builds_expression_in_over_scalar_members() {
        // Item 7: a set filter lowers to `Expression::In` with one literal per
        // member, resolved against the column's physical type.
        let s = key_schema();
        let f = in_filter(
            "str_key",
            vec![
                ScanValue::Str("a".into()),
                ScanValue::Str("b".into()),
                ScanValue::Str("c".into()),
            ],
        );
        match build_iceberg_filter(&[f], &s) {
            Some(Expression::In { column, values, .. }) => {
                assert_eq!(column, "str_key");
                assert_eq!(
                    values,
                    vec![
                        LiteralValue::String("a".into()),
                        LiteralValue::String("b".into()),
                        LiteralValue::String("c".into()),
                    ]
                );
            }
            other => panic!("expected Expression::In, got {other:?}"),
        }
    }

    #[test]
    fn in_set_over_int_column_coerces_each_member() {
        let s = key_schema();
        let f = in_filter(
            "int_key",
            vec![ScanValue::Int(1), ScanValue::Int(2), ScanValue::Int(3)],
        );
        match build_iceberg_filter(&[f], &s) {
            Some(Expression::In { values, .. }) => assert_eq!(
                values,
                vec![
                    LiteralValue::Int32(1),
                    LiteralValue::Int32(2),
                    LiteralValue::Int32(3)
                ]
            ),
            other => panic!("expected Expression::In, got {other:?}"),
        }
    }

    #[test]
    fn in_set_declines_whole_when_any_member_cannot_push() {
        // A Date member against a physically-`string` column can't push; the WHOLE
        // In is dropped — a partial In could prune a file the Date member's rows
        // live in, and the in-engine FILTER could never recover them.
        let s = key_schema();
        let f = in_filter(
            "str_key",
            vec![ScanValue::Str("a".into()), ScanValue::Date(19_737)],
        );
        assert!(build_iceberg_filter(&[f], &s).is_none());
    }

    #[test]
    fn in_set_on_unknown_column_is_skipped() {
        let s = key_schema();
        let f = in_filter("nope", vec![ScanValue::Int(1)]);
        assert!(build_iceberg_filter(&[f], &s).is_none());
    }

    fn ts_schema() -> Schema {
        Schema {
            schema_id: 0,
            identifier_field_ids: vec![],
            fields: vec![
                field(1, "ts_ntz", json!("timestamp")),
                field(2, "ts_tz", json!("timestamptz")),
            ],
        }
    }

    fn ts_filter(col: &str, micros: i64, tz: bool) -> ScanFilter {
        ScanFilter {
            column: col.to_string(),
            op: ScanCmpOp::Gt,
            value: ScanValue::Timestamp { micros, tz },
            datatype: None,
        }
    }

    #[test]
    fn timestamp_pushdown_is_frame_matched() {
        // Item 10: a tz-AWARE (UTC) literal pushes only against a `timestamptz`
        // column; a NAIVE (wall-clock) literal only against a `timestamp` column.
        let s = ts_schema();
        assert!(matches!(
            only_literal(&[ts_filter("ts_tz", 1_717_200_000_000_000, true)], &s),
            Some(LiteralValue::TimestampTz(1_717_200_000_000_000))
        ));
        assert!(matches!(
            only_literal(&[ts_filter("ts_ntz", 42, false)], &s),
            Some(LiteralValue::Timestamp(42))
        ));
        // Frame mismatch declines (the micros would not be comparable to the file
        // bounds): a tz-aware literal on a `timestamp` column, or vice versa.
        assert!(build_iceberg_filter(&[ts_filter("ts_ntz", 42, true)], &s).is_none());
        assert!(build_iceberg_filter(&[ts_filter("ts_tz", 42, false)], &s).is_none());
    }

    #[test]
    fn timestamp_pushdown_declines_non_timestamp_column() {
        // A dateTime literal against a non-timestamp column never pushes.
        let s = key_schema();
        assert!(build_iceberg_filter(&[ts_filter("int_key", 42, false)], &s).is_none());
        assert!(build_iceberg_filter(&[ts_filter("str_key", 42, true)], &s).is_none());
    }

    #[test]
    fn int_literal_coerces_to_scale0_decimal_only_when_numeric_stats_on() {
        // On: an integer against a decimal column → EXACT scale-0 decimal (prunable).
        assert!(matches!(
            int_pushdown_literal(1_000_000, Some("decimal(38,2)"), true),
            Some(LiteralValue::Decimal {
                unscaled: 1_000_000,
                scale: 0,
                ..
            })
        ));
        // Off (revert guarantee): stays Int64 → the decimal bound compare declines
        // → no prune, exactly the pre-PR-7 behavior.
        assert!(matches!(
            int_pushdown_literal(1_000_000, Some("decimal(38,2)"), false),
            Some(LiteralValue::Int64(1_000_000))
        ));
        // An `int` column narrows to Int32; an out-of-range literal skips (no wrap).
        assert!(matches!(
            int_pushdown_literal(5, Some("int"), true),
            Some(LiteralValue::Int32(5))
        ));
        assert!(int_pushdown_literal(i64::from(i32::MAX) + 1, Some("int"), true).is_none());
        // `long` / other columns: Int64 unchanged, on or off.
        assert!(matches!(
            int_pushdown_literal(5, Some("long"), true),
            Some(LiteralValue::Int64(5))
        ));
        assert!(matches!(
            int_pushdown_literal(5, Some("long"), false),
            Some(LiteralValue::Int64(5))
        ));
    }

    #[test]
    fn int_scalar_against_decimal_column_pushes_scale0_decimal() {
        // End-to-end through build_iceberg_filter with the default (on) switch: an
        // integer FILTER literal on a decimal column becomes a scale-0 decimal.
        let s = key_schema();
        let f = ScanFilter {
            column: "dec_key".to_string(),
            op: ScanCmpOp::Gt,
            value: ScanValue::Int(1_000_000),
            datatype: None,
        };
        assert!(matches!(
            only_literal(&[f], &s),
            Some(LiteralValue::Decimal {
                unscaled: 1_000_000,
                scale: 0,
                ..
            })
        ));
    }

    #[test]
    fn decimal_pushed_only_against_decimal_column_preserving_literal_scale() {
        let s = key_schema();
        // The `ScanValue::Decimal` carries the LITERAL's scale (9.99 → scale 2);
        // the column is decimal(38,0). The bridge preserves the literal scale —
        // the bound compare normalizes across the column/literal scale gap.
        let dec = |col: &str| ScanFilter {
            column: col.to_string(),
            op: ScanCmpOp::Lt,
            value: ScanValue::Decimal {
                unscaled: 999,
                scale: 2,
            },
            datatype: None,
        };
        assert!(matches!(
            only_literal(&[dec("dec_key")], &s),
            Some(LiteralValue::Decimal {
                unscaled: 999,
                scale: 2,
                ..
            })
        ));
        // Non-decimal columns: skipped (no cross-type bound compare exists).
        assert!(build_iceberg_filter(&[dec("long_key")], &s).is_none());
        assert!(build_iceberg_filter(&[dec("str_key")], &s).is_none());
    }

    #[test]
    fn template_key_skips_unsupported_or_unparseable() {
        let s = key_schema();
        // Date physical type is not pushed yet (needs a live decimal/date check).
        assert!(build_iceberg_filter(&[key_filter("date_key", "2024-01-15")], &s).is_none());
        // Non-integer value against an integer column → skip (operator enforces).
        assert!(build_iceberg_filter(&[key_filter("int_key", "abc")], &s).is_none());
        assert!(build_iceberg_filter(&[key_filter("dec_key", "5.5")], &s).is_none());
        // Unknown column → skip.
        assert!(build_iceberg_filter(&[key_filter("nope", "5")], &s).is_none());
    }

    // ------------------------------------------------------------------
    // COUNT(*) manifest shortcut soundness (`sound_manifest_row_count`).
    // The decision core is pure over the manifest read result, so the gates
    // are exercised directly against hand-built DataFiles (the same fixture
    // style as `fluree_db_iceberg::stats` tests).
    // ------------------------------------------------------------------

    use fluree_db_iceberg::manifest::{DataFile, FileFormat, PartitionData};
    use std::collections::HashMap;

    fn count_schema() -> Schema {
        Schema {
            schema_id: 0,
            identifier_field_ids: vec![1],
            fields: vec![
                field(1, "SALE_KEY", json!("long")),
                field(2, "AMOUNT", json!("decimal(18,2)")),
            ],
        }
    }

    /// A data file with `record_count` rows. `null_value_counts` = `Some(pairs)`
    /// makes the file report those per-field null counts; `None` makes it report
    /// no null counts at all (to simulate absent/partial coverage).
    fn count_data_file(record_count: i64, null_value_counts: Option<&[(i32, i64)]>) -> DataFile {
        DataFile {
            file_path: "s3://b/t/data/f.parquet".to_string(),
            file_format: FileFormat::Parquet,
            record_count,
            file_size_in_bytes: 1000,
            partition: PartitionData::default(),
            column_sizes: None,
            value_counts: None,
            null_value_counts: null_value_counts
                .map(|pairs| pairs.iter().copied().collect::<HashMap<i32, i64>>()),
            nan_value_counts: None,
            lower_bounds: None,
            upper_bounds: None,
            split_offsets: None,
            sort_order_id: None,
        }
    }

    #[test]
    fn count_shortcut_clean_table_returns_exact_count() {
        let schema = count_schema();
        // Two files; every required column reports zero nulls in EVERY file (full
        // coverage), so the record_count sum equals a full-scan COUNT.
        let files = vec![
            count_data_file(100, Some(&[(1, 0), (2, 0)])),
            count_data_file(200, Some(&[(1, 0), (2, 0)])),
        ];
        let cols = vec!["SALE_KEY".to_string(), "AMOUNT".to_string()];
        assert_eq!(
            sound_manifest_row_count(&schema, &files, false, &cols),
            Some(300)
        );
    }

    #[test]
    fn count_shortcut_declines_with_delete_manifests() {
        let schema = count_schema();
        let files = vec![count_data_file(300, Some(&[(1, 0), (2, 0)]))];
        // A merge-on-read delete manifest makes record_count an over-count.
        assert_eq!(
            sound_manifest_row_count(&schema, &files, true, &["SALE_KEY".to_string()]),
            None
        );
    }

    #[test]
    fn count_shortcut_declines_nullable_column() {
        let schema = count_schema();
        // AMOUNT carries 5 nulls; a COUNT requiring AMOUNT non-null must not adopt
        // the manifest total (which counts those rows).
        let files = vec![count_data_file(300, Some(&[(1, 0), (2, 5)]))];
        assert_eq!(
            sound_manifest_row_count(&schema, &files, false, &["AMOUNT".to_string()]),
            None
        );
        // Same table, but only the provably zero-null key is required → sound.
        assert_eq!(
            sound_manifest_row_count(&schema, &files, false, &["SALE_KEY".to_string()]),
            Some(300)
        );
    }

    #[test]
    fn count_shortcut_declines_when_null_stats_absent() {
        let schema = count_schema();
        // Two files, but only one reports a null count for the key: partial
        // coverage → aggregate_column_stats yields null_count None (unknown),
        // which must NOT be read as zero.
        let files = vec![
            count_data_file(100, Some(&[(1, 0)])),
            count_data_file(200, None),
        ];
        assert_eq!(
            sound_manifest_row_count(&schema, &files, false, &["SALE_KEY".to_string()]),
            None
        );
    }

    #[test]
    fn count_shortcut_constant_subject_needs_no_null_proof() {
        // Empty non_null_cols = constant-subject mapping: a row exists for every
        // table row, so the count is sound with no per-column null proof — even
        // when NO file reports any null stats.
        let schema = count_schema();
        let files = vec![count_data_file(100, None), count_data_file(200, None)];
        assert_eq!(
            sound_manifest_row_count(&schema, &files, false, &[]),
            Some(300)
        );
        // A delete manifest still declines, even for a constant subject.
        assert_eq!(sound_manifest_row_count(&schema, &files, true, &[]), None);
    }

    #[test]
    fn count_shortcut_declines_corrupt_record_counts() {
        let schema = count_schema();
        // A negative per-file record_count (corrupt manifest) declines — even
        // though the SUM (10 - 5 = 5) is positive and a sign check on the
        // aggregate alone would have served it as an "exact" count.
        let files = vec![count_data_file(10, None), count_data_file(-5, None)];
        assert_eq!(sound_manifest_row_count(&schema, &files, false, &[]), None);

        // Per-file counts whose total overflows u64 decline (three i64::MAX
        // files: the wrapped i64 sum would land positive at ~2^63-3, so a plain
        // sign check on the aggregate would happily pass it).
        let files = vec![
            count_data_file(i64::MAX, None),
            count_data_file(i64::MAX, None),
            count_data_file(i64::MAX, None),
        ];
        assert_eq!(sound_manifest_row_count(&schema, &files, false, &[]), None);
    }

    #[test]
    fn count_shortcut_declines_unknown_column() {
        let schema = count_schema();
        let files = vec![count_data_file(300, Some(&[(1, 0), (2, 0)]))];
        // A required column absent from the schema cannot be proven non-null.
        assert_eq!(
            sound_manifest_row_count(&schema, &files, false, &["NOPE".to_string()]),
            None
        );
    }

    // ---- §1 (fluree/db#1500): inline loadTable metadata short-circuits S3 ----

    use crate::graph_source::disk_catalog_cache::DiskCatalogCache;
    use fluree_db_iceberg::error::Result as IcebergResult;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Minimal valid Iceberg table metadata JSON (only the non-defaulted fields),
    /// so tests build `TableMetadata` through the real `from_json` path.
    fn sample_metadata_json(location: &str) -> String {
        serde_json::json!({
            "format-version": 2,
            "location": location,
            "last-updated-ms": 0,
            "last-column-id": 0,
        })
        .to_string()
    }

    fn sample_metadata(location: &str) -> TableMetadata {
        TableMetadata::from_json(sample_metadata_json(location).as_bytes())
            .expect("sample metadata JSON parses")
    }

    /// Storage stub that panics on any access: the inline-metadata path must never
    /// touch storage, so any read here fails the test loudly.
    #[derive(Debug)]
    struct NeverReadStorage;

    #[async_trait::async_trait]
    impl SendIcebergStorage for NeverReadStorage {
        async fn read(&self, path: &str) -> IcebergResult<bytes::Bytes> {
            panic!("storage.read must not be called on the inline-metadata path (path={path})");
        }
        async fn read_range(
            &self,
            _path: &str,
            _range: std::ops::Range<u64>,
        ) -> IcebergResult<bytes::Bytes> {
            panic!("storage.read_range must not be called on the inline-metadata path");
        }
        async fn file_size(&self, _path: &str) -> IcebergResult<u64> {
            panic!("storage.file_size must not be called on the inline-metadata path");
        }
    }

    /// Storage stub that serves a fixed metadata JSON and counts reads, for the
    /// fallback-intact test (no inline metadata => a real object read must happen).
    #[derive(Debug)]
    struct CountingStorage {
        body: bytes::Bytes,
        reads: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl SendIcebergStorage for CountingStorage {
        async fn read(&self, _path: &str) -> IcebergResult<bytes::Bytes> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            Ok(self.body.clone())
        }
        async fn read_range(
            &self,
            _path: &str,
            _range: std::ops::Range<u64>,
        ) -> IcebergResult<bytes::Bytes> {
            unreachable!("resolve_table_metadata reads whole objects, not ranges")
        }
        async fn file_size(&self, _path: &str) -> IcebergResult<u64> {
            unreachable!("resolve_table_metadata does not stat")
        }
    }

    /// A disk cache rooted at a unique temp dir (a guaranteed miss on first read).
    fn tmp_disk_cache(tag: &str) -> (DiskCatalogCache, std::path::PathBuf) {
        let dir =
            std::env::temp_dir().join(format!("fluree-r2rml-md-test-{}-{tag}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        (DiskCatalogCache::for_dir(&dir), dir)
    }

    #[tokio::test]
    async fn inline_metadata_short_circuits_s3_and_seeds_both_caches() {
        let cache = R2rmlCache::new(4, 4);
        let loc = "s3://bucket/warehouse/t/metadata/v3.metadata.json";
        let inline = sample_metadata("s3://bucket/warehouse/t");
        let (disk, dir) = tmp_disk_cache("inline");

        // In-memory cache empty (miss); inline metadata present. `NeverReadStorage`
        // panics on any access, so a green result proves S3 was never touched —
        // without §1's inline branch this would fall through to the disk miss and
        // then a storage read, which panics here.
        let shared = StorageScope::shared();
        let (out, key) = resolve_table_metadata(
            &cache,
            &NeverReadStorage,
            loc,
            None,
            Some(inline),
            &disk,
            &shared,
        )
        .await
        .expect("inline metadata resolves without any storage read");
        assert_eq!(out.location, "s3://bucket/warehouse/t");
        assert_eq!(key.location(), loc);

        // The inline result seeds the in-memory cache so a later cache-reconstructed
        // load (which carries `metadata: None`) hits it instead of re-fetching.
        assert!(
            cache.get_metadata(&shared, &key).await.is_some(),
            "inline metadata must be cached in-memory for later loads"
        );

        // ...and seeds the DISK layer, which is what the NEXT PROCESS's pointer rung
        // reads via `metadata_from_caches` (its in-memory cache is empty). Skipping
        // this write would silently starve the zero-REST first-ask for exactly the
        // catalogs that vend inline metadata — the regression would show up only as
        // the cache gate's `load_table.n` going non-zero. Asserted only when disk
        // caching is enabled; `put_metadata` is a no-op when the env switch is off.
        if crate::graph_source::disk_catalog_cache::disk_catalog_cache_enabled() {
            assert!(
                disk.get_metadata(&shared, &key).is_some(),
                "inline metadata must seed the disk layer for the pointer rung"
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    // ---- Composition guards (restack onto the loadTable-METADATA cache chain) ----
    //
    // These cover the seams where OUR credential handling meets the chain's
    // pointer-rung / `LazyS3Storage` architecture. Neither suite could see them
    // before: ours predates the rung, theirs predates SecretRef / fail-closed /
    // typed errors. Each one FAILS if the corresponding guard is dropped in a
    // future merge.

    fn vended_response(loc: &str, with_creds: bool) -> LoadTableResponse {
        LoadTableResponse {
            metadata_location: loc.to_string(),
            config: std::collections::HashMap::default(),
            credentials: with_creds.then(|| {
                fluree_db_iceberg::credential::VendedCredentials::S3(
                    fluree_db_iceberg::credential::S3Credentials {
                        access_key_id: "AKIAEXAMPLE".to_string(),
                        secret_access_key: "secret".to_string(),
                        session_token: None,
                        expires_at: None,
                        endpoint: None,
                        region: Some("us-east-2".to_string()),
                        path_style: false,
                    },
                )
            }),
            metadata: None,
        }
    }

    /// The plan a REST source at `uri` reading `io` makes for `loc`, under the
    /// default identity context.
    async fn rest_plan(uri: &str, io: &IoConfig, loc: &str) -> StoragePlan {
        plan_storage(
            &fluree_db_iceberg::config::CatalogConfig::rest(uri),
            io,
            loc,
            &fluree_db_iceberg::IdentityContext::default(),
        )
        .await
        .expect("a plan")
    }

    /// §2 on the LAZY path: a REST source configured to require vended credentials
    /// whose catalog vends none must FAIL CLOSED — never silently read under the
    /// process's ambient AWS identity. `session_storage` is the one decision point
    /// the eager arm AND the deferred `LazyS3Storage` builder share, so this covers
    /// both; a second, unguarded copy is exactly the fail-open this pins.
    #[tokio::test]
    async fn rest_storage_fails_closed_when_catalog_vends_nothing() {
        let session = super::super::catalog_session::IcebergCatalogSession::default();
        let lt_key = super::super::catalog_session::IcebergCatalogSession::load_table_key(
            "gs:main",
            "DW",
            "DIM_STORE",
        );
        let io = IoConfig {
            vended_credentials: true, // the default
            ..Default::default()
        };
        let loc = "s3://b/t/metadata/v1.metadata.json";
        let resp = vended_response(loc, false);
        let plan = rest_plan("https://cat.example/v1", &io, loc).await;

        let err = session_storage(
            &session,
            &lt_key,
            &plan,
            &CatalogGrant::from_load(&resp, None),
        )
        .await
        .expect_err("vended-configured source with no vended creds must fail closed");
        match err {
            QueryError::CatalogCredentialsNotVended { catalog_uri } => {
                assert_eq!(catalog_uri, "https://cat.example/v1");
            }
            other => panic!("expected CatalogCredentialsNotVended, got: {other:?}"),
        }
        // ...and it must NOT have cached an ambient client under this key.
        assert!(
            session.cached_storage(&lt_key).is_none(),
            "fail-closed must not leave a storage client in the session"
        );
    }

    /// The explicit ambient opt-in (`vended_credentials = false`) still resolves —
    /// fail-closed must not turn BYO-IAM into an error.
    #[tokio::test]
    async fn rest_storage_allows_explicit_ambient_opt_in() {
        let session = super::super::catalog_session::IcebergCatalogSession::default();
        let lt_key = super::super::catalog_session::IcebergCatalogSession::load_table_key(
            "gs:main",
            "DW",
            "DIM_AMBIENT",
        );
        let io = IoConfig {
            vended_credentials: false, // explicit BYO-IAM
            s3_region: Some("us-east-2".to_string()),
            ..Default::default()
        };
        let loc = "s3://b/t/metadata/v1.metadata.json";
        let resp = vended_response(loc, false);
        let plan = rest_plan("https://cat.example/v1", &io, loc).await;
        session_storage(
            &session,
            &lt_key,
            &plan,
            &CatalogGrant::from_load(&resp, None),
        )
        .await
        .expect("explicit vended_credentials=false must use the ambient chain");
        assert_eq!(
            plan.decision(),
            crate::graph_source::storage::StorageDecision::Ambient
        );
    }

    /// A source dropped and re-created under the same name with another catalog
    /// must not answer from the old one's pointer: the caches that outlive a query
    /// key on the config, while the per-query key (the session pin) does not.
    #[test]
    fn cross_query_keys_follow_the_catalog_config() {
        let lt = super::super::catalog_session::IcebergCatalogSession::load_table_key(
            "orders:main",
            "sales",
            "orders",
        );
        let glue_east =
            r#"{"catalog":{"type":"glue","region":"us-east-1"},"table":"sales.orders"}"#;
        let glue_west =
            r#"{"catalog":{"type":"glue","region":"us-west-2"},"table":"sales.orders"}"#;
        let open = fluree_db_iceberg::IdentityContext::default();
        assert_eq!(
            cross_query_key(&lt, glue_east, &open),
            cross_query_key(&lt, glue_east, &open)
        );
        assert_ne!(
            cross_query_key(&lt, glue_east, &open),
            cross_query_key(&lt, glue_west, &open)
        );
        assert!(cross_query_key(&lt, glue_east, &open).starts_with(&lt));
        // The default context keeps the key the persisted pointers were written
        // under; a stricter one gets its own (the in-memory layer holds vended
        // credentials, and every clone of a `Fluree` shares it).
        assert_eq!(
            cross_query_key(&lt, glue_east, &open),
            format!("{lt}\u{1f}{:016x}", config_fingerprint(glue_east))
        );
        let strict = fluree_db_iceberg::IdentityContext {
            policy: fluree_db_iceberg::HostIdentityPolicy::deny_all(),
            ..fluree_db_iceberg::IdentityContext::default()
        };
        assert_ne!(
            cross_query_key(&lt, glue_east, &open),
            cross_query_key(&lt, glue_east, &strict)
        );
    }

    /// The incremental / materialize scans make the query path's §2 decision too
    /// (they used to build ambient storage regardless): a source that requires
    /// vended credentials, whose catalog vended none, is refused before any client
    /// is built; a catalog that never vends (Glue, S3 Tables) reads ambient.
    #[tokio::test]
    async fn materialize_storage_fails_closed_when_catalog_vends_nothing() {
        let required = IoConfig {
            vended_credentials: true,
            ..Default::default()
        };
        let loc = "s3://b/t/metadata/v1.metadata.json";
        let plan = rest_plan("https://cat.example/v1", &required, loc).await;
        match fresh_storage(&plan, &CatalogGrant::unvended(loc)).await {
            Err(QueryError::CatalogCredentialsNotVended { catalog_uri }) => {
                assert_eq!(catalog_uri, "https://cat.example/v1");
            }
            Err(other) => panic!("expected CatalogCredentialsNotVended, got: {other:?}"),
            Ok(_) => panic!("a vended-required source must not be read ambient"),
        }
        let ambient = IoConfig {
            vended_credentials: false,
            s3_region: Some("us-east-1".to_string()),
            ..Default::default()
        };
        let glue = plan_storage(
            &fluree_db_iceberg::config::CatalogConfig::glue(None, None),
            &ambient,
            loc,
            &fluree_db_iceberg::IdentityContext::default(),
        )
        .await
        .unwrap();
        fresh_storage(&glue, &CatalogGrant::unvended(loc))
            .await
            .expect("a non-vending catalog reads with the ambient chain");
    }

    /// A catalog whose `loadTable` fails with `error`.
    #[derive(Debug)]
    struct RefusingCatalog(IcebergError);

    #[async_trait]
    impl SendCatalogClient for RefusingCatalog {
        async fn list_namespaces(&self) -> fluree_db_iceberg::Result<Vec<String>> {
            Ok(Vec::new())
        }
        async fn list_tables(&self, _namespace: &str) -> fluree_db_iceberg::Result<Vec<String>> {
            Ok(Vec::new())
        }
        async fn load_table(
            &self,
            _table_id: &TableIdentifier,
            _request_credentials: bool,
        ) -> fluree_db_iceberg::Result<LoadTableResponse> {
            Err(self.0.clone())
        }
    }

    /// Every typed refusal a storage step can raise, as the store raises it.
    fn typed_storage_refusals() -> Vec<IcebergError> {
        use fluree_db_iceberg::HostIdentityKind as K;
        vec![
            IcebergError::StorageAccessDenied {
                scheme: "s3",
                bucket: "lake".to_string(),
                key: "wh/t/data/f.parquet".to_string(),
                region: Some("us-east-2".to_string()),
                message: "AccessDenied ... no identity-based policy allows".to_string(),
            },
            IcebergError::StorageAccessDenied {
                scheme: "gs",
                bucket: "lake".to_string(),
                key: "wh/t/data/f.parquet".to_string(),
                region: None,
                message: "403 Forbidden".to_string(),
            },
            IcebergError::CatalogCredentialsNotVended {
                catalog_uri: "https://cat.example/v1".to_string(),
            },
            IcebergError::CatalogAccessDenied {
                table: "Glue table demo.orders".to_string(),
                message: "Glue GetTable: AccessDeniedException".to_string(),
            },
            IcebergError::CatalogQuotaProjectRequired {
                table: "db.events".to_string(),
            },
            IcebergError::GoogleTokenExchange {
                stage: fluree_db_iceberg::GoogleTokenStage::Impersonation,
                status: Some(403),
                reason: Some("PERMISSION_DENIED".to_string()),
            },
            IcebergError::GoogleCredentialsInvalid("external_account.config.token_url".to_string()),
            IcebergError::HostIdentityRefused {
                kind: K::GoogleApplicationDefault,
            },
            IcebergError::GoogleTokenHostRefused {
                kind: K::GoogleMetadata,
                host: "attacker.example".to_string(),
            },
            IcebergError::AmbientBucketRefused {
                bucket: "stack-internal".to_string(),
            },
            IcebergError::AmbientEndpointRefused {
                endpoint: "https://stack-internal.s3.us-east-1.amazonaws.com".to_string(),
            },
            IcebergError::SchemeNotServed {
                path: "gs://lake/wh/t/data/f.parquet".to_string(),
                scheme: "gs".to_string(),
                identity: "the host's ambient AWS identity".to_string(),
                served: "s3:// and s3a://".to_string(),
            },
            IcebergError::LocalLocationFromCatalog {
                location: "file:///etc/wh/t/metadata/v1.metadata.json".to_string(),
            },
        ]
    }

    /// The deferred builder hands the read that forced it the store's own
    /// error, so a lazy read reports every typed refusal exactly as the eager
    /// arm does: the same message, wire code and status. Run through the real
    /// builder and `LazyS3Storage`, from both of its failure points (the
    /// catalog's `loadTable`, and the storage step when the catalog vends
    /// nothing), and converted where a scan converts a read's error.
    #[tokio::test]
    async fn every_typed_refusal_reads_the_same_on_the_lazy_path_as_the_eager() {
        let loc = "s3://lake/wh/t/metadata/v1.metadata.json";
        let io = IoConfig::default();
        let plan = rest_plan("https://cat.example/v1", &io, loc).await;
        let lazy_read = |catalog: Arc<dyn SendCatalogClient>, catalog_vends: bool| {
            let builder = deferred_storage_builder(
                catalog,
                catalog_vends,
                Arc::new(R2rmlCache::new(4, 4)),
                Arc::new(super::super::catalog_session::IcebergCatalogSession::default()),
                TableIdentifier::new("ns", "t"),
                "lt".to_string(),
                "xq".to_string(),
                plan.clone(),
                loc.to_string(),
            );
            async move {
                let storage = LazyS3Storage::deferred(builder);
                let error = SendIcebergStorage::read(&storage, "s3://lake/wh/t/data/f.parquet")
                    .await
                    .expect_err("the build fails");
                storage_query_error("Failed to read Parquet file 'f.parquet'", error)
            }
        };
        let shown = |error: QueryError| {
            let api = crate::ApiError::Query(error);
            (api.to_string(), api.error_type(), api.status_code())
        };

        let mut cases: Vec<(IcebergError, QueryError)> = Vec::new();
        for refusal in typed_storage_refusals() {
            let lazy = lazy_read(Arc::new(RefusingCatalog(refusal.clone())), true).await;
            cases.push((refusal, lazy));
        }
        // A catalog that never vends, read by a plan that needs vended
        // credentials: the storage step itself refuses.
        let never_vends = lazy_read(
            Arc::new(RefusingCatalog(IcebergError::Catalog("unused".to_string()))),
            false,
        )
        .await;
        cases.push((
            IcebergError::CatalogCredentialsNotVended {
                catalog_uri: "https://cat.example/v1".to_string(),
            },
            never_vends,
        ));

        // An error of no type of its own is internal on both paths, and the
        // lazy one still names the step that failed.
        let unreachable = IcebergError::Http("connection refused".to_string());
        let (message, _, status) =
            shown(lazy_read(Arc::new(RefusingCatalog(unreachable.clone())), true).await);
        assert_eq!(status, 500);
        assert!(
            message.contains("Failed to load table from catalog"),
            "{message}"
        );
        assert!(message.contains("connection refused"), "{message}");
        assert!(!super::super::iceberg_catalog::is_typed_storage_error(
            &unreachable
        ));

        for (refusal, lazy) in cases {
            assert!(
                super::super::iceberg_catalog::is_typed_storage_error(&refusal),
                "{refusal:?}"
            );
            let what = format!("{refusal:?}");
            let eager = shown(storage_query_error(
                "Failed to load table from catalog",
                refusal,
            ));
            let lazy = shown(lazy);
            assert_eq!(lazy, eager, "{what}");
            assert_ne!(lazy.2, 500, "{what} was flattened to an internal error");
        }
        // The ambient-AWS restrictions name what they refused.
        for (refusal, named) in [
            (
                IcebergError::AmbientBucketRefused {
                    bucket: "stack-internal".to_string(),
                },
                "stack-internal",
            ),
            (
                IcebergError::AmbientEndpointRefused {
                    endpoint: "https://stack-internal.s3.us-east-1.amazonaws.com".to_string(),
                },
                "https://stack-internal.s3.us-east-1.amazonaws.com",
            ),
        ] {
            let (message, code, status) =
                shown(lazy_read(Arc::new(RefusingCatalog(refusal)), true).await);
            assert!(message.contains(named), "{message}");
            assert_eq!(code, fluree_vocab::errors::HOST_IDENTITY_REFUSED);
            assert_eq!(status, 403);
        }
    }

    /// An R2RML mapping for the registration tests below, which are about the
    /// source's storage, not its mapping.
    const STORAGE_TEST_MAPPING: &str = r#"
        @prefix rr: <http://www.w3.org/ns/r2rml#> .
        @prefix ex: <http://example.org/> .
        <http://example.org/mapping#T>
            a rr:TriplesMap ;
            rr:logicalTable [ rr:tableName "t" ] ;
            rr:subjectMap [ rr:template "http://example.org/t/{id}" ] ;
            rr:predicateObjectMap [ rr:predicate ex:v ; rr:objectMap [ rr:column "v" ] ] .
    "#;

    /// `iceberg` registered with [`STORAGE_TEST_MAPPING`].
    fn mapped(iceberg: crate::graph_source::config::IcebergCreateConfig) -> R2rmlCreateConfig {
        R2rmlCreateConfig {
            iceberg,
            mapping: crate::graph_source::config::R2rmlMappingInput::Content(
                STORAGE_TEST_MAPPING.to_string(),
            ),
            mapping_media_type: Some("text/turtle".to_string()),
        }
    }

    /// A Direct source's storage is decided at registration: one the
    /// instance's policy refuses (or its identity cannot serve) fails to
    /// register with the typed error a query would report, and nothing is
    /// published, the mapping included. Storage the policy allows registers.
    #[tokio::test]
    async fn a_direct_source_whose_storage_is_refused_is_not_registered() {
        use crate::graph_source::config::{
            IcebergConnectionConfig, IcebergCreateConfig, R2rmlCreateConfig,
        };
        use fluree_db_iceberg::HostIdentityPolicy;
        let direct = |name: &str, location: &str| IcebergCreateConfig::new_direct(name, location);
        let redirected = {
            let mut config = direct("gs-redirected", "s3://lake/wh/t");
            config.connection = IcebergConnectionConfig::direct("s3://lake/wh/t")
                .with_s3_endpoint("https://stack-internal.s3.us-east-1.amazonaws.com")
                .with_s3_path_style(true);
            config
        };
        // A Google identity serves gs:// only.
        let google_on_s3 = {
            let mut config = direct("gs-unserved", "s3://lake/wh/t");
            config.connection = IcebergConnectionConfig::direct("s3://lake/wh/t")
                .with_storage_auth(fluree_db_iceberg::StorageAuth::Google {
                    credentials: fluree_db_iceberg::auth::GoogleCredentials::Metadata,
                    quota_project: None,
                });
            config
        };
        let lake_only = || HostIdentityPolicy::parse(None, Some("lake")).unwrap();
        let cases = [
            (
                HostIdentityPolicy::deny_all(),
                direct("gs-no-aws", "s3://lake/wh/t"),
                fluree_vocab::errors::HOST_IDENTITY_REFUSED,
                "aws",
            ),
            (
                lake_only(),
                direct("gs-off-allowlist", "s3://stack-internal/wh/t"),
                fluree_vocab::errors::HOST_IDENTITY_REFUSED,
                "stack-internal",
            ),
            (
                lake_only(),
                redirected,
                fluree_vocab::errors::HOST_IDENTITY_REFUSED,
                "stack-internal.s3.us-east-1.amazonaws.com",
            ),
            (
                HostIdentityPolicy::allow_all(),
                google_on_s3,
                fluree_vocab::errors::STORAGE_SCHEME_NOT_SERVED,
                "s3://lake/wh/t",
            ),
        ];
        for (policy, config, code, named) in cases {
            let fluree = crate::FlureeBuilder::memory()
                .build_memory()
                .with_host_identity_policy(policy);
            let id = config.graph_source_id();
            let err = fluree
                .create_r2rml_graph_source(mapped(config))
                .await
                .map(|_| ())
                .expect_err("the source's storage is refused");
            assert_eq!(err.error_type(), code, "{id}: {err}");
            assert!(err.to_string().contains(named), "{id}: {err}");
            assert!(
                fluree
                    .nameservice()
                    .lookup_graph_source(&id)
                    .await
                    .unwrap()
                    .is_none(),
                "{id} was published"
            );
        }

        // The refusal is a 403, and nothing is published.
        let mapping = STORAGE_TEST_MAPPING;
        let closed = crate::FlureeBuilder::memory()
            .build_memory()
            .with_host_identity_policy(HostIdentityPolicy::deny_all());
        let mut r2rml = R2rmlCreateConfig::new_direct("gs-r2rml-no-aws", "s3://lake/wh/t", mapping);
        r2rml.mapping_media_type = Some("text/turtle".to_string());
        let err = closed
            .create_r2rml_graph_source(r2rml)
            .await
            .map(|_| ())
            .expect_err("the policy refuses ambient AWS");
        assert_eq!(err.status_code(), 403, "{err}");
        assert_eq!(
            err.error_type(),
            fluree_vocab::errors::HOST_IDENTITY_REFUSED
        );
        assert!(closed
            .nameservice()
            .lookup_graph_source("gs-r2rml-no-aws:main")
            .await
            .unwrap()
            .is_none());

        // Storage the policy allows registers.
        let open = crate::FlureeBuilder::memory()
            .build_memory()
            .with_host_identity_policy(lake_only());
        open.create_r2rml_graph_source(mapped(direct("gs-allowed", "s3://lake/wh/t")))
            .await
            .expect("the policy allows the bucket");
        assert!(open
            .nameservice()
            .lookup_graph_source("gs-allowed:main")
            .await
            .unwrap()
            .is_some());
    }

    /// A Direct table on `gs://` registers when its storage identity reads
    /// `gs://` (a Google identity of its own), by the engine's one location
    /// rule; one whose identity cannot read it is refused at registration.
    #[tokio::test]
    async fn a_direct_gcs_source_registers_when_its_identity_reads_gcs() {
        use crate::graph_source::config::{IcebergConnectionConfig, IcebergCreateConfig};
        let fluree = crate::FlureeBuilder::memory().build_memory();
        let on_gcs = |name: &str| {
            let mut config = IcebergCreateConfig::new_direct(name, "gs://lake/wh/t");
            config.connection = IcebergConnectionConfig::direct("gs://lake/wh/t");
            config
        };
        // A key in a variable that is never set: nothing to mint at
        // registration, so the identity is proven at query time.
        let mut google = on_gcs("gs-gcs-google");
        google.connection =
            google
                .connection
                .with_storage_auth(fluree_db_iceberg::StorageAuth::Google {
                    credentials: fluree_db_iceberg::auth::GoogleCredentials::ServiceAccount {
                        key: fluree_db_iceberg::ConfigValue::from_env(
                            "FLUREE_TEST_GCS_SA_KEY_NEVER_SET",
                        ),
                    },
                    quota_project: None,
                });
        fluree
            .create_r2rml_graph_source(mapped(google))
            .await
            .expect("a Google identity reads gs://");
        // The host's AWS identity reads gs:// only through the GCS interop
        // endpoint.
        let err = fluree
            .create_r2rml_graph_source(mapped(on_gcs("gs-gcs-ambient")))
            .await
            .map(|_| ())
            .expect_err("ambient AWS does not read gs://");
        assert!(err.to_string().contains("io.storage_auth"), "{err}");
    }

    #[tokio::test]
    async fn no_inline_metadata_falls_back_to_storage_read() {
        let cache = R2rmlCache::new(4, 4);
        let loc = "s3://bucket/warehouse/u/metadata/v1.metadata.json";
        let reads = Arc::new(AtomicUsize::new(0));
        let storage = CountingStorage {
            body: bytes::Bytes::from(sample_metadata_json("s3://bucket/warehouse/u")),
            reads: Arc::clone(&reads),
        };

        // No inline metadata and an empty in-memory cache: resolution must reach
        // storage. A unique temp dir keeps the disk cache a guaranteed miss (or a
        // no-op when disk caching is disabled), so the resolution proceeds to the
        // object read regardless of the ambient disk-cache setting.
        let (disk, dir) = tmp_disk_cache("fallback");
        let (out, _) = resolve_table_metadata(
            &cache,
            &storage,
            loc,
            None,
            None,
            &disk,
            &StorageScope::shared(),
        )
        .await
        .expect("fallback resolves via the storage read");
        assert_eq!(out.location, "s3://bucket/warehouse/u");
        assert_eq!(
            reads.load(Ordering::SeqCst),
            1,
            "fallback path must perform exactly one storage read"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Metadata storage whose body can be replaced (the table written again at
    /// its location), counting reads.
    #[derive(Debug)]
    struct ReplaceableStorage {
        body: std::sync::Mutex<bytes::Bytes>,
        reads: AtomicUsize,
    }

    impl ReplaceableStorage {
        fn holding(location: &str) -> Self {
            Self {
                body: std::sync::Mutex::new(sample_metadata_json(location).into()),
                reads: AtomicUsize::new(0),
            }
        }
        fn replace(&self, location: &str) {
            *self.body.lock().unwrap() = sample_metadata_json(location).into();
        }
        fn reads(&self) -> usize {
            self.reads.load(Ordering::SeqCst)
        }
    }

    #[async_trait::async_trait]
    impl SendIcebergStorage for ReplaceableStorage {
        async fn read(&self, _path: &str) -> IcebergResult<bytes::Bytes> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            Ok(self.body.lock().unwrap().clone())
        }
        async fn read_range(
            &self,
            _path: &str,
            _range: std::ops::Range<u64>,
        ) -> IcebergResult<bytes::Bytes> {
            unreachable!("resolve_table_metadata reads whole objects, not ranges")
        }
        async fn file_size(&self, _path: &str) -> IcebergResult<u64> {
            unreachable!("resolve_table_metadata does not stat")
        }
    }

    /// A catalog's metadata name is unique, so a warm resolution reads
    /// nothing: in this process from memory, in a new one from disk.
    #[tokio::test]
    async fn a_unique_metadata_name_is_served_warm_without_a_read() {
        let loc = "s3://bucket/warehouse/w/metadata/00003-8702ccae-5df6-4e60-885e-6598cec45671.metadata.json";
        let storage = ReplaceableStorage::holding("s3://bucket/warehouse/w");
        let (disk, dir) = tmp_disk_cache("unique-warm");
        let shared = StorageScope::shared();
        let cache = R2rmlCache::new(4, 4);
        let (first, key) =
            resolve_table_metadata(&cache, &storage, loc, None, None, &disk, &shared)
                .await
                .unwrap();
        assert_eq!(storage.reads(), 1);
        assert_eq!(key.as_key(), loc, "keyed by the location alone");
        let (warm, _) = resolve_table_metadata(&cache, &storage, loc, None, None, &disk, &shared)
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&first, &warm));
        assert_eq!(storage.reads(), 1, "a warm read reads nothing");
        if crate::graph_source::disk_catalog_cache::disk_catalog_cache_enabled() {
            let fresh = R2rmlCache::new(4, 4);
            let (cold, _) =
                resolve_table_metadata(&fresh, &storage, loc, None, None, &disk, &shared)
                    .await
                    .unwrap();
            assert_eq!(cold.location, "s3://bucket/warehouse/w");
            assert_eq!(storage.reads(), 1, "a new process is served from disk");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A path-based table's metadata name (`v1.metadata.json`) is reused when
    /// the table is written again at its location. Every resolution reads it,
    /// and the caches key it by what it holds: the parse is skipped while the
    /// content is the same, and the new table is never served the old one's
    /// metadata, in this process or the next.
    #[tokio::test]
    async fn a_reused_metadata_name_is_read_every_time_and_keyed_by_what_it_holds() {
        let loc = "file:///w/db/people/metadata/v1.metadata.json";
        let storage = ReplaceableStorage::holding("file:///w/first");
        let (disk, dir) = tmp_disk_cache("reused-name");
        let shared = StorageScope::shared();
        let cache = R2rmlCache::new(4, 4);

        let (first, first_key) =
            resolve_table_metadata(&cache, &storage, loc, None, None, &disk, &shared)
                .await
                .unwrap();
        assert_eq!(first.location, "file:///w/first");
        let (again, again_key) =
            resolve_table_metadata(&cache, &storage, loc, None, None, &disk, &shared)
                .await
                .unwrap();
        assert_eq!(storage.reads(), 2, "the name alone cannot be trusted");
        assert!(
            Arc::ptr_eq(&first, &again),
            "the same content is not parsed again"
        );
        assert_eq!(first_key, again_key);

        storage.replace("file:///w/second");
        let (second, second_key) =
            resolve_table_metadata(&cache, &storage, loc, None, None, &disk, &shared)
                .await
                .unwrap();
        assert_eq!(
            second.location, "file:///w/second",
            "the table written again was served the metadata of the one it replaced"
        );
        assert_ne!(first_key, second_key);

        // A new process with the same cache directory reads the new table too.
        let (cold, _) = resolve_table_metadata(
            &R2rmlCache::new(4, 4),
            &storage,
            loc,
            None,
            None,
            &disk,
            &shared,
        )
        .await
        .unwrap();
        assert_eq!(cold.location, "file:///w/second");

        // What a pointer recorded is served as recorded (its TTL bounds that),
        // and a key for another location is not taken for this one.
        let (pinned, _) = resolve_table_metadata(
            &cache,
            &storage,
            loc,
            Some(&first_key),
            None,
            &disk,
            &shared,
        )
        .await
        .unwrap();
        assert_eq!(pinned.location, "file:///w/first");
        let elsewhere = MetadataKey::for_test("file:///w/other/metadata/v1.metadata.json");
        let (unpinned, _) = resolve_table_metadata(
            &cache,
            &storage,
            loc,
            Some(&elsewhere),
            None,
            &disk,
            &shared,
        )
        .await
        .unwrap();
        assert_eq!(unpinned.location, "file:///w/second");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The registration probe stops at its budget, reporting how far it got,
    /// rather than holding the map request open; given room, the same catalog
    /// answers and the table loads, so the budget is what stopped it.
    #[tokio::test]
    async fn the_registration_probe_stops_at_its_budget() {
        use std::time::{Duration, Instant};
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        // How long the catalog takes to answer. The probe's budget is far
        // below it, and the margin is wide on purpose: building the catalog
        // client runs before the budget's timer can fire, and on a loaded
        // machine that alone has taken over a second.
        const CATALOG_DELAY: Duration = Duration::from_secs(5);

        let metadata_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/iceberg/silver/people/metadata");
        let current = std::fs::read_dir(&metadata_dir)
            .expect("people metadata dir")
            .map(|e| e.expect("entry").path())
            .filter(|p| p.to_string_lossy().ends_with(".metadata.json"))
            .max()
            .expect("a metadata file");
        let metadata: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&current).expect("read")).expect("parse");
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/config"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/v1/namespaces/silver/tables/people"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_delay(CATALOG_DELAY)
                    .set_body_json(json!({
                        "metadata-location": format!(
                            "s3://fixture-bucket/silver/people/metadata/{}",
                            current.file_name().unwrap().to_string_lossy()
                        ),
                        "metadata": metadata,
                    })),
            )
            .mount(&server)
            .await;

        let fluree = crate::FlureeBuilder::memory().build_memory();
        // Registration probes before it publishes: no record is needed.
        let iceberg = R2rmlCreateConfig::new("slow-catalog", server.uri(), "silver.people", "")
            .with_vended_credentials(false)
            .with_s3_region("us-east-1")
            .to_iceberg_gs_config("unused-mapping-address");
        let json = iceberg.to_json().expect("serialize");
        let config = SourceConfig {
            json: &json,
            iceberg: &iceberg,
        };
        let tables = vec!["silver.people".to_string()];

        let started = Instant::now();
        let probe = fluree
            .probe_tables_within(
                "slow-catalog:main",
                config,
                &tables,
                false,
                Duration::from_millis(100),
            )
            .await;
        assert!(
            matches!(
                probe.check,
                ConnectionCheck::TimedOut {
                    loaded: 0,
                    total: 1,
                    ..
                }
            ),
            "{:?}",
            probe.check
        );
        assert!(probe.loaded.is_empty());
        assert!(
            started.elapsed() < CATALOG_DELAY / 2,
            "the probe returned at its budget, not at the catalog's answer: {:?}",
            started.elapsed()
        );

        let probe = fluree
            .probe_tables_within(
                "slow-catalog:main",
                config,
                &tables,
                false,
                Duration::from_secs(10),
            )
            .await;
        assert!(
            matches!(probe.check, ConnectionCheck::Verified),
            "{:?}",
            probe.check
        );
        // What loaded is kept for the checks that need its schema.
        assert!(probe.loaded.contains_key("silver.people"));
    }

    // ── ORDERING-TRAP GUARD: catalog_client_cache_key must fingerprint the RAW,
    //    reference-bearing config, NOT a hydrated one. ──

    #[derive(Debug)]
    struct FixedResolver(&'static str);

    #[async_trait]
    impl fluree_db_iceberg::SecretResolver for FixedResolver {
        async fn resolve_secret(
            &self,
            _secret_ref: &str,
        ) -> std::result::Result<String, fluree_db_iceberg::SecretResolveError> {
            Ok(self.0.to_string())
        }
    }

    fn oauth2_auth(
        client_secret: fluree_db_iceberg::ConfigValue,
    ) -> fluree_db_iceberg::auth::AuthConfig {
        fluree_db_iceberg::auth::AuthConfig::OAuth2ClientCredentials {
            token_url: "https://c.example.com/token".to_string(),
            client_id: fluree_db_iceberg::ConfigValue::literal("svc"),
            client_secret,
            scope: None,
            audience: None,
        }
    }

    fn gs_config_json(auth: fluree_db_iceberg::auth::AuthConfig) -> String {
        use fluree_db_iceberg::config::{CatalogConfig, IoConfig, TableConfig};
        fluree_db_iceberg::IcebergGsConfig {
            catalog: CatalogConfig::Rest {
                catalog_type: "rest".to_string(),
                uri: "https://c.example.com".to_string(),
                auth,
                warehouse: None,
            },
            table: TableConfig::Identifier("ns.t".to_string()),
            io: IoConfig::default(),
            mapping: None,
            // This fixture exercises auth fingerprinting, not CDC semantics, so the
            // materialization options stay absent (their serde defaults).
            delete: None,
            order_by: None,
            model: None,
            model_instance: None,
            default_allow: None,
        }
        .to_json()
        .unwrap()
    }

    /// The client cache is shared by every clone of a `Fluree`, so a client built
    /// under one identity context (AWS subject, host-identity policy) must never
    /// be handed to another.
    #[test]
    fn the_client_cache_key_is_scoped_by_identity_context() {
        #[derive(Debug)]
        struct Subject(&'static str);
        #[async_trait]
        impl fluree_db_iceberg::AwsSubjectCredentials for Subject {
            fn principal_key(&self) -> String {
                self.0.to_string()
            }
            async fn credentials(
                &self,
            ) -> fluree_db_iceberg::Result<fluree_db_iceberg::AwsCredentials> {
                Err(IcebergError::Credential("unused".to_string()))
            }
            fn region(&self) -> Option<String> {
                None
            }
        }
        let raw = gs_config_json(oauth2_auth(fluree_db_iceberg::ConfigValue::literal("s")));
        let subject = |key: &'static str| fluree_db_iceberg::IdentityContext {
            aws_subject: Some(Arc::new(Subject(key))),
            ..Default::default()
        };
        let keys = [
            fluree_db_iceberg::IdentityContext::default(),
            fluree_db_iceberg::IdentityContext {
                policy: fluree_db_iceberg::HostIdentityPolicy::deny_all(),
                ..Default::default()
            },
            subject("tenant-a"),
            subject("tenant-b"),
        ]
        .map(|identity| catalog_client_cache_key("gs-1", &raw, &identity));
        for (i, a) in keys.iter().enumerate() {
            for b in &keys[i + 1..] {
                assert_ne!(a, b);
            }
        }
        assert_eq!(
            catalog_client_cache_key("gs-1", &raw, &subject("tenant-a")),
            keys[2],
            "the same context keys the same client"
        );
    }

    /// Two clones of one `Fluree` share its client cache, so a clone with
    /// another AWS subject, or another host-identity policy, must get a client
    /// of its own; the same context gets the cached one back.
    #[tokio::test]
    async fn clones_with_other_identity_contexts_never_share_a_catalog_client() {
        use fluree_db_iceberg::auth::AuthConfig;
        use fluree_db_iceberg::HostIdentityPolicy;
        #[derive(Debug)]
        struct Subject(&'static str);
        #[async_trait]
        impl fluree_db_iceberg::AwsSubjectCredentials for Subject {
            fn principal_key(&self) -> String {
                self.0.to_string()
            }
            async fn credentials(
                &self,
            ) -> fluree_db_iceberg::Result<fluree_db_iceberg::AwsCredentials> {
                Err(IcebergError::Credential("unused".to_string()))
            }
            fn region(&self) -> Option<String> {
                None
            }
        }

        let raw = gs_config_json(AuthConfig::None);
        let config = IcebergGsConfig::from_json(&raw).unwrap();
        let client = |fluree: &crate::Fluree| {
            let fluree = fluree.clone();
            let (raw, config) = (raw.clone(), config.clone());
            async move {
                shared_catalog_client(&fluree, "gs-shared", &raw, &config)
                    .await
                    .unwrap()
                    .expect("a REST source has a catalog client")
            }
        };
        let same = |a: &Arc<dyn SendCatalogClient>, b: &Arc<dyn SendCatalogClient>| {
            std::ptr::addr_eq(Arc::as_ptr(a), Arc::as_ptr(b))
        };

        let base = crate::FlureeBuilder::memory().build_memory();
        let tenant_a = base.with_aws_subject_credentials(Arc::new(Subject("tenant-a")));
        let tenant_b = base.with_aws_subject_credentials(Arc::new(Subject("tenant-b")));
        let metadata_only = base.with_host_identity_policy(
            HostIdentityPolicy::parse(Some("google-metadata"), None).unwrap(),
        );
        let closed = base.with_host_identity_policy(HostIdentityPolicy::deny_all());

        let from_a = client(&tenant_a).await;
        assert!(
            same(&from_a, &client(&tenant_a).await),
            "the same context is served the cached client"
        );
        assert!(
            !same(&from_a, &client(&tenant_b).await),
            "another AWS subject"
        );
        assert!(
            !same(&from_a, &client(&base).await),
            "the host's own subject"
        );
        let from_metadata_only = client(&metadata_only).await;
        assert!(
            !same(&client(&base).await, &from_metadata_only),
            "another policy"
        );
        assert!(
            !same(&from_metadata_only, &client(&closed).await),
            "another policy"
        );
    }

    /// The query path builds its catalog client under the instance's identity
    /// context: a host identity the policy refuses is a typed 403, not an
    /// internal error, and nothing is cached for it.
    #[tokio::test]
    async fn the_query_path_builds_catalog_auth_under_the_instance_policy() {
        use fluree_db_iceberg::auth::AuthConfig;
        let fluree = crate::FlureeBuilder::memory()
            .build_memory()
            .with_host_identity_policy(fluree_db_iceberg::HostIdentityPolicy::deny_all());
        let raw = gs_config_json(AuthConfig::GoogleMetadata {
            scopes: None,
            metadata_url: None,
        });
        let config = IcebergGsConfig::from_json(&raw).unwrap();
        let err = shared_catalog_client(&fluree, "gs-policy", &raw, &config)
            .await
            .unwrap_err();
        assert!(
            matches!(&err, QueryError::HostIdentityRefused { kind, .. } if kind == "google-metadata"),
            "{err:?}"
        );
        // The same source on an instance that allows it builds (no network
        // until the first catalog request).
        let open = crate::FlureeBuilder::memory().build_memory();
        assert!(shared_catalog_client(&open, "gs-policy", &raw, &config)
            .await
            .unwrap()
            .is_some());
    }

    /// The fingerprint keys the process-wide REST client cache. It MUST be stable
    /// across secret rotations (so a warm server does one OAuth exchange per client
    /// lifetime, not one per query) — which holds ONLY because it is computed over
    /// the raw, reference-bearing config, BEFORE hydration. This test proves that
    /// discipline: fingerprinting the ref-bearing config is rotation-stable, while
    /// fingerprinting a hydrated config would re-key on every rotation.
    #[tokio::test]
    async fn secret_ref_fingerprint_is_rotation_stable() {
        use std::sync::Arc;
        let gsid = "gs-1";

        // Raw stored config carries the REFERENCE (this is `record.config` at the
        // scan site). Recomputing over it is identical even though the secret
        // behind the ref may have rotated between queries: the cache is NOT re-keyed.
        let raw = gs_config_json(oauth2_auth(fluree_db_iceberg::ConfigValue::SecretRef {
            secret_ref: "vault://cs".to_string(),
        }));
        let identity = fluree_db_iceberg::IdentityContext::default();
        let key_raw = catalog_client_cache_key(gsid, &raw, &identity);
        assert_eq!(
            catalog_client_cache_key(gsid, &raw, &identity),
            key_raw,
            "the ref-bearing fingerprint must be stable across rotations"
        );

        // Hydrate the SAME auth with two different resolver outputs (a rotation),
        // serialize the hydrated configs, and fingerprint those. They differ —
        // which is EXACTLY why hydration must run AFTER the fingerprint, never
        // before (hydrating first would re-key the client cache every rotation).
        let auth = oauth2_auth(fluree_db_iceberg::ConfigValue::SecretRef {
            secret_ref: "vault://cs".to_string(),
        });
        let r1: Arc<dyn fluree_db_iceberg::SecretResolver> = Arc::new(FixedResolver("secret-v1"));
        let r2: Arc<dyn fluree_db_iceberg::SecretResolver> = Arc::new(FixedResolver("secret-v2"));
        let hydrated_v1 = gs_config_json(auth.hydrate(Some(&r1)).await.unwrap());
        let hydrated_v2 = gs_config_json(auth.hydrate(Some(&r2)).await.unwrap());
        let key_h1 = catalog_client_cache_key(gsid, &hydrated_v1, &identity);
        let key_h2 = catalog_client_cache_key(gsid, &hydrated_v2, &identity);
        assert_ne!(
            key_h1, key_h2,
            "hydrated configs with rotated secrets differ → hydrating before the \
             fingerprint would re-key the client cache every rotation"
        );
        assert_ne!(
            key_raw, key_h1,
            "the raw ref-bearing key must differ from the hydrated key"
        );
    }

    /// fluree/db#1498: Direct mode resolves its S3 client through the query
    /// session cache, so two resolutions of the same table in one query share ONE
    /// client instead of rebuilding it (credential-chain resolution + a fresh
    /// connection pool) per scan. Direct mode never calls `store_load_table`, so
    /// nothing invalidates the cached client mid-query — the second acquisition
    /// must return the first Arc. `from_default_chain(Some(region), ..)` builds an
    /// SDK client offline (region set, ambient creds resolved lazily, no request),
    /// so this runs in CI without AWS credentials. This is the strongest seam that
    /// exercises the actual fix without a live catalog: it drives the exact helper
    /// the Direct branch now calls in both metadata-location arms.
    #[tokio::test]
    async fn direct_session_storage_reuses_arc_across_calls() {
        use crate::graph_source::catalog_session::IcebergCatalogSession;
        let session = IcebergCatalogSession::default();
        let key = IcebergCatalogSession::load_table_key("gs:main", "DW", "DIM_STORE");
        let io = IoConfig {
            vended_credentials: false,
            s3_region: Some("us-east-2".to_string()),
            ..Default::default()
        };
        let plan = plan_storage(
            &fluree_db_iceberg::config::CatalogConfig::direct("s3://bucket/t"),
            &io,
            "s3://bucket/t",
            &fluree_db_iceberg::IdentityContext::default(),
        )
        .await
        .unwrap();
        let direct = CatalogGrant::direct();

        let first = session_storage(&session, &key, &plan, &direct)
            .await
            .expect("offline SDK client construction");
        let second = session_storage(&session, &key, &plan, &direct)
            .await
            .expect("offline SDK client construction");
        assert!(
            Arc::ptr_eq(&first, &second),
            "the second Direct-mode acquisition must reuse the session-cached S3 client"
        );

        // A different table (different key) is a distinct client — the cache keys
        // per (source, table), so unrelated tables never alias one client.
        let other_key = IcebergCatalogSession::load_table_key("gs:main", "DW", "DIM_GEOGRAPHY");
        let other = session_storage(&session, &other_key, &plan, &direct)
            .await
            .expect("offline SDK client construction");
        assert!(
            !Arc::ptr_eq(&first, &other),
            "a different table must not reuse another table's cached client"
        );
    }

    #[test]
    fn listing_is_single_table_detects_metadata_child() {
        // MAJOR-3: a single Iceberg table dir has a `metadata/` child (alongside
        // `data/`); a warehouse root instead holds per-table subdirs. The former
        // must be recovered as single-table even when the leaf-name heuristic
        // misfired (suffixed dir, or a dir literally `DW.FACT_ORDER`).
        assert!(super::listing_is_single_table(&[
            "data/".to_string(),
            "metadata/".to_string(),
        ]));
        assert!(super::listing_is_single_table(&["METADATA/".to_string()]));
        // A warehouse root (only table subdirs, no metadata/ child) is NOT single.
        assert!(!super::listing_is_single_table(&[
            "fact_order.UIHGsQex/".to_string(),
            "dim_customer.AbCdEf/".to_string(),
        ]));
        assert!(!super::listing_is_single_table(&[]));
    }

    fn t(seq: i64, rows: i64) -> fluree_db_iceberg::scan::FileScanTask {
        let df = fluree_db_iceberg::manifest::DataFile {
            file_path: format!("f{seq}-{rows}.parquet"),
            file_format: fluree_db_iceberg::manifest::FileFormat::Parquet,
            record_count: rows,
            file_size_in_bytes: rows,
            partition: fluree_db_iceberg::manifest::PartitionData::default(),
            column_sizes: None,
            value_counts: None,
            null_value_counts: None,
            nan_value_counts: None,
            lower_bounds: None,
            upper_bounds: None,
            split_offsets: None,
            sort_order_id: None,
        };
        fluree_db_iceberg::scan::FileScanTask::for_whole_file(df, vec![], None)
            .with_data_sequence_number(seq)
    }

    /// The cut lands on a COMMIT boundary, never inside one. A partial commit
    /// leaves the target in a state no snapshot names, and an unnameable state
    /// cannot be checkpointed or resumed from.
    #[test]
    fn full_read_prefix_cuts_on_a_commit_boundary() {
        // commit 10: 60 rows, commit 20: 60, commit 30: 60 => 180 total
        let tasks = vec![
            t(10, 30),
            t(10, 30),
            t(20, 30),
            t(20, 30),
            t(30, 30),
            t(30, 30),
        ];

        // Budget runs out inside commit 20 -> keep all of 20, cut there.
        assert_eq!(
            super::full_read_prefix(&tasks, 70),
            super::FullReadCut::Cut(20)
        );
        // Budget runs out on the first file of commit 10 -> cut at 10.
        assert_eq!(
            super::full_read_prefix(&tasks, 10),
            super::FullReadCut::Cut(10)
        );
    }

    /// Every reason to decline to cut. Each returns `None`, meaning "read it
    /// whole" — the pre-existing behaviour.
    #[test]
    fn full_read_prefix_declines_when_a_cut_would_not_help() {
        let tasks = vec![t(10, 30), t(20, 30), t(30, 30)];

        use super::FullReadCut;
        assert_eq!(
            super::full_read_prefix(&tasks, 0),
            FullReadCut::Disabled,
            "disabled"
        );
        assert_eq!(
            super::full_read_prefix(&tasks, -1),
            FullReadCut::Disabled,
            "negative"
        );
        assert_eq!(
            super::full_read_prefix(&tasks, 90),
            FullReadCut::PlanFits,
            "already fits"
        );
        assert_eq!(
            super::full_read_prefix(&tasks, 1_000),
            FullReadCut::PlanFits,
            "budget exceeds total"
        );
        assert_eq!(
            super::full_read_prefix(&[], 10),
            FullReadCut::PlanFits,
            "no tasks"
        );

        // The budget runs out in the FINAL commit. Checkpointing at the head
        // would be the whole read with extra bookkeeping — but declining
        // outright is what livelocked a compacted table in production, so fall
        // back to the newest boundary strictly below the head instead.
        assert_eq!(
            super::full_read_prefix(&tasks, 85),
            FullReadCut::Cut(20),
            "falls back below the head commit rather than declining"
        );

        // A task with no attributable sequence cannot be ordered, so no cut is
        // safe — better an expensive honest read than a wrong checkpoint.
        let unattributed = vec![
            t(10, 30),
            fluree_db_iceberg::scan::FileScanTask::for_whole_file(
                tasks[0].data_file.clone(),
                vec![],
                None,
            ),
            t(30, 30),
        ];
        assert_eq!(
            super::full_read_prefix(&unattributed, 40),
            FullReadCut::NoSequence,
            "unknown sequence"
        );
    }

    /// A COMPACTED table is the case the old `None` return livelocked on: a
    /// compaction rewrites every file with one sequence number, so the budget
    /// always lands in the head commit and there is no boundary below it. That
    /// is genuinely uncuttable — but it must be REPORTED, not returned as a bare
    /// "declined", because an unbounded read over the novelty ceiling never
    /// commits and so repeats on every poll.
    #[test]
    fn full_read_prefix_reports_a_single_commit_table() {
        let one_commit = vec![t(7, 400_000), t(7, 400_000)];
        assert_eq!(
            super::full_read_prefix(&one_commit, 250_000),
            super::FullReadCut::SingleCommit
        );
        assert!(
            super::FullReadCut::SingleCommit.is_alarming(),
            "an uncuttable full read must be shouted about, not swallowed"
        );
        // And the two healthy outcomes must NOT be, or the log fills with noise
        // on every small read and the real signal is lost.
        assert!(!super::FullReadCut::PlanFits.is_alarming());
        assert!(!super::FullReadCut::Disabled.is_alarming());
    }

    /// The row budget has to fit under the novelty ceiling, because a pass that
    /// cannot commit defers, and a deferral discards the window's progress. The
    /// old flat 250_000 rows is ~27 MB of flakes: against the 8 MiB ceiling this
    /// deployment pins, it could never commit, so the read repeated forever.
    #[test]
    fn the_row_budget_is_derived_to_fit_the_novelty_ceiling() {
        const BYTES_PER_ROW: i64 = 108;
        let eight_mib = 8 * 1024 * 1024;

        let rows = super::rows_for_ceiling(eight_mib, BYTES_PER_ROW);
        assert!(
            rows * BYTES_PER_ROW <= eight_mib,
            "a full pass must fit the ceiling it has to commit under: \
             {rows} rows * {BYTES_PER_ROW}B > {eight_mib}B"
        );
        assert!(
            rows < 250_000,
            "the derived budget must be tighter than the flat 250_000 that could not commit"
        );

        // A generous ceiling derives a generous budget — the derivation tracks
        // the ceiling rather than clamping to some other constant.
        assert!(super::rows_for_ceiling(256 * 1024 * 1024, BYTES_PER_ROW) > rows);

        // Floors: a tiny or nonsensical ceiling still makes forward progress
        // rather than a zero-row pass that reads nothing and checkpoints nowhere.
        assert_eq!(super::rows_for_ceiling(1, BYTES_PER_ROW), 1_000);
        assert_eq!(super::rows_for_ceiling(eight_mib, 0), 1_000);
        assert_eq!(super::rows_for_ceiling(eight_mib, -5), 1_000);

        // A pass claims a QUARTER of the ceiling, not all of it — see
        // PASS_CEILING_FRACTION for why spending the whole thing disables the bound.
        assert_eq!(
            rows,
            (eight_mib / 4) / BYTES_PER_ROW,
            "a pass must budget a quarter of the ceiling"
        );
    }

    /// The regression for the way this failed IN PRODUCTION on 2026-08-18, which no
    /// unit test would have caught because the arithmetic was individually correct.
    ///
    /// Raising the ceiling 8 MiB -> 96 MiB to make the window committable also took
    /// the derived budget to ~932k rows against a 733,608-row table. The budget
    /// exceeded the table, so `full_read_prefix` answered `PlanFits`, no prefix was
    /// taken and no cursor was written — while two of four fan-out targets still
    /// could not absorb the window and kept deferring. Raising the ceiling had
    /// DISABLED the mechanism meant to drain it, and the watermark stayed frozen.
    ///
    /// So the property is not "the budget fits the ceiling" — it is "the budget is
    /// small enough to ENGAGE on the table that livelocked".
    #[test]
    fn the_budget_still_engages_on_the_table_that_livelocked() {
        const BYTES_PER_ROW: i64 = 108;
        const OBSERVED_PLAN_ROWS: i64 = 733_608;
        let ninety_six_mib = 96 * 1024 * 1024;

        let budget = super::rows_for_ceiling(ninety_six_mib, BYTES_PER_ROW);
        assert!(
            budget < OBSERVED_PLAN_ROWS,
            "the bound must still cut a {OBSERVED_PLAN_ROWS}-row plan at a 96 MiB \
             ceiling, else no prefix is taken and no cursor is ever written: \
             budget was {budget}"
        );
        // And it must still fit comfortably under the ceiling it has to commit
        // beneath, or we are back to a bound that cannot commit.
        assert!(budget * BYTES_PER_ROW <= ninety_six_mib / 4);
        // Sanity: raising the ceiling still raises the budget. The fix is a
        // fraction, not a cap that stops tracking the ceiling.
        assert!(budget > super::rows_for_ceiling(8 * 1024 * 1024, BYTES_PER_ROW));
    }

    /// The cursor route exists because the snapshot route cannot work on the only
    /// tables that need it. Note what is absent from every assertion below: any
    /// `TableMetadata`, any snapshot lookup, any retained history. That absence IS
    /// the fix — a cut named by a commit sequence survives the expiry that makes
    /// `snapshot_at_or_before_sequence` return `None` and leaves the read unbounded.
    #[test]
    fn sequence_prefix_cut_resumes_above_the_cursor_without_naming_a_snapshot() {
        use super::SeqCut;
        // commit 10: 30 rows, 20: 30, 30: 30
        let tasks = vec![t(10, 30), t(20, 30), t(30, 30)];

        // Budget runs out inside commit 20 -> keep whole commits up to 20.
        assert_eq!(
            super::sequence_prefix_cut(&tasks, 0, 50),
            Some(SeqCut::Prefix(20))
        );
        // A cursor already past commit 10 shrinks the remaining work, so the same
        // budget now covers everything left.
        assert_eq!(
            super::sequence_prefix_cut(&tasks, 10, 70),
            Some(SeqCut::Complete)
        );
        // Nothing above the cursor: COMPLETE, not stuck. Reporting a prefix here
        // would pin the snapshot watermark forever on an idle table.
        assert_eq!(
            super::sequence_prefix_cut(&tasks, 30, 10),
            Some(SeqCut::Complete)
        );
        assert_eq!(
            super::sequence_prefix_cut(&tasks, 9_999, 10),
            Some(SeqCut::Complete)
        );
        // Budget disabled means "read everything above the cursor", matching the
        // row-bound's own `0` semantics.
        assert_eq!(
            super::sequence_prefix_cut(&tasks, 0, 0),
            Some(SeqCut::Complete)
        );
    }

    /// Without a total order there is no safe cut, so the caller must fall back to
    /// the snapshot route rather than guess. `None`, not an arbitrary boundary.
    #[test]
    fn sequence_prefix_cut_declines_when_a_task_has_no_sequence() {
        let mixed = vec![
            t(10, 30),
            fluree_db_iceberg::scan::FileScanTask::for_whole_file(
                t(10, 30).data_file.clone(),
                vec![],
                None,
            ),
            t(30, 30),
        ];
        assert_eq!(super::sequence_prefix_cut(&mixed, 0, 40), None);
    }

    /// The cut never splits a commit. A target holding half a commit is a state no
    /// cursor can honestly describe, and resuming from an unnameable state is how
    /// data goes missing.
    #[test]
    fn sequence_prefix_cut_keeps_whole_commits() {
        use super::SeqCut;
        // One fat commit (100) then two small ones.
        let tasks = vec![t(10, 100), t(20, 10), t(30, 10)];
        // A budget that expires part-way through commit 10 still keeps all of it.
        assert_eq!(
            super::sequence_prefix_cut(&tasks, 0, 40),
            Some(SeqCut::Prefix(10))
        );
    }

    /// The route decision, on its own. `None` — the only answer an expired-history
    /// table can give — must become a cursor, never an unbounded read.
    #[test]
    fn an_unnameable_cut_becomes_a_cursor_and_a_retained_one_a_checkpoint() {
        use super::FullReadRoute;
        assert_eq!(super::route_full_read_cut(None, 7), FullReadRoute::Cursor);
        assert_eq!(
            super::route_full_read_cut(Some(6), 7),
            FullReadRoute::Checkpoint(6)
        );
        // The head is never a checkpoint: a watermark at `to` while the target
        // holds a prefix claims rows that were never applied.
        assert_eq!(
            super::route_full_read_cut(Some(7), 7),
            FullReadRoute::Cursor
        );
    }

    /// The budget is derived from the ceiling THIS process enforces, whichever way
    /// it was configured — not from a re-read of `FLUREE_REINDEX_MAX_BYTES`, which
    /// only one of the configuration routes sets. (Assumes
    /// `FLUREE_MATERIALIZE_MAX_ROWS_PER_PASS` is unset, as it is in CI.)
    #[tokio::test]
    async fn the_pass_budget_tracks_the_configured_ceiling() {
        let budget_at = |ceiling: usize| {
            let fluree = crate::FlureeBuilder::memory()
                .with_novelty_thresholds(1, ceiling)
                .build_memory();
            super::FlureeR2rmlProvider::new(&fluree).pass_row_budget()
        };
        let small = 8 * 1024 * 1024;
        let large = 256 * 1024 * 1024;
        assert_eq!(
            budget_at(small),
            super::rows_for_ceiling(small as i64, super::flake_bytes_per_row())
        );
        assert!(
            budget_at(large) > budget_at(small),
            "a builder-configured ceiling must move the budget; a fixed default \
             would mean the env var is still the only route that counts"
        );
    }

    /// A time pin must not be answered from REST cross-query caches that predate
    /// it. Both layers are seeded with metadata whose current snapshot is 1
    /// (committed at 1000 ms) and the catalog is unreachable, so reaching the
    /// catalog surfaces as a load error: a pin the cached metadata cannot answer
    /// has to go there, while an unpinned read and a pin it can answer are
    /// served from cache.
    #[tokio::test]
    async fn time_pinned_rest_read_bypasses_caches_too_stale_for_the_pin() {
        use crate::graph_source::catalog_session::{CachedLoadTable, IcebergCatalogSession};
        use fluree_db_iceberg::config::{CatalogConfig, IoConfig, TableConfig};

        let fluree = crate::FlureeBuilder::memory().build_memory();
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let config = fluree_db_iceberg::IcebergGsConfig {
            catalog: CatalogConfig::Rest {
                catalog_type: "rest".to_string(),
                uri: "http://127.0.0.1:1".to_string(),
                auth: fluree_db_iceberg::auth::AuthConfig::None,
                warehouse: None,
            },
            table: TableConfig::Identifier("ns.t".to_string()),
            io: IoConfig::default(),
            mapping: None,
            delete: None,
            order_by: None,
            model: None,
            model_instance: None,
            default_allow: None,
        }
        .to_json()
        .unwrap();

        let old_loc = format!(
            "s3://b/t-{nanos}/metadata/00001-8702ccae-5df6-4e60-885e-6598cec45671.metadata.json"
        );
        let old_key = MetadataKey::by_name(&old_loc).unwrap();
        let old_metadata = TableMetadata::from_json_str(
            &json!({
                "format-version": 2,
                "location": "s3://b/t",
                "last-sequence-number": 1,
                "last-updated-ms": 1000,
                "last-column-id": 1,
                "current-schema-id": 0,
                "schemas": [],
                "current-snapshot-id": 1,
                "snapshots": [{
                    "snapshot-id": 1,
                    "sequence-number": 1,
                    "timestamp-ms": 1000,
                    "manifest-list": "s3://b/t/snap-1.avro",
                    "summary": {"operation": "append"},
                }],
                "snapshot-log": [{"snapshot-id": 1, "timestamp-ms": 1000}],
                "default-spec-id": 0,
                "partition-specs": [],
                "last-partition-id": 0,
                "sort-orders": [],
                "default-sort-order-id": 0,
                "properties": {}
            })
            .to_string(),
        )
        .unwrap();
        // The scope a vended read of this REST source plans (what the pointer
        // rung keys the metadata layer by).
        let plan = plan_storage(
            &IcebergGsConfig::from_json(&config).unwrap().catalog,
            &IcebergGsConfig::from_json(&config).unwrap().storage_io(),
            &old_loc,
            fluree.identity_context(),
        )
        .await
        .unwrap();
        fluree
            .r2rml_cache()
            .put_metadata(plan.scope(), &old_key, Arc::new(old_metadata))
            .await;

        let mut sources = Vec::new();
        for layer in ["pointer", "loadtable"] {
            let name = format!("pin-rider-{layer}-{}-{nanos}", std::process::id());
            fluree
                .publisher()
                .unwrap()
                .publish_graph_source(&name, "main", GraphSourceType::Iceberg, &config, &[])
                .await
                .unwrap();
            let gs_id = format!("{name}:main");
            // The caches that outlive a query are keyed by the source's config too.
            let lt_key = cross_query_key(
                &IcebergCatalogSession::load_table_key(&gs_id, "ns", "t"),
                &config,
                fluree.identity_context(),
            );
            sources.push((layer, gs_id, lt_key));
        }
        let (_, pointer_gs, pointer_key) = &sources[0];
        let (_, loadtable_gs, loadtable_key) = &sources[1];
        let provider = FlureeR2rmlProvider::new(&fluree);
        provider
            .catalog_disk_cache()
            .put_metadata_location(pointer_key, &old_key, 1000);
        fluree.r2rml_cache().put_rest_load_table(
            loadtable_key.clone(),
            Arc::new(CachedLoadTable::from_response(&vended_response(
                &old_loc, true,
            ))),
        );

        // One provider per read, as per query: the session pin must not carry.
        let read = |gs_id: String, pin: Option<SourceTime>| {
            let fluree = &fluree;
            async move {
                let provider = FlureeR2rmlProvider::new(fluree);
                if let Some(pin) = pin {
                    provider.pin_source_time(&gs_id, pin).unwrap();
                }
                provider
                    .load_table_context(&gs_id, "ns.t")
                    .await
                    .map(|ctx| ctx.metadata_key.location().to_string())
                    .map_err(|e| e.to_string())
            }
        };
        let went_to_catalog =
            |outcome: std::result::Result<String, String>, what: &str| match outcome {
                Err(e) => assert!(
                    e.contains("Failed to load table from catalog"),
                    "{what}: expected a catalog load, got {e}"
                ),
                Ok(loc) => panic!("{what}: served {loc} from a cache too stale for the pin"),
            };

        for (pin, what) in [
            (
                SourceTime::AsOfTimestampMs(2500),
                "pointer, as-of past cached",
            ),
            (SourceTime::SnapshotId(2), "pointer, snapshot id not cached"),
        ] {
            went_to_catalog(read(pointer_gs.clone(), Some(pin)).await, what);
        }
        for pin in [SourceTime::AsOfTimestampMs(500), SourceTime::SnapshotId(1)] {
            assert_eq!(
                read(pointer_gs.clone(), Some(pin)).await,
                Ok(old_loc.clone()),
                "pointer: {pin:?} is answerable from the cached metadata"
            );
        }
        assert_eq!(read(pointer_gs.clone(), None).await, Ok(old_loc.clone()));

        for pin in [SourceTime::AsOfTimestampMs(500), SourceTime::SnapshotId(1)] {
            went_to_catalog(
                read(loadtable_gs.clone(), Some(pin)).await,
                &format!("loadTable cache, {pin:?}"),
            );
        }
        assert_eq!(read(loadtable_gs.clone(), None).await, Ok(old_loc.clone()));
    }

    /// Two sources whose catalogs grant different identities, naming one table
    /// location, never share what the query path cached for it: the pointer
    /// rung serves the metadata, and the COUNT(*) shortcut its manifest stats,
    /// only to the identity that read them. (The catalog is unreachable, so a
    /// miss is a catalog load that fails, and a hit needs no network.)
    #[tokio::test]
    async fn two_identities_naming_one_table_never_share_its_cached_metadata_or_count() {
        use crate::graph_source::catalog_session::IcebergCatalogSession;
        use fluree_db_iceberg::config::{CatalogConfig, IoConfig, TableConfig};

        let fluree = crate::FlureeBuilder::memory().build_memory();
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let config_as = |token: &str| {
            fluree_db_iceberg::IcebergGsConfig {
                catalog: CatalogConfig::Rest {
                    catalog_type: "rest".to_string(),
                    uri: "http://127.0.0.1:1".to_string(),
                    auth: fluree_db_iceberg::auth::AuthConfig::Bearer {
                        token: fluree_db_iceberg::ConfigValue::literal(token),
                    },
                    warehouse: None,
                },
                table: TableConfig::Identifier("ns.t".to_string()),
                io: IoConfig::default(),
                mapping: None,
                delete: None,
                order_by: None,
                model: None,
                model_instance: None,
                default_allow: None,
            }
            .to_json()
            .unwrap()
        };
        let loc = format!("s3://b/shared-{nanos}/metadata/00001-8702ccae-5df6-4e60-885e-6598cec45671.metadata.json");
        let key = MetadataKey::by_name(&loc).unwrap();
        let metadata = Arc::new(
            TableMetadata::from_json_str(
                &json!({
                    "format-version": 2,
                    "location": "s3://b/shared",
                    "last-sequence-number": 1,
                    "last-updated-ms": 1000,
                    "last-column-id": 1,
                    "current-schema-id": 0,
                    "schemas": [{"type": "struct", "schema-id": 0, "fields": [
                        {"id": 1, "name": "id", "required": true, "type": "long"}
                    ]}],
                    "current-snapshot-id": 1,
                    "snapshots": [{
                        "snapshot-id": 1,
                        "sequence-number": 1,
                        "timestamp-ms": 1000,
                        "manifest-list": "s3://b/shared/snap-1.avro",
                        "summary": {"operation": "append"},
                    }],
                    "snapshot-log": [{"snapshot-id": 1, "timestamp-ms": 1000}],
                    "default-spec-id": 0,
                    "partition-specs": [],
                    "last-partition-id": 0,
                    "sort-orders": [],
                    "default-sort-order-id": 0,
                    "properties": {}
                })
                .to_string(),
            )
            .unwrap(),
        );

        let provider = FlureeR2rmlProvider::new(&fluree);
        let mut sources = Vec::new();
        for who in ["alice", "bob"] {
            let config = config_as(who);
            let name = format!("shared-{who}-{}-{nanos}", std::process::id());
            fluree
                .publisher()
                .unwrap()
                .publish_graph_source(&name, "main", GraphSourceType::Iceberg, &config, &[])
                .await
                .unwrap();
            let gs_id = format!("{name}:main");
            let xq_key = cross_query_key(
                &IcebergCatalogSession::load_table_key(&gs_id, "ns", "t"),
                &config,
                fluree.identity_context(),
            );
            // Both catalogs point at the same metadata.
            provider
                .catalog_disk_cache()
                .put_metadata_location(&xq_key, &key, 1000);
            let parsed = IcebergGsConfig::from_json(&config).unwrap();
            let plan = plan_storage(
                &parsed.catalog,
                &parsed.storage_io(),
                &loc,
                fluree.identity_context(),
            )
            .await
            .unwrap();
            sources.push((gs_id, plan));
        }
        let (alice, alice_plan) = &sources[0];
        let (bob, bob_plan) = &sources[1];
        assert_ne!(alice_plan.scope(), bob_plan.scope());

        // Alice read the table: its metadata and manifest stats are cached under
        // her identity.
        fluree
            .r2rml_cache()
            .put_metadata(alice_plan.scope(), &key, Arc::clone(&metadata))
            .await;
        provider.catalog_disk_cache().put_count_stats(
            alice_plan.scope(),
            &SnapshotFilesKey::new(&key, None),
            &[count_data_file(7, None)],
            false,
        );

        let resolve = |gs_id: &str| {
            let fluree = &fluree;
            let gs_id = gs_id.to_string();
            async move {
                FlureeR2rmlProvider::new(fluree)
                    .load_table_context(&gs_id, "ns.t")
                    .await
                    .map(|ctx| ctx.metadata_key.location().to_string())
                    .map_err(|e| e.to_string())
            }
        };
        assert_eq!(resolve(alice).await, Ok(loc.clone()));
        let bobs = resolve(bob)
            .await
            .expect_err("Bob is not served Alice's metadata");
        assert!(bobs.contains("Failed to load table from catalog"), "{bobs}");

        // Bob's own metadata read, but not the manifests: his COUNT(*) must read
        // them himself rather than take Alice's stats.
        fluree
            .r2rml_cache()
            .put_metadata(bob_plan.scope(), &key, Arc::clone(&metadata))
            .await;
        let count = |gs_id: &str| {
            let fluree = &fluree;
            let gs_id = gs_id.to_string();
            async move {
                FlureeR2rmlProvider::new(fluree)
                    .table_row_count_inner(&gs_id, "ns.t", &[], &[], None)
                    .await
                    .map_err(|e| e.to_string())
            }
        };
        if crate::graph_source::disk_catalog_cache::disk_catalog_cache_enabled() {
            assert_eq!(count(alice).await, Ok(Some(7)));
        }
        let bobs = count(bob)
            .await
            .expect_err("Bob is not served Alice's count");
        assert!(bobs.contains("Failed to load table from catalog"), "{bobs}");
    }
}

#[cfg(test)]
mod emit_order_tests {
    use super::*;
    use fluree_db_iceberg::io::batch::{BatchSchema, Column, FieldInfo, FieldType};
    use fluree_db_iceberg::manifest::{DataFile, FileFormat, PartitionData};
    use futures::TryStreamExt;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn task(i: usize) -> FileScanTask {
        sized_task(i, 1000)
    }

    fn sized_task(i: usize, file_size_in_bytes: i64) -> FileScanTask {
        FileScanTask::for_whole_file(
            DataFile {
                file_path: format!("file:///t/data/{i:05}.parquet"),
                file_format: FileFormat::Parquet,
                record_count: 1,
                file_size_in_bytes,
                partition: PartitionData::default(),
                column_sizes: None,
                value_counts: None,
                null_value_counts: None,
                nan_value_counts: None,
                lower_bounds: None,
                upper_bounds: None,
                split_offsets: None,
                sort_order_id: None,
            },
            vec![1],
            None,
        )
    }

    /// One batch holding the file's index, so the output names its file.
    fn batch_of(i: usize) -> ColumnBatch {
        let schema = BatchSchema::new(vec![FieldInfo {
            name: "file".to_string(),
            field_type: FieldType::Int64,
            nullable: false,
            field_id: 1,
        }]);
        ColumnBatch::new(
            Arc::new(schema),
            vec![Column::Int64(vec![Some(i64::try_from(i).unwrap())])],
        )
        .unwrap()
    }

    fn file_of(batch: &ColumnBatch) -> i64 {
        match batch.column_by_id(1) {
            Some(Column::Int64(v)) => v[0].unwrap(),
            other => panic!("unexpected column {other:?}"),
        }
    }

    /// The first listed file finishes LAST (its read waits until the last
    /// file's read is done), and the files are still emitted in listed order.
    /// Completion-order emission yields 1, 2, 3, 0 here, every time.
    #[tokio::test]
    async fn files_are_emitted_in_listed_order_whatever_order_they_finish_in() {
        let last_done = Arc::new(tokio::sync::Notify::new());
        let tasks = (0..4).map(task).collect();
        let stream = read_files_in_order(
            tasks,
            EmitOrder::AsListed,
            4,
            QueryCancellation::disabled(),
            {
                let last_done = Arc::clone(&last_done);
                move |task| {
                    let last_done = Arc::clone(&last_done);
                    async move {
                        let i: usize = task.data_file.file_path[15..20].parse().unwrap();
                        match i {
                            0 => last_done.notified().await,
                            3 => last_done.notify_one(),
                            _ => {}
                        }
                        Ok(vec![batch_of(i)])
                    }
                }
            },
        );
        let batches: Vec<ColumnBatch> = stream.try_collect().await.unwrap();
        let order: Vec<i64> = batches.iter().map(file_of).collect();
        assert_eq!(order, vec![0, 1, 2, 3]);
    }

    /// Smallest file first, equal sizes in listed order: files 0..4 of 3000,
    /// 1000, 2000 and 1000 bytes are emitted 1, 3, 2, 0. The first to emit
    /// finishes LAST (file 1's read waits until file 0's is done), so
    /// completion order would put it at the end, and listed order would start
    /// with file 0.
    #[tokio::test]
    async fn smallest_first_emits_by_size_then_listed_order() {
        let last_done = Arc::new(tokio::sync::Notify::new());
        let sizes = [3000, 1000, 2000, 1000];
        let tasks = (0..4).map(|i| sized_task(i, sizes[i])).collect();
        let stream = read_files_in_order(
            tasks,
            EmitOrder::SmallestFirst,
            4,
            QueryCancellation::disabled(),
            {
                let last_done = Arc::clone(&last_done);
                move |task| {
                    let last_done = Arc::clone(&last_done);
                    async move {
                        let i: usize = task.data_file.file_path[15..20].parse().unwrap();
                        match i {
                            1 => last_done.notified().await,
                            0 => last_done.notify_one(),
                            _ => {}
                        }
                        Ok(vec![batch_of(i)])
                    }
                }
            },
        );
        let batches: Vec<ColumnBatch> = stream.try_collect().await.unwrap();
        let order: Vec<i64> = batches.iter().map(file_of).collect();
        assert_eq!(order, vec![1, 3, 2, 0]);
    }

    /// Completion order: the first listed file's read waits until file 3's is
    /// done, so it is emitted last; the others come as they finish.
    #[tokio::test]
    async fn completion_emits_each_file_as_its_read_finishes() {
        let last_done = Arc::new(tokio::sync::Notify::new());
        let tasks = (0..4).map(task).collect();
        let stream = read_files_in_order(
            tasks,
            EmitOrder::Completion,
            4,
            QueryCancellation::disabled(),
            {
                let last_done = Arc::clone(&last_done);
                move |task| {
                    let last_done = Arc::clone(&last_done);
                    async move {
                        let i: usize = task.data_file.file_path[15..20].parse().unwrap();
                        match i {
                            0 => last_done.notified().await,
                            3 => last_done.notify_one(),
                            _ => {}
                        }
                        Ok(vec![batch_of(i)])
                    }
                }
            },
        );
        let batches: Vec<ColumnBatch> = stream.try_collect().await.unwrap();
        let order: Vec<i64> = batches.iter().map(file_of).collect();
        assert_eq!(order.len(), 4, "{order:?}");
        assert_eq!(order[3], 0, "the held-back file comes last: {order:?}");
    }

    /// A query owes its scan a `ScanOrder`; both providers emit by it.
    #[test]
    fn a_query_scan_emits_by_its_scan_order() {
        assert_eq!(
            EmitOrder::for_query(ScanOrder::Deterministic),
            EmitOrder::SmallestFirst
        );
        assert_eq!(EmitOrder::for_query(ScanOrder::Any), EmitOrder::Completion);
    }

    /// Counts the reads whose future was dropped before it finished.
    struct CountOnDrop(Arc<AtomicUsize>);

    impl Drop for CountOnDrop {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// A read that never finishes on its own, counting itself when started and
    /// when dropped.
    fn endless_read(
        started: &Arc<AtomicUsize>,
        dropped: &Arc<AtomicUsize>,
    ) -> impl std::future::Future<Output = QueryResult<Vec<ColumnBatch>>> + Send + 'static {
        let started = Arc::clone(started);
        let dropped = CountOnDrop(Arc::clone(dropped));
        async move {
            let _dropped = dropped;
            started.fetch_add(1, Ordering::SeqCst);
            futures::future::pending::<()>().await;
            unreachable!("an endless read never finishes")
        }
    }

    /// Wait (up to 10 s) until `count` reaches `n`.
    async fn wait_for(count: &AtomicUsize, n: usize) {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while count.load(Ordering::SeqCst) < n {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("count stayed at {}", count.load(Ordering::SeqCst)));
    }

    /// `rows` rows of file `i`: `16 * rows` bytes by [`ColumnBatch::byte_size`].
    fn rows_of(i: usize, rows: usize) -> ColumnBatch {
        let schema = BatchSchema::new(vec![FieldInfo {
            name: "file".to_string(),
            field_type: FieldType::Int64,
            nullable: false,
            field_id: 1,
        }]);
        let i = i64::try_from(i).unwrap();
        ColumnBatch::new(Arc::new(schema), vec![Column::Int64(vec![Some(i); rows])]).unwrap()
    }

    /// Files decoded ahead of the consumer are the query's memory: each is
    /// charged when its read finishes, each batch's share is released as the
    /// stream hands it on, and dropping the stream returns what is left. Every
    /// read here finishes before the consumer's first batch (the runtime runs
    /// the spawned reads first), so the counts are exact.
    #[tokio::test]
    async fn files_decoded_ahead_are_charged_until_handed_on() {
        // Three files of two batches; file `i`'s batches hold 1 + i and 10 + i rows.
        let size = |i: usize| (1 + i) * 16 + (10 + i) * 16;
        let total: usize = (0..3).map(size).sum();
        let read = |task: FileScanTask| async move {
            let i: usize = task.data_file.file_path[15..20].parse().unwrap();
            Ok(vec![rows_of(i, 1 + i), rows_of(i, 10 + i)])
        };

        let memory = QueryCancellation::new();
        let tasks = (0..3).map(task).collect();
        let mut stream = read_files_in_order(tasks, EmitOrder::AsListed, 3, memory.clone(), read);
        let first = stream.next().await.unwrap().unwrap();
        assert_eq!(first.num_rows, 1);
        assert_eq!(
            memory.allocated_bytes(),
            total - 16,
            "every decoded batch not yet handed on is charged"
        );
        let second = stream.next().await.unwrap().unwrap();
        assert_eq!(second.num_rows, 10);
        assert_eq!(memory.allocated_bytes(), total - size(0));
        drop(stream);
        assert_eq!(
            memory.allocated_bytes(),
            0,
            "a dropped scan returns its charge"
        );

        let memory = QueryCancellation::new();
        let tasks = (0..3).map(task).collect();
        let stream = read_files_in_order(tasks, EmitOrder::Completion, 3, memory.clone(), read);
        let batches: Vec<ColumnBatch> = stream.try_collect().await.unwrap();
        assert_eq!(batches.len(), 6);
        assert_eq!(memory.allocated_bytes(), 0, "a drained scan holds nothing");
    }

    /// Dropping a scan's stream aborts the reads it has in flight and starts
    /// no more, in every emit order: `buffered` and `buffer_unordered` alike.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_dropped_scan_stream_aborts_the_reads_in_flight() {
        for order in [
            EmitOrder::AsListed,
            EmitOrder::SmallestFirst,
            EmitOrder::Completion,
        ] {
            let (started, dropped) = (Arc::<AtomicUsize>::default(), Arc::default());
            let tasks = (0..16).map(task).collect();
            let mut stream = read_files_in_order(tasks, order, 4, QueryCancellation::disabled(), {
                let (started, dropped) = (Arc::clone(&started), Arc::clone(&dropped));
                move |_task| endless_read(&started, &dropped)
            });
            assert!(futures::poll!(stream.next()).is_pending(), "{order:?}");
            wait_for(&started, 4).await;

            drop(stream);
            wait_for(&dropped, 4).await;
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            assert_eq!(
                started.load(Ordering::SeqCst),
                4,
                "{order:?}: no read starts after the drop"
            );
        }
    }

    /// A read error is emitted at its file's place in the emit order, after
    /// the earlier files' rows.
    #[tokio::test]
    async fn a_read_error_surfaces_in_emit_order() {
        let tasks = (0..3).map(task).collect();
        let stream = read_files_in_order(
            tasks,
            EmitOrder::AsListed,
            3,
            QueryCancellation::disabled(),
            |task| async move {
                let i: usize = task.data_file.file_path[15..20].parse().unwrap();
                if i == 1 {
                    Err(QueryError::Internal("file 1 is unreadable".to_string()))
                } else {
                    Ok(vec![batch_of(i)])
                }
            },
        );
        let items: Vec<QueryResult<ColumnBatch>> = stream.collect().await;
        assert_eq!(items.len(), 3);
        assert_eq!(file_of(items[0].as_ref().unwrap()), 0);
        assert!(items[1].is_err());
        assert_eq!(file_of(items[2].as_ref().unwrap()), 2);
    }
}
