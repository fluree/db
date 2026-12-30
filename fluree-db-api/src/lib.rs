//! # Fluree DB API
//!
//! High-level API for Fluree DB operations, providing unified access to
//! connections, ledger state management, and query execution.
//!
//! This crate composes the lower-level crates:
//! - `fluree-db-connection` - Configuration and storage
//! - `fluree-db-ledger` - Ledger state (Db + Novelty)
//! - `fluree-db-query` - Query execution
//! - `fluree-db-nameservice` - Ledger discovery
//!
//! ## Quick Start
//!
//! ```ignore
//! use fluree_db_api::{FlureeBuilder, GraphDb};
//!
//! // Create a file-backed Fluree instance
//! let fluree = FlureeBuilder::file("/data/fluree").build_async().await?;
//!
//! // Create a new ledger
//! let ledger = fluree.create_ledger("mydb").await?;
//!
//! // Insert data
//! let result = fluree.insert(ledger, &data).await?;
//! let ledger = result.ledger;
//!
//! // Query
//! let db = GraphDb::from_ledger_state(&ledger);
//! let results = fluree.query(&db, &query).await?;
//!
//! // Load an existing ledger
//! let ledger = fluree.ledger("mydb:main").await?;
//! let db = GraphDb::from_ledger_state(&ledger);
//! ```

#[cfg(not(target_arch = "wasm32"))]
pub mod admin;
pub mod authorization;
#[cfg(not(target_arch = "wasm32"))]
mod housekeeping;
pub use authorization::PolicyAuthorization;
#[cfg(not(target_arch = "wasm32"))]
pub use housekeeping::{HousekeepingOptions, ABANDONED_CREATE_AFTER};
pub mod advisory;
pub mod block_fetch;
#[cfg(not(target_arch = "wasm32"))]
pub mod bm25_worker;
mod branch_validation;
#[cfg(feature = "native")]
pub mod collect;
mod commit_data;
pub mod commit_transfer;
mod config_guard;
pub mod config_resolver;
mod config_vocab;
mod content_hash;
#[cfg(feature = "credential")]
pub mod credential;
pub mod cross_ledger;
pub mod csv_import;
pub mod cypher_import;
pub(crate) mod cypher_lang;
mod cypher_procedures;
pub mod cypher_seq;
pub mod cypher_txn;
pub mod cypher_write;
pub mod dataset;
mod error;
pub mod explain;
pub mod export;
pub mod export_annotations;
pub mod export_builder;
pub mod format;
#[cfg(feature = "native")]
pub mod garbage;
pub mod graph;
pub mod graph_commit_builder;
#[cfg(not(target_arch = "wasm32"))]
mod graph_import;
pub mod graph_query_builder;
pub mod graph_snapshot;
pub mod graph_source;
pub mod graph_transact_builder;
#[cfg(feature = "graphql")]
pub mod graphql;
#[cfg(not(target_arch = "wasm32"))]
pub mod import;
pub mod import_source;
#[cfg(not(target_arch = "wasm32"))]
mod indexer_config_provider;
mod indexer_warm_cache;
mod inline_ontology;
#[cfg(feature = "shacl")]
mod inline_shapes;
pub mod key_rotation;
mod ledger;
pub mod ledger_info;
#[cfg(not(target_arch = "wasm32"))]
pub mod materialize;
#[cfg(feature = "iceberg")]
pub mod materialize_worker;
mod merge;
mod merge_preview;
pub mod nameservice_query;
pub(crate) mod ns_helpers;
pub mod ontology_imports;
mod overlay;
pub mod pack;
pub mod policy_builder;
pub mod policy_view;
pub mod profile;
pub mod query;
pub mod rdf;
pub mod reasoning_index;
mod rebase;
pub mod remote_service;
#[cfg(any(target_arch = "wasm32", feature = "residency"))]
pub(crate) mod residency;
pub mod retention;
mod revert;
mod revert_preview;
pub(crate) mod runtime_dicts;
pub mod server_defaults;
#[cfg(feature = "native")]
pub mod shared;
pub(crate) mod sparql_lang;
pub mod target_dataset;
mod time_resolve;
mod transaction;
pub mod tx;
pub mod tx_builder;
#[cfg(feature = "shacl")]
pub mod validate;
#[cfg(feature = "vector")]
pub mod vector_worker;
#[cfg(feature = "aws")]
pub mod vended_credentials;
pub mod verify;
pub mod view;
pub mod wasm_compat;
#[cfg(not(target_arch = "wasm32"))]
pub mod wire;

// Ledger caching and management
pub mod ledger_manager;
pub mod ledger_view;

// Search service integration (embedded adapter, remote client)
pub mod search;

#[cfg(not(target_arch = "wasm32"))]
pub use admin::{
    BranchDropReport,
    DropMode,
    DropNamedGraphReport,
    DropReport,
    DropStatus,
    DroppedData,
    DroppedLedgerInfo,
    DroppedLedgerState,
    GraphSourceDropReport,
    // Index maintenance
    IndexStatusResult,
    MaintainIndexOptions,
    MaintainIndexResult,
    OrphanInstance,
    OrphanSweepReport,
    ReindexOptions,
    ReindexResult,
    SyncGraphOpts,
    SyncGraphReport,
    TriggerIndexOptions,
    TriggerIndexResult,
};
pub use block_fetch::{
    BlockAccessScope, BlockContent, BlockFetchError, EnforcementMode, FetchedBlock,
    LedgerBlockContext,
};
pub use commit_transfer::{
    erasures_needed, Base64Bytes, BaseErasure, BulkImportResult, CommitImportResult,
    ExportCommitsRequest, ExportCommitsResponse, PushAuthority, PushCommitsRequest,
    PushCommitsResponse, PushedHead, RestoreResult, StagedPush, ERASURES_NEEDED,
};
pub use config_vocab::{list_storage_txn, list_storage_unrecorded};
pub use dataset::{
    jsonld_ledgers_beyond_dataset, jsonld_read_ledgers, parsed_sparql_dataset_ledgers,
    parsed_sparql_ledgers_beyond_dataset, parsed_sparql_read_ledgers, sparql_dataset_ledger_ids,
    sparql_dataset_ledgers, sparql_has_dataset_clause, sparql_ledgers_beyond_dataset,
    sparql_read_ledgers, DatasetParseError, DatasetSpec, GovernanceOptions, GraphSource, TimeSpec,
    ACCEPTED_TIME_SPEC_SPELLINGS,
};
pub use error::{ApiError, BuilderError, BuilderErrors, Result, TargetTally};
pub use fluree_db_core::ledger_config::ListStorage;
pub use fluree_db_core::ledger_id::format_ledger_id;
pub use fluree_db_core::RemoteObject;
pub use fluree_db_core::VerifiedIdentity;
pub use fluree_db_core::{
    commit_to_summary, find_common_ancestor, walk_commit_summaries, CommitSummary, CommonAncestor,
    ConflictKey, QueryCancellation, QueryCancellationReason, ReasoningDataTally, ReasoningTally,
    RuleTally, RulesSourceTally,
};
pub use fluree_db_core::{
    CommitId, ContentId, LedgerId, LedgerIdParseError, LedgerName, LedgerRef,
};
pub use fluree_db_core::{StorageNamespace, StorageRoot};
pub use format::{
    sparql_service_description, AgentJsonContext, FormatError, FormatterConfig, JsonParts,
    OutputFormat, QueryOutput,
};
#[cfg(feature = "native")]
pub use garbage::{
    CollectTimings, GarbageReason, GarbageReport, ReconcilePass, ReconcileReport, ReconcileTimings,
};
pub use graph::Graph;
pub use graph_commit_builder::{
    CommitBuilder, CommitDetail, ResolvedFlake, ResolvedTriple, ResolvedValue,
};
#[cfg(not(target_arch = "wasm32"))]
pub use graph_import::graph_import_target;
pub use graph_query_builder::{GraphQueryBuilder, GraphSnapshotQueryBuilder};
pub use graph_snapshot::GraphSnapshot;
pub use graph_source::{
    index_is_suspended, Bm25CreateConfig, Bm25CreateResult, Bm25DropResult, Bm25StalenessCheck,
    Bm25SyncResult, FlureeIndexProvider, SnapshotSelection,
};
pub use graph_transact_builder::{GraphTransactBuilder, StagedGraph};
#[cfg(not(target_arch = "wasm32"))]
pub use import::{
    bulk_import_extensions, bulk_import_suffix, is_bulk_import_file, scan_directory_format,
    CreateBuilder, DirectoryFormat, EffectiveImportSettings, GraphImportTarget, ImportBuilder,
    ImportConfig, ImportError, ImportPhase, ImportResult, ImportSummary, ImportedGraph,
    RemoteSource,
};
pub use ledger::CreateLedgerOptions;
pub use ledger_info::{
    is_secret_config_key, redact_graph_source_config, redact_graph_source_record_config,
    LedgerInfoBuilder,
};
pub use ledger_manager::GuardedStagedCommit;
pub use ledger_manager::{
    FreshnessCheck, FreshnessSource, LedgerHandle, LedgerManager, LedgerManagerConfig,
    LedgerWriteGuard, NotifyResult, NsNotify, RefreshOpts, RefreshResult, RemoteWatermark,
    UpdatePlan, WritePathStats, WriterExclusion,
};
pub use ledger_view::{CommitRef, GraphNames, LedgerView, COMMIT_PREFIX_MIN_LEN};
pub use merge::{MergeReport, StagedMerge};
pub use merge_preview::{
    AncestorRef, BranchDelta, ChangeSummary, ConflictDetail, ConflictResolutionPreview,
    ConflictSummary, MergePreview, MergePreviewOpts, SubjectChange, ValidationSummary,
    DEFAULT_MAX_CHANGES,
};
pub use pack::{
    compute_missing_index_artifacts, full_ledger_pack_request, validate_pack_request, PackChunk,
    PackStreamError, PackStreamResult,
};
pub use policy_builder::identity_has_no_policies;
pub use policy_view::{
    build_policy_context, build_transact_policy_context, wrap_identity_policy_view,
    wrap_policy_view, wrap_policy_view_historical, PolicyWrappedView,
};
pub use query::builder::{
    DatasetQueryBuilder, FromQueryBuilder, GraphSourceMode, ViewQueryBuilder,
};
pub use query::helpers::{sparql_pragma_tracking, SharedSparqlParse, SparqlParse};
pub use query::nameservice_builder::NameserviceQueryBuilder;
pub use query::result_cache::{
    jsonld_requests_result_cache, ResultCacheOutcome, ResultCacheStatus,
};
pub use query::{
    QueryExecutionOptions, QueryResult, TrackedErrorResponse, TrackedJson, TrackedQueryResponse,
    TrackedText,
};
pub use rebase::{
    ConflictStrategy, PendingReplay, RebaseConflict, RebaseFailure, RebaseReport, StagedRebase,
};
pub use revert::{RevertReport, RevertSelection, StagedRevert};
pub use revert_preview::{RevertConflictSummary, RevertPreview, RevertPreviewOpts};
#[cfg(feature = "native")]
pub use shared::{SharedFluree, SharedOptions};
pub use target_dataset::{
    jsonld_dataset_ledger, jsonld_lane, jsonld_names_dataset, jsonld_view_ledger,
    resolve_in_target, resolve_jsonld_dataset_in_target, GraphLookup, InTarget, JsonLdInTarget,
    JsonLdLane, SingleFrom,
};
pub use transaction::{CypherReturn, Savepoint, Transaction, TransactionOptions, TxnOperation};
pub use tx::{
    IndexingMode, IndexingStatus, StageResult, TrackedTransactionInput, TransactResult,
    TransactResultRef,
};
pub use tx_builder::{GraphPayload, OwnedTransactBuilder, RefTransactBuilder, Staged};
pub use verify::{LedgerVerifyReport, VerifyProblem, VerifySeverity};
pub use view::{
    ConfigReasoningBudget, DataSetDb, GraphDb, OwnedStreamQuery, QueryInput, ReadView,
    ReasoningModePrecedence, StreamDatasetPlan, StreamQueryPlan,
};

#[cfg(feature = "sql")]
pub use graph_source::sql_auth_from_json;
/// A graph source's connection check, as a server reports it. Plain data, so
/// a client built without `iceberg` can still read a server's outcome.
pub use graph_source::ConnectionCheck;
#[cfg(feature = "delta")]
pub use graph_source::{azure_auth, delta_connection_from_json, unity_config, DeltaConnection};
/// The one codec every surface turns its graph-source input into the
/// persisted config with; see [`graph_source::surface`].
#[cfg(feature = "iceberg")]
pub use graph_source::{
    default_google_quota_project, default_storage_auth, iceberg_connection_from_json,
    iceberg_create_from_json, secret_field, AuthProfile, CatalogAuthFields, GraphSourceInputError,
    IcebergConnectionFields, InputErrorKind, SecretRules, StorageAuthFields, SECRET_ENV_VARS_ENV,
};
#[cfg(feature = "iceberg")]
pub use graph_source::{
    guard_iceberg_connection_urls, validate_materialize_target, BrowseDepth, CatalogBrowse,
    CatalogGrant, CatalogMode, CatalogModeArgs, CatalogModeError, ColumnInfo, ColumnStats,
    Diagnostic, FlureeR2rmlProvider, GenerateOptions, GenerateR2rmlRequest, GenerateR2rmlResponse,
    IcebergConnectionConfig, IcebergCreateConfig, MaterializeResult, PartitionFieldInfo,
    PersistedMaterializeJob, R2rmlCreateConfig, R2rmlCreateResult, R2rmlMappingInput,
    ResolvedStorage, RestCatalogMode, SnapshotRef, SortFieldInfo, StatsCompleteness, StatsTier,
    StorageAccessReport, StorageDecision, StructuredR2rmlMapping, SubjectStrategy, TableIdentifier,
    TableOverride, TablePreview, TableRef, TableSchema, ValidateR2rmlResponse,
};

#[cfg(feature = "delta")]
pub use fluree_db_delta::{
    check_client_certificate_pem, AzureAuth as DeltaAzureAuth, DeltaIoConfig,
    UnityConfig as DeltaUnityConfig,
};
#[cfg(feature = "delta")]
pub use fluree_db_delta::{
    BrowseDepth as DeltaBrowseDepth, DeclaredForeignKey as DeltaDeclaredForeignKey,
    ListedTable as DeltaListedTable, RootListing as DeltaRootListing,
    UnityListing as DeltaUnityListing,
};
#[cfg(feature = "delta")]
pub use fluree_db_iceberg::ConfigValue as DeltaConfigValue;
#[cfg(feature = "sql")]
pub use fluree_db_sql::{
    validate_sql_endpoint, AuthConfig as SqlAuthConfig, ConfigValue as SqlConfigValue, SqlDialect,
    SqlGsConfig, WireProtocol,
};
#[cfg(feature = "delta")]
pub use graph_source::{
    DeltaAzureFields, DeltaColumnInfo, DeltaCreateConfig, DeltaCreateResult, DeltaTableAccess,
    DeltaTablePreview, DeltaUnityFields, GenerateDeltaR2rmlRequest, GenerateDeltaR2rmlResponse,
};
#[cfg(feature = "sql")]
pub use graph_source::{SqlCheckResult, SqlCreateConfig, SqlCreateResult};

#[cfg(feature = "http")]
pub use graph_source::{ApiMapRequest, ApiSourceCreateConfig, ApiSourceCreateResult};

/// A REST catalog's (or SQL endpoint's) auth, in its stored shape.
#[cfg(feature = "iceberg")]
pub use fluree_db_iceberg::auth::AuthConfig as IcebergAuthConfig;
/// A Workload Identity Federation credential configuration, inline or held by
/// a [`IcebergConfigValue`].
#[cfg(feature = "iceberg")]
pub use fluree_db_iceberg::auth::ExternalAccountConfig;
/// A graph-source secret: a literal, a secret reference, or the name of an
/// environment variable of the reading process.
#[cfg(feature = "iceberg")]
pub use fluree_db_iceberg::ConfigValue as IcebergConfigValue;
/// Which host-derived identities graph sources may use, and the AWS subject
/// that signs Workload Identity Federation exchanges — injected per instance
/// via [`Fluree::with_host_identity_policy`] /
/// [`Fluree::with_aws_subject_credentials`].
#[cfg(feature = "iceberg")]
pub use fluree_db_iceberg::{
    AwsCredentials, AwsSubjectCredentials, HostIdentityKind, HostIdentityPolicy,
    AMBIENT_BUCKETS_ENV, HOST_IDENTITIES_ENV,
};
/// A Google identity's credential source, and which identity reads a graph
/// source's storage.
#[cfg(feature = "iceberg")]
pub use fluree_db_iceberg::{GoogleCredentials, StorageAuth};
/// Secret-resolution injection point for `ConfigValue::SecretRef` in Iceberg
/// graph-source auth. The host constructs a [`SecretResolver`] with the tenant
/// captured and injects it via [`Fluree::with_secret_resolver`]; db stays
/// tenant-agnostic and fails closed when a secret reference has no resolver.
#[cfg(feature = "iceberg")]
pub use fluree_db_iceberg::{SecretResolveError, SecretResolver};

/// The env var that opts into materializing Iceberg merge-on-read delete files
/// (the fail-closed MoR guard's escape hatch). Re-exported from
/// [`fluree_db_iceberg::mor_guard`] so downstreams (the CLI's `fluree materialize
/// --allow-mor-deletes`) reference the ONE definition — a rename shows up at the
/// use site instead of silently diverging from a hard-copied literal.
#[cfg(feature = "iceberg")]
pub use fluree_db_iceberg::mor_guard::ALLOW_MOR_DELETES_ENV;
#[cfg(feature = "iceberg")]
pub use fluree_db_iceberg::DeleteConvention;

#[cfg(not(target_arch = "wasm32"))]
pub use bm25_worker::{
    Bm25MaintenanceWorker, Bm25WorkerConfig, Bm25WorkerHandle, Bm25WorkerState, Bm25WorkerStats,
};
pub use fluree_db_core::reasoning_index::ReasoningIndexes;
pub use reasoning_index::GenerationRetention;
#[cfg(not(target_arch = "wasm32"))]
pub use reasoning_index::{ReasoningIndexWorker, RefreshOutcome};

#[cfg(feature = "iceberg")]
pub use materialize_worker::{
    MaterializeTrackingWorker, MaterializeWorkerConfig, MaterializeWorkerHandle,
    MaterializeWorkerStats,
};

#[cfg(feature = "vector")]
pub use vector_worker::{
    VectorMaintenanceWorker, VectorWorkerConfig, VectorWorkerHandle, VectorWorkerState,
    VectorWorkerStats,
};

#[cfg(feature = "vector")]
pub use graph_source::{
    VectorCreateConfig, VectorCreateResult, VectorDropResult, VectorStalenessCheck,
    VectorSyncResult,
};

// Re-export search provider adapter
pub use search::EmbeddedBm25SearchProvider;

// Re-export indexer types for background indexing setup
#[cfg(not(target_arch = "wasm32"))]
pub use fluree_db_indexer::IndexFence;
#[cfg(not(target_arch = "wasm32"))]
pub use fluree_db_indexer::{
    current_index_request_correlation, with_index_request_correlation, BackgroundIndexerWorker,
    IndexCompletion, IndexOutcome, IndexPhase, IndexRequestCorrelation, IndexStatusSnapshot,
    IndexerConfig, IndexerHandle, SweepPlan, SweepResult,
};
#[cfg(target_arch = "wasm32")]
pub use wasm_compat::{IndexerConfig, IndexerHandle};

// Re-export commonly used types from child crates
pub use fluree_db_connection::{ConnectionConfig, StorageType};
pub use fluree_db_core::commit::codec::verify_commit_blob;
#[cfg(feature = "native")]
pub use fluree_db_core::FileStorage;
pub use fluree_db_core::{
    ContentAddressedWrite, ContentKind, ContentWriteResult, MemoryStorage, OverlayProvider,
    Storage, StorageMethod, StorageRead, StorageWrite,
};
pub use fluree_db_ledger::{
    HistoricalLedgerView, IndexConfig, LedgerState, StagedLedger, TypeErasedStore,
};
pub use fluree_db_nameservice::{
    BranchLifecycle, ConfigCasResult, ConfigPayload, ConfigPublisher, ConfigValue,
    GraphSourceLookup, GraphSourcePublisher, IndexPublisher, IndexingNameService,
    NameServiceLookup, NsRecord, Publisher,
};
pub use fluree_db_novelty::Novelty;
pub use fluree_db_query::{
    execute, execute_pattern, Batch, ContextConfig, ExecutableQuery, NoOpR2rmlProvider, Pattern,
    ReasoningConfig, VarRegistry,
};
// Planner fast-path kill switch — differential correctness harness
// (tests/it_differential_fastpath.rs) and operational triage.
pub use fluree_db_query::{fast_paths_disabled, set_fast_paths_disabled};
// Re-export for lower-level pattern-based queries (internal/advanced use)
pub use fluree_db_query::{Term, TriplePattern};
// Re-export parse types for query results
pub use fluree_db_query::datalog_rules::{
    Absence, Derivation, ExplainedFact, Explanation, GroupInputs, Premise,
};
pub use fluree_db_query::ir::Query;
pub use fluree_db_query::parse::ParseError;
pub use fluree_db_transact::{
    build_commit, lower_sparql_update, lower_sparql_update_ast, CommitOpts, CommitOptsRequest,
    CommitReceipt, GraphSel, LowerError as SparqlUpdateLowerError, NamespaceRegistry, RdfInput,
    RdfSyntax, StagedCommit, TransactError, Txn, TxnOpts, TxnType,
};

// Re-export SPARQL types (product feature; always enabled)
pub use advisory::QueryAdvisory;
pub use fluree_db_sparql::{
    lower_sparql, parse_sparql, resolve_dataset_clause, validate as validate_sparql,
    Capabilities as SparqlCapabilities, Diagnostic as SparqlDiagnostic,
    LowerError as SparqlLowerError, ParamMap as SparqlParamMap, ParseOutput as SparqlParseOutput,
    Prologue as SparqlPrologue, QueryBody as SparqlQueryBody, ResolvedDatasetClause,
    Severity as SparqlSeverity, SourceSpan as SparqlSourceSpan, SparqlAst,
    UpdateOperation as SparqlUpdateOperation,
};

// Re-export Cypher types (product feature; always enabled).
pub use fluree_db_cypher::{
    lower_cypher, parse_cypher, CypherAst, DiagCode as CypherDiagCode,
    Diagnostic as CypherDiagnostic, LowerError as CypherLowerError, ParamMap as CypherParamMap,
    ParseOutput as CypherParseOutput, Severity as CypherSeverity, SourceSpan as CypherSourceSpan,
};
pub use fluree_db_transact::lower_cypher_update::{
    lower_cypher_update, CypherLowerOpts, LowerCypherError,
};

/// Split a Cypher request body into its statement and optional parameters.
///
/// Accepts either a raw Cypher string, or a JSON envelope
/// `{"cypher": "...", "params": {...}}` (the Neo4j-HTTP-style shape). A body
/// that doesn't parse as a JSON object with a `cypher` key is returned
/// verbatim as the statement with no params, so plain-text Cypher still works.
/// Shared by the HTTP routes and the CLI so both accept the same two shapes.
pub fn extract_cypher_envelope(body: &str) -> (String, Option<CypherParamMap>) {
    let trimmed = body.trim_start();
    if trimmed.starts_with('{') {
        if let Ok(serde_json::Value::Object(obj)) =
            serde_json::from_str::<serde_json::Value>(trimmed)
        {
            if let Some(cypher) = obj.get("cypher").and_then(|v| v.as_str()) {
                let params = obj.get("params").and_then(|v| v.as_object()).cloned();
                return (cypher.to_string(), params);
            }
        }
    }
    (body.to_string(), None)
}

// Re-export policy types for access control
pub use fluree_db_policy::{
    build_policy_set, build_policy_values_clause, filter_by_required, is_schema_flake,
    NoOpQueryExecutor, PolicyAction, PolicyContext, PolicyError, PolicyQuery, PolicyQueryExecutor,
    PolicyRestriction, PolicySet, PolicyValue, PolicyWrapper, TargetMode,
};

// Re-export tracking types for query/transaction metrics
pub use fluree_db_core::{
    FuelExceededError, PolicyEnforcement, PolicyStats, Tracker, TrackingOptions, TrackingTally,
};

/// Bundles the two R2RML provider references that always travel together.
///
/// Reduces function-arity on the eight `*_with_r2rml*` helpers that would
/// otherwise exceed the clippy `too_many_arguments` threshold.
pub(crate) struct R2rmlProviders<'a> {
    pub(crate) provider: &'a dyn fluree_db_query::r2rml::R2rmlProvider,
    pub(crate) table_provider: &'a dyn fluree_db_query::r2rml::R2rmlTableProvider,
}

impl<'a> R2rmlProviders<'a> {
    /// Both roles served by one provider, as [`r2rml_provider!`] builds it.
    pub(crate) fn of<P>(provider: &'a P) -> Self
    where
        P: fluree_db_query::r2rml::R2rmlProvider + fluree_db_query::r2rml::R2rmlTableProvider,
    {
        Self {
            provider,
            table_provider: provider,
        }
    }
}

use async_trait::async_trait;
use fluree_db_core::{ContentStore, StorageBackend};
#[cfg(feature = "native")]
use fluree_db_nameservice::file::FileNameService;
use fluree_db_nameservice::memory::MemoryNameService;
#[cfg(feature = "aws")]
use fluree_db_nameservice::StorageNameService;
use std::sync::Arc;

// Re-export encryption types for convenient access
pub use fluree_db_crypto::{EncryptedStorage, EncryptionKey, MultiKeyProvider, StaticKeyProvider};
pub use fluree_graph_json_ld::ParsedContext;
// Appears in `ImportConfig` / `ImportBuilder::ndjson_first_line_context`, so
// API consumers must be able to name it without a direct dependency on the
// internal fluree-graph-json-ld crate.
pub use fluree_graph_json_ld::FirstLineContextPolicy;

// ============================================================================
// Dynamic runtime wrappers (single JSON-LD "source of truth")
// ============================================================================

// Re-export the combined read-write nameservice trait from the nameservice crate.
pub use fluree_db_nameservice::NameServicePublisher;

/// Runtime nameservice selection.
///
/// Encodes whether this Fluree instance has full read-write
/// nameservice access (file/memory/S3/DynamoDB *or* the
/// Raft-replicated nameservice) or is a read-only proxy that
/// forwards writes to a remote transaction server.
///
/// Analogous to [`StorageBackend`] for storage.
#[derive(Clone)]
pub enum NameServiceMode {
    /// Full read-write nameservice. Every backend that satisfies
    /// [`NameServicePublisher`] lives here — file, memory, S3,
    /// DynamoDB, and the Raft-replicated nameservice.
    ReadWrite(Arc<dyn NameServicePublisher>),
    /// Read-only proxy nameservice. Writes are forwarded to the
    /// remote transaction server via HTTP.
    ReadOnly(Arc<dyn NameServiceLookup>),
}

impl std::fmt::Debug for NameServiceMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ReadWrite(ns) => f.debug_tuple("ReadWrite").field(ns).finish(),
            Self::ReadOnly(ns) => f.debug_tuple("ReadOnly").field(ns).finish(),
        }
    }
}

/// One remote mount for [`FlureeBuilder::with_remote_mount`]: the ledgers of
/// a remote Fluree appear locally, read-only, under `prefix/`.
///
/// The lookup and storage are transport-agnostic — for HTTP mounts, build a
/// `ProxyNameService` and a `ProxyStorage` (raw mode, with the matching
/// local prefix) from `fluree-db-nameservice-sync` and pass them here.
#[derive(Clone)]
pub struct RemoteMountSpec {
    prefix: String,
    lookup: Arc<dyn NameServiceLookup>,
    storage: StorageBackend,
}

impl std::fmt::Debug for RemoteMountSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteMountSpec")
            .field("prefix", &self.prefix)
            .finish_non_exhaustive()
    }
}

impl RemoteMountSpec {
    /// Create a mount spec for aliases under `prefix` (no trailing slash).
    pub fn new(
        prefix: impl Into<String>,
        lookup: Arc<dyn NameServiceLookup>,
        storage: impl fluree_db_core::Storage + 'static,
    ) -> Self {
        Self {
            prefix: prefix.into(),
            lookup,
            storage: StorageBackend::Managed(Arc::new(storage)),
        }
    }

    /// The alias prefix this mount claims.
    pub fn prefix(&self) -> &str {
        &self.prefix
    }
}

/// Wrap a backend + nameservice pair with remote mounts.
///
/// The nameservice becomes a [`CompositeNameService`] (prefix-routed reads,
/// local writes, mounted writes rejected) and the backend a
/// [`StorageBackend::Routed`] so mounted namespaces read through their own
/// storage. No-op when `mounts` is empty. Mounts require a read-write local
/// nameservice; on a read-only instance they are dropped with an error log.
///
/// [`CompositeNameService`]: fluree_db_nameservice::mount::CompositeNameService
fn apply_remote_mounts(
    backend: StorageBackend,
    nameservice: NameServiceMode,
    mounts: Vec<RemoteMountSpec>,
) -> (StorageBackend, NameServiceMode) {
    use fluree_db_core::storage::RoutedBackend;
    use fluree_db_nameservice::mount::{CompositeNameService, RemoteMount};

    if mounts.is_empty() {
        return (backend, nameservice);
    }

    let publisher = match nameservice {
        NameServiceMode::ReadWrite(publisher) => publisher,
        NameServiceMode::ReadOnly(lookup) => {
            tracing::error!(
                mounts = mounts.len(),
                "remote mounts require a read-write local nameservice; ignoring mounts"
            );
            return (backend, NameServiceMode::ReadOnly(lookup));
        }
    };

    let ns_mounts: Vec<RemoteMount> = mounts
        .iter()
        .map(|m| RemoteMount::new(m.prefix.clone(), Arc::clone(&m.lookup)))
        .collect();
    let composite = CompositeNameService::new(publisher, ns_mounts)
        .expect("mount prefixes deduplicated by FlureeBuilder::with_remote_mount");

    let storage_mounts: Vec<(String, StorageBackend)> =
        mounts.into_iter().map(|m| (m.prefix, m.storage)).collect();
    let routed = RoutedBackend::new(backend, storage_mounts);

    (
        StorageBackend::Routed(Arc::new(routed)),
        NameServiceMode::ReadWrite(Arc::new(composite)),
    )
}

impl NameServiceMode {
    /// Get read-only nameservice access (always available).
    pub fn reader(&self) -> &dyn NameServiceLookup {
        match self {
            Self::ReadWrite(ns) => ns.as_ref(),
            Self::ReadOnly(ns) => ns.as_ref(),
        }
    }

    /// Owned `Arc<dyn NameServiceLookup>` view, for handing off to long-lived
    /// subsystems (e.g. the indexer's full-text config provider) that
    /// need to outlive a single borrow of the mode enum.
    pub fn as_arc_reader(&self) -> Arc<dyn NameServiceLookup> {
        match self {
            Self::ReadWrite(ns) => {
                let cloned: Arc<dyn NameServicePublisher> = Arc::clone(ns);
                cloned
            }
            Self::ReadOnly(ns) => Arc::clone(ns),
        }
    }

    /// Get the full read-write nameservice surface. `None` for
    /// [`Self::ReadOnly`].
    pub fn publisher(&self) -> Option<&dyn NameServicePublisher> {
        match self {
            Self::ReadWrite(ns) => Some(ns.as_ref()),
            Self::ReadOnly(_) => None,
        }
    }

    /// Get a cloned `Arc` to the read-write nameservice (only for ReadWrite mode).
    ///
    /// Useful when callers need an owned `Arc<dyn NameServicePublisher>` for
    /// passing into subsystems like `SyncDriver`.
    pub fn publisher_arc(&self) -> Option<Arc<dyn NameServicePublisher>> {
        match self {
            Self::ReadWrite(ns) => Some(Arc::clone(ns)),
            Self::ReadOnly(_) => None,
        }
    }

    /// Get the branch-admin surface ([`BranchLifecycle`] —
    /// create_branch, drop_branch, reset_head). `None` for
    /// [`Self::ReadOnly`].
    pub fn branch_admin(&self) -> Option<&dyn BranchLifecycle> {
        match self {
            Self::ReadWrite(ns) => Some(ns.as_ref()),
            Self::ReadOnly(_) => None,
        }
    }

    /// Get a cloned `Arc<dyn IndexingNameService>` covering this mode's
    /// indexing surface (`NameServiceLookup + IndexPublisher +
    /// BranchLifecycle`). `None` for [`Self::ReadOnly`].
    pub fn as_arc_indexing_nameservice(&self) -> Option<Arc<dyn IndexingNameService>> {
        match self {
            Self::ReadWrite(ns) => {
                let cloned: Arc<dyn NameServicePublisher> = Arc::clone(ns);
                Some(cloned)
            }
            Self::ReadOnly(_) => None,
        }
    }

    /// Get the [`IndexPublisher`] surface. `None` for
    /// [`Self::ReadOnly`].
    pub fn index_publisher(&self) -> Option<&dyn IndexPublisher> {
        match self {
            Self::ReadWrite(ns) => Some(ns.as_ref()),
            Self::ReadOnly(_) => None,
        }
    }

    /// Whether this is a read-only (proxy) instance.
    pub fn is_read_only(&self) -> bool {
        matches!(self, Self::ReadOnly(_))
    }
}

#[async_trait]
impl fluree_db_nameservice::NameServiceLookup for NameServiceMode {
    async fn lookup(
        &self,
        ledger_id: &str,
    ) -> std::result::Result<
        Option<fluree_db_nameservice::NsRecord>,
        fluree_db_nameservice::NameServiceError,
    > {
        self.reader().lookup(ledger_id).await
    }

    async fn all_records(
        &self,
    ) -> std::result::Result<
        Vec<fluree_db_nameservice::NsRecord>,
        fluree_db_nameservice::NameServiceError,
    > {
        self.reader().all_records().await
    }

    async fn branch_records(
        &self,
        ledger_name: &str,
    ) -> std::result::Result<
        Vec<fluree_db_nameservice::NsRecord>,
        fluree_db_nameservice::NameServiceError,
    > {
        self.reader().branch_records(ledger_name).await
    }

    async fn heads(
        &self,
        ledger_id: &str,
    ) -> std::result::Result<
        Option<fluree_db_nameservice::LedgerHeads>,
        fluree_db_nameservice::NameServiceError,
    > {
        self.reader().heads(ledger_id).await
    }

    async fn live_head(
        &self,
        ledger_id: &str,
    ) -> std::result::Result<
        Option<fluree_db_nameservice::LiveHead>,
        fluree_db_nameservice::NameServiceError,
    > {
        self.reader().live_head(ledger_id).await
    }
}

// No `BranchLifecycle` impl for `NameServiceMode`: read-only modes can't
// honestly fulfill branch writes. Callers needing branch lifecycle access
// go through `publisher()` (Some only for `ReadWrite` mode).

#[async_trait]
impl fluree_db_nameservice::GraphSourceLookup for NameServiceMode {
    async fn lookup_graph_source(
        &self,
        graph_source_id: &str,
    ) -> std::result::Result<
        Option<fluree_db_nameservice::GraphSourceRecord>,
        fluree_db_nameservice::NameServiceError,
    > {
        self.reader().lookup_graph_source(graph_source_id).await
    }

    async fn lookup_any(
        &self,
        resource_id: &str,
    ) -> std::result::Result<
        fluree_db_nameservice::NsLookupResult,
        fluree_db_nameservice::NameServiceError,
    > {
        self.reader().lookup_any(resource_id).await
    }

    async fn all_graph_source_records(
        &self,
    ) -> std::result::Result<
        Vec<fluree_db_nameservice::GraphSourceRecord>,
        fluree_db_nameservice::NameServiceError,
    > {
        self.reader().all_graph_source_records().await
    }
}

#[async_trait]
// NOTE: `NameServiceMode` deliberately does NOT implement any of the
// write traits (`GraphSourcePublisher`, `AdminPublisher`,
// `ConfigPublisher`, `StatusPublisher`, `RefPublisher`,
// `CommitPublisher`, `IndexPublisher`). The
// `ReadOnly` variant has no writer to call, so any such impl would
// have to fake the contract by returning an error on every call —
// a runtime check for what is a compile-time guarantee, and a
// violation of the "no trait-method stubs returning errors" rule.
//
// Callers that need write access go through `Self::publisher()` or
// `Self::publisher_arc()` (or `Fluree::publisher()` for an
// error-coordinated `Result`). Those return the inner
// `Arc<dyn NameServicePublisher>` from `ReadWrite` and `None` /
// `Err(...)` from `ReadOnly` — the variant check happens once at
// the boundary, and from there the caller has an honest writer.
#[async_trait]
impl fluree_db_nameservice::ConfigLookup for NameServiceMode {
    async fn get_config(
        &self,
        ledger_id: &str,
    ) -> std::result::Result<
        Option<fluree_db_nameservice::ConfigValue>,
        fluree_db_nameservice::NameServiceError,
    > {
        self.reader().get_config(ledger_id).await
    }
}

#[async_trait]
impl fluree_db_nameservice::ReasoningIndexesLookup for NameServiceMode {
    async fn get_reasoning_indexes(
        &self,
        ledger_id: &str,
    ) -> std::result::Result<
        Option<fluree_db_nameservice::ReasoningIndexes>,
        fluree_db_nameservice::NameServiceError,
    > {
        self.reader().get_reasoning_indexes(ledger_id).await
    }
}

#[async_trait]
impl fluree_db_nameservice::StatusLookup for NameServiceMode {
    async fn get_status(
        &self,
        ledger_id: &str,
    ) -> std::result::Result<
        Option<fluree_db_nameservice::StatusValue>,
        fluree_db_nameservice::NameServiceError,
    > {
        self.reader().get_status(ledger_id).await
    }
}

#[async_trait]
impl fluree_db_nameservice::RefLookup for NameServiceMode {
    async fn get_ref(
        &self,
        ledger_id: &str,
        kind: fluree_db_nameservice::RefKind,
    ) -> std::result::Result<
        Option<fluree_db_nameservice::RefValue>,
        fluree_db_nameservice::NameServiceError,
    > {
        self.reader().get_ref(ledger_id, kind).await
    }
}

/// Tiered storage router used for `commitStorage` vs `indexStorage`.
///
/// This routes writes/reads based on the address path:
/// - `.../commit/...` and `.../txn/...` -> commit storage
/// - `@retention/...` -> commit storage
/// - everything else -> index storage
#[derive(Clone, Debug)]
pub struct TieredStorage<S> {
    commit: S,
    index: S,
}

impl<S> TieredStorage<S> {
    pub fn new(commit: S, index: S) -> Self {
        Self { commit, index }
    }

    fn route_to_commit(address: &str) -> bool {
        tier_routes_to_commit(address)
    }
}

/// Whether a [`TieredStorage`] keeps `address` (or a bare storage key) in its
/// commit tier.
pub fn tier_routes_to_commit(address: &str) -> bool {
    // Extract the path portion after :// if present (fluree:*://path)
    let path = address.split("://").nth(1).unwrap_or(address);

    // Commit blobs + txn blobs go to commit storage, as do retention
    // records: index storage holds only what commits rebuild.
    path.contains("/commit/") || path.contains("/txn/") || path.starts_with("@retention/")
}

/// Encryption admin for a [`TieredStorage`] whose tiers both encrypt: each
/// address goes to the tier that holds it, as reads and writes do.
struct TieredEncryptionAdmin {
    commit: Arc<dyn fluree_db_core::EncryptionAdmin>,
    index: Arc<dyn fluree_db_core::EncryptionAdmin>,
}

impl TieredEncryptionAdmin {
    fn tier(&self, address: &str) -> &Arc<dyn fluree_db_core::EncryptionAdmin> {
        if tier_routes_to_commit(address) {
            &self.commit
        } else {
            &self.index
        }
    }
}

#[async_trait]
impl fluree_db_core::EncryptionAdmin for TieredEncryptionAdmin {
    fn key_ids(&self) -> Vec<u32> {
        self.commit.key_ids()
    }

    fn current_key_id(&self) -> u32 {
        self.commit.current_key_id()
    }

    async fn key_id_at(
        &self,
        address: &str,
    ) -> std::result::Result<Option<u32>, fluree_db_core::Error> {
        self.tier(address).key_id_at(address).await
    }

    async fn reencrypt(
        &self,
        address: &str,
    ) -> std::result::Result<Option<u64>, fluree_db_core::Error> {
        self.tier(address).reencrypt(address).await
    }
}

#[async_trait]
impl<S> StorageRead for TieredStorage<S>
where
    S: StorageRead + Send + Sync,
{
    async fn read_bytes(
        &self,
        address: &str,
    ) -> std::result::Result<Vec<u8>, fluree_db_core::Error> {
        if Self::route_to_commit(address) {
            self.commit.read_bytes(address).await
        } else {
            self.index.read_bytes(address).await
        }
    }

    async fn read_bytes_hint(
        &self,
        address: &str,
        hint: fluree_db_core::ReadHint,
    ) -> std::result::Result<Vec<u8>, fluree_db_core::Error> {
        if Self::route_to_commit(address) {
            self.commit.read_bytes_hint(address, hint).await
        } else {
            self.index.read_bytes_hint(address, hint).await
        }
    }

    async fn read_byte_range(
        &self,
        address: &str,
        range: std::ops::Range<u64>,
    ) -> std::result::Result<Vec<u8>, fluree_db_core::Error> {
        if Self::route_to_commit(address) {
            self.commit.read_byte_range(address, range).await
        } else {
            self.index.read_byte_range(address, range).await
        }
    }

    fn supports_ranged_reads(&self) -> bool {
        // No address to route on — claim support only if both tiers have it.
        self.commit.supports_ranged_reads() && self.index.supports_ranged_reads()
    }

    fn get_local(
        &self,
        address: &str,
    ) -> std::result::Result<Option<fluree_db_core::ContentBytes>, fluree_db_core::Error> {
        if Self::route_to_commit(address) {
            self.commit.get_local(address)
        } else {
            self.index.get_local(address)
        }
    }

    fn get_local_ranged(
        &self,
        address: &str,
    ) -> std::result::Result<Option<Arc<dyn fluree_db_core::RangeSource>>, fluree_db_core::Error>
    {
        if Self::route_to_commit(address) {
            self.commit.get_local_ranged(address)
        } else {
            self.index.get_local_ranged(address)
        }
    }

    fn permits_plaintext_cache(&self) -> bool {
        self.commit.permits_plaintext_cache() && self.index.permits_plaintext_cache()
    }

    fn is_remote(&self) -> bool {
        self.commit.is_remote() || self.index.is_remote()
    }

    /// Both tiers encrypted under the same key set rotate as one store.
    /// Otherwise there is no single key set to rotate to: `None`. In-repo
    /// builds encrypt above the tiers instead, where this is not consulted.
    fn encryption_admin(&self) -> Option<Arc<dyn fluree_db_core::EncryptionAdmin>> {
        let commit = self.commit.encryption_admin()?;
        let index = self.index.encryption_admin()?;
        if commit.key_ids() != index.key_ids() || commit.current_key_id() != index.current_key_id()
        {
            return None;
        }
        Some(Arc::new(TieredEncryptionAdmin { commit, index }))
    }

    async fn exists(&self, address: &str) -> std::result::Result<bool, fluree_db_core::Error> {
        if Self::route_to_commit(address) {
            self.commit.exists(address).await
        } else {
            self.index.exists(address).await
        }
    }

    /// A prefix naming commit or txn blobs lists the commit tier. Any other
    /// prefix (a ledger's root, the whole store) can match blobs on both, so
    /// both are listed, each keeping only the addresses it serves.
    async fn list_prefix(
        &self,
        prefix: &str,
    ) -> std::result::Result<Vec<String>, fluree_db_core::Error> {
        if Self::route_to_commit(prefix) {
            return self.commit.list_prefix(prefix).await;
        }
        let mut listed: Vec<String> = self
            .commit
            .list_prefix(prefix)
            .await?
            .into_iter()
            .filter(|address| Self::route_to_commit(address))
            .collect();
        listed.extend(
            self.index
                .list_prefix(prefix)
                .await?
                .into_iter()
                .filter(|address| !Self::route_to_commit(address)),
        );
        Ok(listed)
    }
}

#[async_trait]
impl<S> StorageWrite for TieredStorage<S>
where
    S: StorageWrite + Send + Sync,
{
    async fn write_bytes(
        &self,
        address: &str,
        bytes: &[u8],
    ) -> std::result::Result<(), fluree_db_core::Error> {
        if Self::route_to_commit(address) {
            self.commit.write_bytes(address, bytes).await
        } else {
            self.index.write_bytes(address, bytes).await
        }
    }

    async fn delete(&self, address: &str) -> std::result::Result<(), fluree_db_core::Error> {
        if Self::route_to_commit(address) {
            self.commit.delete(address).await
        } else {
            self.index.delete(address).await
        }
    }

    async fn delete_unlogged(
        &self,
        address: &str,
        until: std::time::Instant,
    ) -> std::result::Result<bool, fluree_db_core::Error> {
        if Self::route_to_commit(address) {
            self.commit.delete_unlogged(address, until).await
        } else {
            self.index.delete_unlogged(address, until).await
        }
    }

    async fn delete_many(&self, addresses: &[String]) -> Vec<(String, fluree_db_core::Error)> {
        let (commit, index): (Vec<String>, Vec<String>) = addresses
            .iter()
            .cloned()
            .partition(|address| Self::route_to_commit(address));
        let mut failures = self.commit.delete_many(&commit).await;
        failures.extend(self.index.delete_many(&index).await);
        failures
    }

    async fn sync(&self) -> std::result::Result<(), fluree_db_core::Error> {
        self.commit.sync().await?;
        self.index.sync().await
    }
}

#[async_trait]
impl<S> ContentAddressedWrite for TieredStorage<S>
where
    S: ContentAddressedWrite + Send + Sync,
{
    async fn content_write_bytes_with_hash(
        &self,
        kind: ContentKind,
        namespace: &fluree_db_core::StorageNamespace,
        content_hash_hex: &str,
        bytes: &[u8],
    ) -> std::result::Result<ContentWriteResult, fluree_db_core::Error> {
        // Commit blobs + txn blobs go to commit storage.
        match kind {
            ContentKind::Commit | ContentKind::Txn => {
                self.commit
                    .content_write_bytes_with_hash(kind, namespace, content_hash_hex, bytes)
                    .await
            }
            _ => {
                self.index
                    .content_write_bytes_with_hash(kind, namespace, content_hash_hex, bytes)
                    .await
            }
        }
    }

    async fn content_write_bytes(
        &self,
        kind: ContentKind,
        namespace: &fluree_db_core::StorageNamespace,
        bytes: &[u8],
    ) -> std::result::Result<ContentWriteResult, fluree_db_core::Error> {
        // Commit blobs + txn blobs go to commit storage.
        match kind {
            ContentKind::Commit | ContentKind::Txn => {
                self.commit
                    .content_write_bytes(kind, namespace, bytes)
                    .await
            }
            _ => self.index.content_write_bytes(kind, namespace, bytes).await,
        }
    }
}

impl<S: StorageMethod> StorageMethod for TieredStorage<S> {
    fn storage_method(&self) -> &str {
        // Use the index storage method as the canonical method — both tiers
        // use the same method in practice (both S3, both file, etc.)
        self.index.storage_method()
    }
}

// ============================================================================
// Address Identifier Resolver Storage
// ============================================================================

/// Storage wrapper that routes reads based on address identifiers.
///
/// This enables identifier-based routing where addresses like
/// `fluree:<identifier>:<method>://path` are routed to a specific storage backend.
///
/// # Routing Rules
/// - If address contains an identifier that exists in the map -> route to that storage
/// - If address contains an unknown identifier -> fallback to default storage
/// - If address has no identifier -> route to default storage
/// - **Writes always go to default storage** (no identifier-based routing for writes)
///
/// # Example JSON-LD Config
/// ```json
/// {
///   "addressIdentifiers": {
///     "commit-storage": {"@id": "commitS3"},
///     "index-storage": {"@id": "indexS3"}
///   }
/// }
/// ```
#[derive(Clone, Debug)]
pub struct AddressIdentifierResolverStorage {
    /// Default storage for unmatched identifiers and all writes
    default: Arc<dyn Storage>,
    /// Map of identifier -> storage for routing reads
    identifier_map: std::sync::Arc<std::collections::HashMap<String, Arc<dyn Storage>>>,
}

impl AddressIdentifierResolverStorage {
    /// Create a new resolver storage.
    ///
    /// # Arguments
    /// - `default`: Storage to use for unmatched identifiers and all writes
    /// - `identifier_map`: Map of identifier string -> storage
    pub fn new(
        default: Arc<dyn Storage>,
        identifier_map: std::collections::HashMap<String, Arc<dyn Storage>>,
    ) -> Self {
        Self {
            default,
            identifier_map: std::sync::Arc::new(identifier_map),
        }
    }

    /// Route an address to the appropriate storage for reads.
    fn route(&self, address: &str) -> &Arc<dyn Storage> {
        if let Some(identifier) = fluree_db_core::extract_identifier(address) {
            if let Some(storage) = self.identifier_map.get(identifier) {
                return storage;
            }
        }
        // Fallback to default for unknown identifiers or no identifier
        &self.default
    }
}

#[async_trait]
impl StorageRead for AddressIdentifierResolverStorage {
    async fn read_bytes(
        &self,
        address: &str,
    ) -> std::result::Result<Vec<u8>, fluree_db_core::Error> {
        self.route(address).read_bytes(address).await
    }

    async fn read_bytes_hint(
        &self,
        address: &str,
        hint: fluree_db_core::ReadHint,
    ) -> std::result::Result<Vec<u8>, fluree_db_core::Error> {
        self.route(address).read_bytes_hint(address, hint).await
    }

    async fn read_byte_range(
        &self,
        address: &str,
        range: std::ops::Range<u64>,
    ) -> std::result::Result<Vec<u8>, fluree_db_core::Error> {
        self.route(address).read_byte_range(address, range).await
    }

    fn supports_ranged_reads(&self) -> bool {
        // No address to route on — claim support only if every routable
        // storage has it.
        self.default.supports_ranged_reads()
            && self
                .identifier_map
                .values()
                .all(fluree_db_core::StorageRead::supports_ranged_reads)
    }

    async fn exists(&self, address: &str) -> std::result::Result<bool, fluree_db_core::Error> {
        self.route(address).exists(address).await
    }

    /// List always uses the default storage
    async fn list_prefix(
        &self,
        prefix: &str,
    ) -> std::result::Result<Vec<String>, fluree_db_core::Error> {
        self.default.list_prefix(prefix).await
    }

    fn get_local(
        &self,
        address: &str,
    ) -> std::result::Result<Option<fluree_db_core::ContentBytes>, fluree_db_core::Error> {
        self.route(address).get_local(address)
    }

    fn get_local_ranged(
        &self,
        address: &str,
    ) -> std::result::Result<Option<Arc<dyn fluree_db_core::RangeSource>>, fluree_db_core::Error>
    {
        self.route(address).get_local_ranged(address)
    }

    fn permits_plaintext_cache(&self) -> bool {
        // No address to route on — permit only if every routable storage does.
        self.default.permits_plaintext_cache()
            && self
                .identifier_map
                .values()
                .all(fluree_db_core::StorageRead::permits_plaintext_cache)
    }

    fn is_remote(&self) -> bool {
        self.default.is_remote()
            || self
                .identifier_map
                .values()
                .any(fluree_db_core::StorageRead::is_remote)
    }

    /// The default storage's admin. Every write and every listing goes to
    /// the default, so it is the whole of what this node can rotate. Routed
    /// storages are read-only here and carry their own keys; a routing admin
    /// would rewrite blobs in storage this node only reads.
    fn encryption_admin(&self) -> Option<Arc<dyn fluree_db_core::EncryptionAdmin>> {
        self.default.encryption_admin()
    }
}

#[async_trait]
impl StorageWrite for AddressIdentifierResolverStorage {
    /// Writes always go to the default storage (MVP: no identifier-based write routing)
    async fn write_bytes(
        &self,
        address: &str,
        bytes: &[u8],
    ) -> std::result::Result<(), fluree_db_core::Error> {
        self.default.write_bytes(address, bytes).await
    }

    /// Deletes always go to the default storage
    async fn delete(&self, address: &str) -> std::result::Result<(), fluree_db_core::Error> {
        self.default.delete(address).await
    }

    async fn delete_unlogged(
        &self,
        address: &str,
        until: std::time::Instant,
    ) -> std::result::Result<bool, fluree_db_core::Error> {
        self.default.delete_unlogged(address, until).await
    }

    async fn delete_many(&self, addresses: &[String]) -> Vec<(String, fluree_db_core::Error)> {
        self.default.delete_many(addresses).await
    }

    /// Writes only ever went to the default storage, so that is what flushes.
    async fn sync(&self) -> std::result::Result<(), fluree_db_core::Error> {
        self.default.sync().await
    }
}

#[async_trait]
impl ContentAddressedWrite for AddressIdentifierResolverStorage {
    /// Content writes always go to the default storage
    async fn content_write_bytes_with_hash(
        &self,
        kind: ContentKind,
        namespace: &fluree_db_core::StorageNamespace,
        content_hash_hex: &str,
        bytes: &[u8],
    ) -> std::result::Result<ContentWriteResult, fluree_db_core::Error> {
        self.default
            .content_write_bytes_with_hash(kind, namespace, content_hash_hex, bytes)
            .await
    }

    async fn content_write_bytes(
        &self,
        kind: ContentKind,
        namespace: &fluree_db_core::StorageNamespace,
        bytes: &[u8],
    ) -> std::result::Result<ContentWriteResult, fluree_db_core::Error> {
        self.default
            .content_write_bytes(kind, namespace, bytes)
            .await
    }
}

impl StorageMethod for AddressIdentifierResolverStorage {
    fn storage_method(&self) -> &str {
        self.default.storage_method()
    }
}

/// Type-erased Fluree runtime type returned by `FlureeBuilder::build_client()`.
///
/// Now that `Fluree` no longer has a type parameter, this is a simple alias
/// kept for backward compatibility.
pub type FlureeClient = Fluree;

/// The key provider a builder carries once a key is configured: the one
/// place raw bytes or base64 become a provider, and the one place a
/// storage gets wrapped. A newtype so the builder stays `Debug` without
/// ever printing key material.
#[derive(Clone)]
struct ConfiguredKey(Arc<MultiKeyProvider>);

impl std::fmt::Debug for ConfiguredKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ConfiguredKey(<redacted>)")
    }
}

impl ConfiguredKey {
    fn from_bytes(key: [u8; 32]) -> Self {
        Self::from_keys(vec![EncryptionKey::new(key, 0)], 0).expect("one key, id 0, is current")
    }

    /// Base64 (standard or URL-safe), decoding to exactly 32 bytes.
    fn from_base64(key_str: &str) -> Result<Self> {
        let key = EncryptionKey::from_base64(key_str, 0)
            .map_err(|e| ApiError::config(format!("Invalid encryption key: {e}")))?;
        Self::from_keys(vec![key], 0)
    }

    fn from_keys(keys: Vec<EncryptionKey>, current_id: u32) -> Result<Self> {
        MultiKeyProvider::new(keys, current_id)
            .map(|provider| Self(Arc::new(provider)))
            .map_err(|e| ApiError::config(format!("Invalid encryption key set: {e}")))
    }

    /// The key or key set a storage config carries, already validated by
    /// the config parser for exclusivity and a current id.
    fn from_storage_config(
        storage_config: &fluree_db_connection::config::StorageConfig,
    ) -> Result<Option<Self>> {
        if let Some(key_str) = storage_config.aes256_key.as_deref() {
            return Self::from_base64(key_str).map(Some);
        }
        if storage_config.aes256_keys.is_empty() {
            return Ok(None);
        }
        let mut keys = Vec::with_capacity(storage_config.aes256_keys.len());
        for entry in &storage_config.aes256_keys {
            keys.push(
                EncryptionKey::from_base64(&entry.key, entry.id).map_err(|e| {
                    ApiError::config(format!("Invalid encryption key {}: {e}", entry.id))
                })?,
            );
        }
        let current = storage_config
            .aes256_current_key
            .ok_or_else(|| ApiError::config("AES256Keys requires AES256CurrentKey"))?;
        Self::from_keys(keys, current).map(Some)
    }

    fn key_ids(&self) -> Vec<u32> {
        fluree_db_crypto::KeyProvider::key_ids(&*self.0)
    }

    fn wrap(&self, storage: Arc<dyn Storage>) -> Arc<dyn Storage> {
        Arc::new(EncryptedStorage::with_arc_keys(
            storage,
            Arc::clone(&self.0),
        ))
    }
}

/// The keys a storage config encrypts its objects under, if it has any.
pub fn encryption_keys(
    storage_config: &fluree_db_connection::config::StorageConfig,
) -> Result<Option<Arc<MultiKeyProvider>>> {
    Ok(ConfiguredKey::from_storage_config(storage_config)?.map(|key| key.0))
}

/// Wrap `storage` in [`EncryptedStorage`] when the storage config carries
/// an `AES256Key`.
// Callers live in the native/aws storage builders; the no-native shape
// (wasm, or a native host building e.g. fluree-db-wasm's dep graph) has none.
#[cfg_attr(not(feature = "native"), allow(dead_code))]
fn encrypt_storage_from_config(
    storage: Arc<dyn Storage>,
    storage_config: &fluree_db_connection::config::StorageConfig,
) -> Result<Arc<dyn Storage>> {
    match ConfiguredKey::from_storage_config(storage_config)? {
        Some(key) => Ok(key.wrap(storage)),
        None => Ok(storage),
    }
}

/// Build an S3 storage instance from a StorageConfig.
///
/// Returns an `Arc<dyn Storage>` which may be either:
/// - `S3Storage` directly (if no encryption key is configured)
/// - `EncryptedStorage<S3Storage, ...>` (if `aes256_key` is set)
#[cfg(feature = "aws")]
async fn build_s3_storage_from_config(
    storage_config: &fluree_db_connection::config::StorageConfig,
) -> Result<Arc<dyn Storage>> {
    use fluree_db_connection::config::StorageType;
    use fluree_db_storage_aws::S3Storage;

    let StorageType::S3(s3_config) = &storage_config.storage_type else {
        return Err(ApiError::config("Expected S3 storage config"));
    };

    let sdk_config = fluree_db_connection::aws::get_or_init_sdk_config()
        .await
        .map_err(|e| ApiError::config(format!("Failed to get AWS SDK config: {e}")))?;

    let storage = S3Storage::new(
        sdk_config,
        fluree_db_connection::aws::s3_config_from(s3_config),
    )
    .await
    .map_err(|e| ApiError::config(format!("Failed to create S3 storage: {e}")))?;

    encrypt_storage_from_config(Arc::new(storage), storage_config)
}

/// Build a local (memory/file) storage instance from a StorageConfig.
#[cfg(feature = "native")]
async fn build_local_storage_from_config(
    storage_config: &fluree_db_connection::config::StorageConfig,
) -> Result<Arc<dyn Storage>> {
    use fluree_db_connection::config::StorageType;

    match &storage_config.storage_type {
        StorageType::Memory => {
            encrypt_storage_from_config(Arc::new(MemoryStorage::new()), storage_config)
        }
        StorageType::File => {
            let path = storage_config
                .path
                .as_ref()
                .ok_or_else(|| ApiError::config("File storage requires filePath"))?;
            let storage = FileStorage::new(path.as_ref());
            // Address-identifier storages are opened at client build — that
            // is startup, so the startup sweep of crash-orphaned staging
            // files is taken here explicitly.
            storage.sweep_orphaned_staging();
            storage.recover_wal_async().await?;
            encrypt_storage_from_config(Arc::new(storage), storage_config)
        }
        StorageType::S3(_) => Err(ApiError::config(
            "S3 storage in addressIdentifiers is only supported with 'aws' feature",
        )),
        StorageType::Unsupported { type_iri, .. } => Err(ApiError::config(format!(
            "Unsupported storage type in addressIdentifiers: {type_iri}"
        ))),
    }
}

/// Build a memory storage instance from a StorageConfig (non-native fallback).
#[cfg(not(feature = "native"))]
async fn build_local_storage_from_config(
    storage_config: &fluree_db_connection::config::StorageConfig,
) -> Result<Arc<dyn Storage>> {
    use fluree_db_connection::config::StorageType;

    match &storage_config.storage_type {
        StorageType::Memory => Ok(Arc::new(MemoryStorage::new())),
        StorageType::File => Err(ApiError::config(
            "File storage in addressIdentifiers requires 'native' feature",
        )),
        StorageType::S3(_) => Err(ApiError::config(
            "S3 storage in addressIdentifiers requires 'aws' feature",
        )),
        StorageType::Unsupported { type_iri, .. } => Err(ApiError::config(format!(
            "Unsupported storage type in addressIdentifiers: {type_iri}"
        ))),
    }
}

/// Check if background indexing is enabled in the parsed connection config.
///
/// Defaults to `true` when not explicitly configured — indexing is core
/// functionality and should require an explicit opt-out (e.g. a peer/transactor
/// that delegates indexing to a separate process).
fn is_indexing_enabled(config: &ConnectionConfig) -> bool {
    config
        .defaults
        .as_ref()
        .and_then(|d| d.indexing.as_ref())
        .and_then(|i| i.indexing_enabled)
        .unwrap_or(true)
}

/// Front `backend`'s remote stores with the disk artifact cache in the ledger
/// cache config's directory (or the default one). Applied by every
/// constructor that takes a backend, and again where one is handed to the
/// indexer; applying it twice changes nothing, and every application over one
/// directory shares one cache.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn with_artifact_cache(
    backend: StorageBackend,
    ledger_cache_config: Option<&LedgerManagerConfig>,
) -> StorageBackend {
    match ledger_cache_config {
        Some(config) => backend.with_disk_cache(&config.cache_dir),
        None => backend.with_disk_cache(&LedgerManagerConfig::default().cache_dir),
    }
}

/// Index builds stage plaintext under the indexer's `data_dir`, the system
/// temp directory when none is set. Over encrypted storage that copy sits
/// outside the encryption, so say so.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn warn_if_staging_plaintext(
    backend: &StorageBackend,
    config: &fluree_db_indexer::IndexerConfig,
) {
    let encrypted = backend
        .admin_storage()
        .is_some_and(|storage| !storage.permits_plaintext_cache());
    if encrypted && config.data_dir.is_none() {
        tracing::warn!(
            "encrypted storage: index build staging defaults to the system temp directory; \
             set the index staging directory (the server's --index-staging-dir, or \
             FlureeBuilder::with_index_staging_dir) to a directory on an encrypted volume"
        );
    }
}

/// wasm32 has no filesystem to cache to.
#[cfg(target_arch = "wasm32")]
pub(crate) fn with_artifact_cache(
    backend: StorageBackend,
    _ledger_cache_config: Option<&LedgerManagerConfig>,
) -> StorageBackend {
    backend
}

fn build_indexer_config(config: &ConnectionConfig) -> wasm_compat::IndexerConfig {
    let mut indexer_config = wasm_compat::IndexerConfig::default();

    // Apply gc_max_old_indexes from config if present
    if let Some(max_old) = config
        .defaults
        .as_ref()
        .and_then(|d| d.indexing.as_ref())
        .and_then(|i| i.max_old_indexes)
    {
        indexer_config.gc_max_old_indexes = max_old.min(u32::MAX as u64) as u32;
    }

    // Apply gc_min_time_mins from config if present
    if let Some(min_time) = config
        .defaults
        .as_ref()
        .and_then(|d| d.indexing.as_ref())
        .and_then(|i| i.gc_min_time_mins)
    {
        indexer_config.gc_min_time_mins = min_time.min(u32::MAX as u64) as u32;
    }

    if let Some(ceiling) = config
        .defaults
        .as_ref()
        .and_then(|d| d.indexing.as_ref())
        .and_then(|i| i.gc_hard_max_old_indexes)
    {
        indexer_config.gc_hard_max_old_indexes = Some(ceiling.min(u32::MAX as u64) as u32);
    }

    indexer_config
}

/// Derive `IndexConfig` from `ConnectionConfig` defaults (or fall back to compiled defaults).
///
/// Used by `FlureeBuilder::from_json_ld()` to extract indexing thresholds from the
/// parsed JSON-LD connection config.
fn derive_index_config(config: &ConnectionConfig) -> IndexConfig {
    let indexing = config.defaults.as_ref().and_then(|d| d.indexing.as_ref());

    IndexConfig {
        reindex_min_bytes: indexing
            .and_then(|i| i.reindex_min_bytes)
            .map(|v| v as usize)
            .unwrap_or(server_defaults::DEFAULT_REINDEX_MIN_BYTES),
        reindex_max_bytes: indexing
            .and_then(|i| i.reindex_max_bytes)
            .map(|v| v as usize)
            .unwrap_or_else(server_defaults::default_reindex_max_bytes),
    }
}

/// Builder for creating Fluree instances
///
/// Provides a fluent API for configuring storage, cache, and nameservice options.
///
/// This is the **single construction path** for all Fluree instances. Both
/// programmatic (Rust embedder) and config-based (JSON-LD) construction go
/// through this builder.
///
/// ## Typed vs Dynamic Builds
///
/// - **Typed builds** (`build()`, `build_memory()`, `build_s3()`) return concrete
///   `Fluree` types — best for Rust embedders who know the storage backend
///   at compile time.
/// - **Dynamic build** (`build_client()`) returns `FlureeClient` (type-erased) —
///   used when the storage backend is determined at runtime from config.
///
/// All `build*` methods (including the synchronous ones) must be called
/// within a tokio runtime: whenever ledger caching is enabled (the
/// default), building spawns the local cache event listener task.
#[derive(Debug, Clone, Default)]
pub struct FlureeBuilder {
    config: ConnectionConfig,
    #[cfg(feature = "native")]
    storage_path: Option<String>,
    /// Durability for file storage built directly from `storage_path`.
    /// `None` leaves the choice to `FileStorage::new` (environment, else the
    /// default). Connection-config builds carry it in the config instead.
    #[cfg(feature = "native")]
    storage_durability: Option<fluree_db_core::Durability>,
    /// Owner of this process's WAL when the storage root is shared by
    /// several processes. See `FileStorage::with_wal_owner`.
    #[cfg(feature = "native")]
    storage_wal_owner: Option<String>,
    /// Hold the file storage root's lock for the instance's lifetime.
    /// See [`FlureeBuilder::without_storage_lock`].
    #[cfg(feature = "native")]
    storage_unlocked: bool,
    /// Optional encryption key (base64-encoded or raw 32 bytes)
    encryption_key: Option<ConfiguredKey>,
    /// How a file-backed instance proves permanent erasures.
    #[cfg(feature = "native")]
    erasure: Option<retention::erasure::ErasureConfig>,
    /// How it checks erasure receipts without proving.
    #[cfg(feature = "native")]
    erasure_verifier: Option<Arc<retention::erasure::Verifier>>,
    /// Optional ledger cache configuration (enables LedgerManager)
    ledger_cache_config: Option<LedgerManagerConfig>,
    /// Optional background indexing configuration.
    /// When set, `build()` will spawn a `BackgroundIndexerWorker`.
    indexing_config: Option<IndexingBuilderConfig>,
    /// Exclusion against other indexer workers on the same storage. Required
    /// for a supplied nameservice to get a background indexer; see
    /// [`FlureeBuilder::with_index_fence`].
    #[cfg(not(target_arch = "wasm32"))]
    index_fence: Option<Arc<dyn fluree_db_indexer::IndexFence>>,
    /// Optional novelty backpressure thresholds (independent of background indexing).
    ///
    /// When set, these override the thresholds from `indexing_config` for
    /// `derive_indexing()`. Use `with_novelty_thresholds()` to set this without
    /// enabling background indexing — useful for CLI or embedded scenarios where
    /// the process is too short-lived for a background indexer.
    novelty_thresholds: Option<IndexConfig>,
    /// True once indexing configuration was explicitly supplied via
    /// [`with_indexing`], [`with_indexing_thresholds`], or
    /// [`with_indexer_config`] — as opposed to a constructor default
    /// (persistent builders pre-populate `indexing_config`, so
    /// `indexing_config.is_some()` cannot distinguish the two). Build
    /// paths that construct with background indexing disabled use this
    /// to warn instead of silently discarding an explicit config.
    ///
    /// [`with_indexing`]: FlureeBuilder::with_indexing
    /// [`with_indexing_thresholds`]: FlureeBuilder::with_indexing_thresholds
    /// [`with_indexer_config`]: FlureeBuilder::with_indexer_config
    indexer_config_user_set: bool,
    /// Where this instance's index builds stage; see
    /// [`FlureeBuilder::with_index_staging_dir`]. Kept apart from
    /// `indexing_config`, which `without_indexing` drops, because a reindex
    /// runs with background indexing off too.
    index_staging_dir: Option<std::path::PathBuf>,
    /// Open the storage as a reader of a root another process writes.
    /// See [`FlureeBuilder::read_only`].
    read_only: bool,
    /// Remote Fluree connection registry for SERVICE federation.
    remote_connections: remote_service::RemoteConnectionRegistry,
    /// Externally-supplied event bus. When set, `Fluree` uses this
    /// instance instead of allocating its own, so external publishers
    /// and subscribers on `Fluree::event_bus()` share one broadcast
    /// channel.
    event_bus: Option<Arc<fluree_db_nameservice::LedgerEventBus>>,
    /// Read-only remote mounts applied at build time (alias-prefixed).
    remote_mounts: Vec<RemoteMountSpec>,
    /// The identity context forwarded to the built `Fluree`: the secret
    /// resolver for `ConfigValue::SecretRef` hydration, the host-identity
    /// policy, and the AWS subject for Workload Identity Federation. See
    /// [`FlureeBuilder::with_secret_resolver`],
    /// [`FlureeBuilder::with_host_identity_policy`] and
    /// [`FlureeBuilder::with_aws_subject_credentials`].
    #[cfg(feature = "iceberg")]
    identity: fluree_db_iceberg::IdentityContext,
}

/// The identity context an instance starts with: no secret resolver, and the
/// operator's host-identity policy from the environment
/// ([`HostIdentityPolicy::from_env`](fluree_db_iceberg::HostIdentityPolicy::from_env)),
/// which allows every host identity when its variables are unset.
#[cfg(feature = "iceberg")]
fn default_identity_context() -> fluree_db_iceberg::IdentityContext {
    fluree_db_iceberg::IdentityContext {
        policy: fluree_db_iceberg::HostIdentityPolicy::from_env(),
        ..fluree_db_iceberg::IdentityContext::default()
    }
}

/// Configuration for background indexing in `FlureeBuilder`.
#[derive(Debug, Clone)]
pub struct IndexingBuilderConfig {
    /// Controls index building parameters (leaf sizes, GC, memory budget).
    pub indexer_config: IndexerConfig,
    /// Controls novelty backpressure thresholds.
    pub index_config: IndexConfig,
}

/// Default `IndexingBuilderConfig` for persistent storage (`file`, `s3`, `ipfs`).
///
/// Uses [`server_defaults::default_index_config`] for the novelty thresholds
/// (RAM-tiered hard threshold), so persistent Fluree instances built
/// programmatically get the same production-sized backpressure as the server
/// binary. `IndexConfig` itself has no `Default` impl — configuration policy
/// lives here in the API layer, not in the lower-level `fluree-db-ledger` crate.
fn default_indexing_builder_config() -> IndexingBuilderConfig {
    IndexingBuilderConfig {
        indexer_config: IndexerConfig::default(),
        index_config: server_defaults::default_index_config(),
    }
}

/// The leaflet cache for `config`'s budget. On encrypted storage part of it
/// starts reserved for the dictionary allowance and fenced reverse leaves,
/// and goes back to the leaflet cache as far as the data opened cannot use
/// them; unencrypted storage gives leaflets all of it.
fn make_leaflet_cache(
    config: &fluree_db_connection::ConnectionConfig,
    backend: &StorageBackend,
) -> std::sync::Arc<fluree_db_binary_index::LeafletCache> {
    const MB: u64 = 1024 * 1024;
    let budget = (config.cache.max_mb as u64).saturating_mul(MB);
    let encrypted = backend
        .admin_storage()
        .is_some_and(|storage| storage.encryption_admin().is_some());
    std::sync::Arc::new(if encrypted {
        fluree_db_binary_index::LeafletCache::with_reservable_budget(
            budget,
            config
                .cache
                .dictionary_max_mb
                .map(|mb| (mb as u64).saturating_mul(MB)),
        )
    } else {
        fluree_db_binary_index::LeafletCache::with_max_bytes(budget)
    })
}

/// Build a `RemoteServiceExecutor` from the connection registry, if any connections are registered.
fn build_remote_service(
    registry: remote_service::RemoteConnectionRegistry,
) -> Option<Arc<dyn fluree_db_query::remote_service::RemoteServiceExecutor>> {
    if registry.is_empty() {
        return None;
    }
    #[cfg(feature = "search-remote-client")]
    {
        Some(Arc::new(remote_service::HttpRemoteService::new(Arc::new(
            registry,
        ))))
    }
    #[cfg(not(feature = "search-remote-client"))]
    {
        tracing::warn!(
            "Remote connections registered but 'search-remote-client' feature is not enabled. \
             Remote SERVICE queries will fail at runtime."
        );
        None
    }
}

/// Runtime components assembled by each `build_*` path before `Fluree` construction.
///
/// Grouped so the private `finalize`/`finalize_with_backend` helpers don't exceed clippy's
/// `too_many_arguments` threshold as the runtime grows. Builder-derived settings
/// (`ledger_cache_config`, `config`, `remote_connections`) stay as separate params
/// since they come directly from `self`.
struct RuntimeParts {
    backend: StorageBackend,
    nameservice: NameServiceMode,
    event_bus: Arc<fluree_db_nameservice::LedgerEventBus>,
    indexing_mode: tx::IndexingMode,
    index_config: IndexConfig,
    /// Late-binding cell for the api's `LedgerManager`, shared with the
    /// background indexer's warm-on-write cache source. Filled in
    /// `finalize_with_backend` after `LedgerManager` is constructed.
    ledger_manager_cell: indexer_warm_cache::LedgerManagerCell,
    /// See [`FlureeBuilder::with_index_staging_dir`].
    index_staging_dir: Option<std::path::PathBuf>,
}

/// Spawn a background task that subscribes to `event_bus` and refreshes
/// `ledger_manager` on every commit / index publish; drops loaded
/// ledgers on retract.
///
/// `FlureeBuilder::build` calls this during `finalize_with_backend`
/// whenever a `LedgerManager` exists. External embedders constructing
/// `Fluree` via `Fluree::new` bypass the builder and may call this
/// directly if they want the same cache reconciliation.
pub fn spawn_local_cache_event_listener(
    event_bus: Arc<fluree_db_nameservice::LedgerEventBus>,
    ledger_manager: Arc<LedgerManager>,
) {
    // spawn_detached: tokio::spawn on native (as before); the browser event
    // loop on wasm32, where builds run without an ambient tokio runtime.
    crate::wasm_compat::spawn_detached(async move {
        let mut subscription = event_bus.subscribe(fluree_db_nameservice::SubscriptionScope::all());
        drop(event_bus);

        loop {
            match subscription.receiver.recv().await {
                // A new commit OR a new index head both move the ledger
                // forward relative to a cached follower view. Reconcile
                // on either: without the commit arm, a follower's cache
                // only advances when an index publish happens to follow,
                // leaving committed-but-unindexed writes invisible to
                // reads served by that node (the exact failure exercised
                // by raft failover — a write lands, replicates, applies
                // on every node, yet only the staging node's cache shows
                // it).
                Ok(fluree_db_nameservice::NameServiceEvent::LedgerCommitPublished {
                    ledger_id,
                    commit_t,
                    ..
                }) => {
                    // A cached handle already at or past this commit, whether
                    // this process installed it or applied it from the log,
                    // has nothing to reconcile; doing so would only re-read
                    // the record.
                    let own = match ledger_manager.get_loaded_handle(&ledger_id).await {
                        Some(handle) => handle.committed_t() >= commit_t,
                        None => false,
                    };
                    if !own {
                        reconcile_cached_ledger(&ledger_manager, &ledger_id).await;
                    }
                }
                Ok(fluree_db_nameservice::NameServiceEvent::LedgerIndexPublished {
                    ledger_id,
                    ..
                }) => {
                    reconcile_cached_ledger(&ledger_manager, &ledger_id).await;
                }
                // A branch shown again, or under a new ledger: a cached state
                // of an earlier one is reloaded.
                Ok(fluree_db_nameservice::NameServiceEvent::LedgerCreated {
                    ledger_id, ..
                }) => {
                    if let Ok(id) = LedgerId::parse(&ledger_id) {
                        ledger_manager.forget_root(&id);
                    }
                    reconcile_cached_ledger(&ledger_manager, &ledger_id).await;
                }
                Ok(fluree_db_nameservice::NameServiceEvent::LedgerRetracted {
                    ledger_id, ..
                }) => {
                    ledger_manager.disconnect(&ledger_id).await;
                    tracing::debug!(
                        alias = %ledger_id,
                        "local cache event listener disconnected retracted ledger"
                    );
                }
                // Its history changed in place: the cached state reloads.
                Ok(fluree_db_nameservice::NameServiceEvent::LedgerRefresh { ledger_id }) => {
                    ledger_manager.disconnect(&ledger_id).await;
                }
                Ok(_) => {}
                Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                    // The channel overflowed and dropped events. With
                    // commit publishes on the bus this is the only
                    // notice some ledger gets, so a bare log would leave
                    // its cache stale until the next event happens to
                    // land. Fall back to a catch-up sweep: re-reconcile
                    // every currently-loaded ledger against the
                    // nameservice head (a no-op for any already current).
                    //
                    // The sweep runs inline in this receive loop, so it
                    // does not drain the channel while it executes. If a
                    // future workload makes reconciles slow enough that
                    // the sweep itself keeps the receiver from draining,
                    // this could re-trigger Lagged. Not observed in
                    // practice; revisit with a bound or a provably-behind
                    // scope only if it proves to arise.
                    ledger_manager.forget_roots();
                    let aliases = ledger_manager.cached_aliases().await;
                    tracing::warn!(
                        skipped,
                        ledgers = aliases.len(),
                        "local cache event listener lagged; sweeping loaded ledgers"
                    );
                    for alias in aliases {
                        reconcile_cached_ledger(&ledger_manager, &alias).await;
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                    tracing::debug!("local cache event listener stopped");
                    break;
                }
            }
        }
    });
}

/// Reconcile one cached ledger against the current nameservice head.
/// A no-op when the cache is already current or the ledger isn't
/// loaded. Shared by the per-event path and the lag catch-up sweep.
async fn reconcile_cached_ledger(ledger_manager: &LedgerManager, ledger_id: &LedgerId) {
    match ledger_manager
        .notify(NsNotify {
            ledger_id: ledger_id.clone(),
            record: None,
        })
        .await
    {
        Ok(result) => {
            tracing::debug!(
                alias = %ledger_id,
                ?result,
                "local cache event listener reconciled ledger"
            );
        }
        Err(error) => {
            tracing::warn!(
                alias = %ledger_id,
                error = %error,
                "local cache event listener failed to reconcile ledger"
            );
        }
    }
}

impl FlureeBuilder {
    /// Create a new builder with default settings (memory storage).
    ///
    /// Equivalent to [`FlureeBuilder::memory()`] — ledger caching is enabled
    /// by default.
    pub fn new() -> Self {
        Self::memory()
    }

    /// Configure for file-based storage
    ///
    /// The path should be the root directory containing ledger data.
    ///
    /// Background indexing is enabled by default. Call [`without_indexing`] to
    /// opt out — typically only appropriate when a separate process (peer or
    /// dedicated indexer) owns index maintenance for this storage.
    ///
    /// [`without_indexing`]: FlureeBuilder::without_indexing
    #[cfg(feature = "native")]
    pub fn file(path: impl Into<String>) -> Self {
        let path = path.into();
        Self {
            config: ConnectionConfig::file(path.clone()),
            storage_path: Some(path),
            encryption_key: None,
            ledger_cache_config: Some(LedgerManagerConfig::default()),
            indexing_config: Some(default_indexing_builder_config()),
            novelty_thresholds: None,
            #[cfg(feature = "native")]
            storage_durability: None,
            #[cfg(feature = "native")]
            storage_wal_owner: None,
            #[cfg(feature = "native")]
            erasure: None,
            #[cfg(feature = "native")]
            erasure_verifier: None,
            #[cfg(feature = "native")]
            storage_unlocked: false,
            indexer_config_user_set: false,
            index_staging_dir: None,
            #[cfg(not(target_arch = "wasm32"))]
            index_fence: None,
            read_only: false,
            remote_connections: remote_service::RemoteConnectionRegistry::new(),
            event_bus: None,
            remote_mounts: Vec::new(),
            #[cfg(feature = "iceberg")]
            identity: default_identity_context(),
        }
    }

    /// Configure for memory-based storage
    pub fn memory() -> Self {
        Self {
            config: ConnectionConfig::memory(),
            #[cfg(feature = "native")]
            storage_path: None,
            encryption_key: None,
            ledger_cache_config: Some(LedgerManagerConfig::default()),
            indexing_config: None,
            novelty_thresholds: None,
            #[cfg(feature = "native")]
            storage_durability: None,
            #[cfg(feature = "native")]
            storage_wal_owner: None,
            #[cfg(feature = "native")]
            erasure: None,
            #[cfg(feature = "native")]
            erasure_verifier: None,
            #[cfg(feature = "native")]
            storage_unlocked: false,
            indexer_config_user_set: false,
            index_staging_dir: None,
            #[cfg(not(target_arch = "wasm32"))]
            index_fence: None,
            read_only: false,
            remote_connections: remote_service::RemoteConnectionRegistry::new(),
            event_bus: None,
            remote_mounts: Vec::new(),
            #[cfg(feature = "iceberg")]
            identity: default_identity_context(),
        }
    }

    /// Configure for S3-backed storage.
    ///
    /// This sets **index storage** to S3 and configures a **storage-backed nameservice**
    /// using the same S3 storage.
    ///
    /// Notes:
    /// - Requires the `aws` feature on `fluree-db-api`.
    /// - Region/credentials are resolved via the standard AWS SDK chain.
    /// - `endpoint` is required for parity (LocalStack/MinIO/AWS endpoints).
    #[cfg(feature = "aws")]
    pub fn s3(bucket: impl Into<String>, endpoint: impl Into<String>) -> Self {
        use fluree_db_connection::config::{PublisherConfig, PublisherType, S3StorageConfig};
        use fluree_db_connection::StorageConfig;

        let bucket = bucket.into();
        let endpoint = endpoint.into();

        let storage_id: Arc<str> = Arc::from("s3Storage");
        let s3 = S3StorageConfig {
            bucket: Arc::from(bucket),
            prefix: None,
            endpoint: Some(Arc::from(endpoint)),
            force_path_style: None,
            read_timeout_ms: None,
            write_timeout_ms: None,
            list_timeout_ms: None,
            max_retries: None,
            retry_base_delay_ms: None,
            retry_max_delay_ms: None,
            max_concurrent_requests: None,
            address_identifier: None,
        };

        let storage = StorageConfig {
            id: Some(storage_id.clone()),
            storage_type: StorageType::S3(s3),
            path: None,
            aes256_key: None,
            aes256_keys: Vec::new(),
            aes256_current_key: None,
            address_identifier: None,
            durability: None,
        };

        let publisher = PublisherConfig {
            id: Some(Arc::from("primaryPublisher")),
            publisher_type: PublisherType::Storage {
                storage: storage.clone(),
            },
        };

        let config = ConnectionConfig {
            index_storage: storage,
            commit_storage: None,
            primary_publisher: Some(publisher),
            ..Default::default()
        };

        Self {
            config,
            #[cfg(feature = "native")]
            storage_path: None,
            encryption_key: None,
            ledger_cache_config: Some(LedgerManagerConfig::default()),
            indexing_config: Some(default_indexing_builder_config()),
            novelty_thresholds: None,
            #[cfg(feature = "native")]
            storage_durability: None,
            #[cfg(feature = "native")]
            storage_wal_owner: None,
            #[cfg(feature = "native")]
            erasure: None,
            #[cfg(feature = "native")]
            erasure_verifier: None,
            #[cfg(feature = "native")]
            storage_unlocked: false,
            indexer_config_user_set: false,
            index_staging_dir: None,
            #[cfg(not(target_arch = "wasm32"))]
            index_fence: None,
            read_only: false,
            remote_connections: remote_service::RemoteConnectionRegistry::new(),
            event_bus: None,
            remote_mounts: Vec::new(),
            #[cfg(feature = "iceberg")]
            identity: default_identity_context(),
        }
    }

    /// Set S3 key prefix (e.g. `"ledgers/prod"`).
    #[cfg(feature = "aws")]
    pub fn s3_prefix(mut self, prefix: impl Into<String>) -> Self {
        if let StorageType::S3(s3) = &mut self.config.index_storage.storage_type {
            s3.prefix = Some(Arc::from(prefix.into()));
        }
        self
    }

    /// Address the bucket in the URL path rather than as a virtual host.
    ///
    /// Needed for S3-compatible stores without bucket-subdomain DNS —
    /// a plain MinIO at `http://minio:9000`, typically. An endpoint
    /// override alone still produces `http://bucket.minio:9000/...`.
    #[cfg(feature = "aws")]
    pub fn s3_force_path_style(mut self, path_style: bool) -> Self {
        if let StorageType::S3(s3) = &mut self.config.index_storage.storage_type {
            s3.force_path_style = Some(path_style);
        }
        self
    }

    /// Set S3 read timeout in milliseconds.
    #[cfg(feature = "aws")]
    pub fn s3_read_timeout_ms(mut self, ms: u64) -> Self {
        if let StorageType::S3(s3) = &mut self.config.index_storage.storage_type {
            s3.read_timeout_ms = Some(ms);
        }
        self
    }

    /// Set S3 write timeout in milliseconds.
    #[cfg(feature = "aws")]
    pub fn s3_write_timeout_ms(mut self, ms: u64) -> Self {
        if let StorageType::S3(s3) = &mut self.config.index_storage.storage_type {
            s3.write_timeout_ms = Some(ms);
        }
        self
    }

    /// Set S3 list timeout in milliseconds.
    #[cfg(feature = "aws")]
    pub fn s3_list_timeout_ms(mut self, ms: u64) -> Self {
        if let StorageType::S3(s3) = &mut self.config.index_storage.storage_type {
            s3.list_timeout_ms = Some(ms);
        }
        self
    }

    /// Set S3 max retries (retries after the initial attempt).
    #[cfg(feature = "aws")]
    pub fn s3_max_retries(mut self, n: u64) -> Self {
        if let StorageType::S3(s3) = &mut self.config.index_storage.storage_type {
            s3.max_retries = Some(n);
        }
        self
    }

    /// Set S3 retry base delay in milliseconds.
    #[cfg(feature = "aws")]
    pub fn s3_retry_base_delay_ms(mut self, ms: u64) -> Self {
        if let StorageType::S3(s3) = &mut self.config.index_storage.storage_type {
            s3.retry_base_delay_ms = Some(ms);
        }
        self
    }

    /// Set S3 retry max delay in milliseconds.
    #[cfg(feature = "aws")]
    pub fn s3_retry_max_delay_ms(mut self, ms: u64) -> Self {
        if let StorageType::S3(s3) = &mut self.config.index_storage.storage_type {
            s3.retry_max_delay_ms = Some(ms);
        }
        self
    }

    /// Set the maximum concurrent S3 SDK requests per storage instance.
    #[cfg(feature = "aws")]
    pub fn s3_max_concurrent_requests(mut self, n: usize) -> Self {
        if let StorageType::S3(s3) = &mut self.config.index_storage.storage_type {
            s3.max_concurrent_requests = Some(n.max(1));
        }
        self
    }

    /// Set the encryption key for storage encryption.
    ///
    /// When set, all data will be encrypted using AES-256-GCM before being
    /// written to storage. The key must be exactly 32 bytes.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let key = [0u8; 32]; // Use a secure key in production
    /// let fluree = FlureeBuilder::file("/data")
    ///     .with_encryption_key(key)
    ///     .build()?;
    /// ```
    /// Prove permanent erasures with `config` (file storage only; other
    /// builds refuse erasure requests).
    #[cfg(feature = "native")]
    pub fn with_erasure(mut self, config: retention::erasure::ErasureConfig) -> Self {
        self.erasure = Some(config);
        self
    }

    /// Check the receipts of erasures this instance reads or receives with
    /// `verifier`, without proving any (default: the pinned guest images).
    /// A prover's configuration brings its own.
    #[cfg(feature = "native")]
    pub fn with_erasure_verifier(mut self, verifier: Arc<retention::erasure::Verifier>) -> Self {
        self.erasure_verifier = Some(verifier);
        self
    }

    pub fn with_encryption_key(mut self, key: [u8; 32]) -> Self {
        self.encryption_key = Some(ConfiguredKey::from_bytes(key));
        self
    }

    /// Set the encryption key from a base64-encoded string.
    ///
    /// This is useful when loading keys from environment variables or config files.
    /// The decoded key must be exactly 32 bytes.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let fluree = FlureeBuilder::file("/data")
    ///     .with_encryption_key_base64("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=")?
    ///     .build()?;
    /// ```
    pub fn with_encryption_key_base64(mut self, base64_key: &str) -> Result<Self> {
        self.encryption_key = Some(ConfiguredKey::from_base64(base64_key)?);
        Ok(self)
    }

    /// Set a rotation key set: every key in `keys` decrypts, the one with
    /// id `current_id` encrypts new writes. Ids are recorded in envelope
    /// headers, so they must stay stable across restarts.
    ///
    /// # Errors
    ///
    /// Returns an error if `keys` is empty, two keys share an id, or no key
    /// has `current_id`.
    pub fn with_encryption_keys(
        mut self,
        keys: Vec<(u32, [u8; 32])>,
        current_id: u32,
    ) -> Result<Self> {
        let keys = keys
            .into_iter()
            .map(|(id, bytes)| EncryptionKey::new(bytes, id))
            .collect();
        self.encryption_key = Some(ConfiguredKey::from_keys(keys, current_id)?);
        Ok(self)
    }

    /// Ids of the configured encryption keys, current first; empty when
    /// the builder carries no key. Never the key material.
    pub fn encryption_key_ids(&self) -> Vec<u32> {
        self.encryption_key
            .as_ref()
            .map(ConfiguredKey::key_ids)
            .unwrap_or_default()
    }

    /// Create a builder from JSON-LD configuration.
    ///
    /// Parses a JSON-LD configuration document and extracts all settings including
    /// storage path, cache settings, encryption key, indexing config, address
    /// identifiers, and publisher/nameservice config.
    ///
    /// The returned builder can be further customized before calling a terminal
    /// build method (`build()`, `build_memory()`, `build_client()`, etc.).
    ///
    /// # Encryption Key from Environment
    ///
    /// The encryption key can be specified directly or via environment variable:
    ///
    /// ```json
    /// {
    ///   "@context": {
    ///     "@base": "https://ns.flur.ee/config/connection/",
    ///     "@vocab": "https://ns.flur.ee/system#"
    ///   },
    ///   "@graph": [
    ///     {
    ///       "@id": "storage",
    ///       "@type": "Storage",
    ///       "filePath": "/data/fluree",
    ///       "AES256Key": {"envVar": "FLUREE_ENCRYPTION_KEY"}
    ///     },
    ///     {"@id": "connection", "@type": "Connection", "indexStorage": {"@id": "storage"}}
    ///   ]
    /// }
    /// ```
    ///
    /// Nodes are located by `@id`, so every node needs one. The key should
    /// be base64-encoded, 32 bytes when decoded, and is honoured by every
    /// terminal build method.
    pub fn from_json_ld(json: &serde_json::Value) -> Result<Self> {
        let config = ConnectionConfig::from_json_ld(json)
            .map_err(|e| ApiError::config(format!("Invalid JSON-LD config: {e}")))?;

        // Extract path from storage config (used by typed file builds)
        #[cfg(feature = "native")]
        let storage_path = config
            .index_storage
            .path
            .as_ref()
            .map(std::string::ToString::to_string);

        let encryption_key = ConfiguredKey::from_storage_config(&config.index_storage)?;

        // Extract indexing config if enabled in JSON-LD defaults
        let indexing_config = if is_indexing_enabled(&config) {
            let indexer_config = build_indexer_config(&config);
            let index_config = derive_index_config(&config);
            Some(IndexingBuilderConfig {
                indexer_config,
                index_config,
            })
        } else {
            None
        };

        Ok(Self {
            config,
            #[cfg(feature = "native")]
            storage_path,
            encryption_key,
            ledger_cache_config: Some(LedgerManagerConfig::default()),
            indexing_config,
            novelty_thresholds: None,
            #[cfg(feature = "native")]
            storage_durability: None,
            #[cfg(feature = "native")]
            storage_wal_owner: None,
            #[cfg(feature = "native")]
            erasure: None,
            #[cfg(feature = "native")]
            erasure_verifier: None,
            #[cfg(feature = "native")]
            storage_unlocked: false,
            indexer_config_user_set: false,
            index_staging_dir: None,
            #[cfg(not(target_arch = "wasm32"))]
            index_fence: None,
            read_only: false,
            remote_connections: remote_service::RemoteConnectionRegistry::new(),
            event_bus: None,
            remote_mounts: Vec::new(),
            #[cfg(feature = "iceberg")]
            identity: default_identity_context(),
        })
    }

    /// Set the maximum cache size in MB.
    ///
    /// By default, cache size is calculated automatically based on 50% of
    /// available system memory. Use this method to override with a specific MB limit.
    pub fn cache_max_mb(mut self, max_mb: usize) -> Self {
        self.config.cache.max_mb = max_mb;
        self
    }

    /// On encrypted storage, set how many MB of the cache budget forward
    /// dictionary packs may hold decrypted whole, by default 60% of it. Data
    /// that cannot use it (version 1 envelopes, remote reads) gives it back
    /// to the leaflet cache; unencrypted storage never reserves it.
    pub fn cache_dictionary_max_mb(mut self, max_mb: usize) -> Self {
        self.config.cache.dictionary_max_mb = Some(max_mb);
        self
    }

    /// Set the query-result cache ceiling in MB.
    ///
    /// Opted-in answers are kept in a pool of their own, in addition to the
    /// [`cache_max_mb`](Self::cache_max_mb) budget, and nothing is allocated
    /// until a query opts in. Defaults to 10% of `cache_max_mb`; `0` disables
    /// result caching.
    pub fn query_result_cache_max_mb(mut self, max_mb: usize) -> Self {
        self.config.cache.query_result_max_mb = Some(max_mb);
        self
    }

    /// Set the maximum **on-disk** cache budget in MB, shared globally across
    /// Fluree's object storage and Iceberg data files.
    ///
    /// By default the disk budget auto-detects from available disk space. This
    /// sets a process-global default for caches created afterwards; the
    /// `FLUREE_DISK_CACHE_BUDGET_BYTES` env var still overrides it, and `0`
    /// disables disk caching. No effect without the `native` feature.
    pub fn disk_cache_max_mb(self, max_mb: usize) -> Self {
        #[cfg(feature = "native")]
        fluree_db_core::disk_cache::set_configured_budget_bytes((max_mb as u64) << 20);
        #[cfg(not(feature = "native"))]
        let _ = max_mb;
        self
    }

    /// Set the parallelism level
    pub fn parallelism(mut self, parallelism: usize) -> Self {
        self.config.parallelism = parallelism;
        self
    }

    /// Disable ledger caching.
    ///
    /// By default, ledger caching is enabled. Loaded ledgers are cached at
    /// the connection level, avoiding per-request ledger reloading. This
    /// is useful for long-running processes (servers, MCP, etc.).
    ///
    /// For one-shot CLI commands or short-lived processes, disabling the
    /// cache avoids unnecessary overhead (sweep task, bookkeeping).
    pub fn without_ledger_caching(mut self) -> Self {
        self.ledger_cache_config = None;
        self
    }

    /// Configure ledger caching with custom settings.
    ///
    /// Ledger caching is enabled by default with sensible defaults (30min TTL,
    /// 1min sweep). Use this to fine-tune:
    /// - `idle_ttl`: How long a ledger stays cached after last access
    /// - `sweep_interval`: How often the cache is checked for idle entries
    pub fn with_ledger_cache_config(mut self, config: LedgerManagerConfig) -> Self {
        self.ledger_cache_config = Some(config);
        self
    }

    /// Enable background indexing with default settings.
    ///
    /// Persistent builders (`file`, `s3`, `ipfs`) enable indexing by default,
    /// so this is mostly useful after [`without_indexing`] or on the `memory`
    /// builder. `build()` will spawn a `BackgroundIndexerWorker` that
    /// automatically indexes ledgers when novelty exceeds the soft threshold.
    /// Must be called within a tokio runtime context.
    ///
    /// [`without_indexing`]: FlureeBuilder::without_indexing
    pub fn with_indexing(mut self) -> Self {
        self.indexing_config = Some(default_indexing_builder_config());
        self.indexer_config_user_set = true;
        self
    }

    /// Disable background indexing on this builder.
    ///
    /// Persistent builders (`file`, `s3`, `ipfs`) enable indexing by default;
    /// call this to opt out. The only production reason to do so is when a
    /// separate process (a peer or dedicated indexer) owns index maintenance
    /// for the same storage — the transactor writes commits, the other process
    /// produces the index roots. Running without an indexer anywhere will
    /// accumulate novelty until the hard ceiling blocks writes.
    /// Set when file-storage writes are reported complete.
    ///
    /// Applies to storage built from a path. The default is
    /// [`Durability::Wal`](fluree_db_core::Durability::Wal); a
    /// deployment whose root is shared by several writers, such as a Raft
    /// cluster on a network mount, pins [`Durability::Sync`](fluree_db_core::Durability::Sync)
    /// so no single process owns the root's log.
    #[cfg(feature = "native")]
    pub fn with_storage_durability(mut self, durability: fluree_db_core::Durability) -> Self {
        self.storage_durability = Some(durability);
        self
    }

    /// Journal a storage root that other processes journal too, under a log
    /// this process owns. For a Raft cluster's shared payload store: each
    /// node passes its own id. See `FileStorage::with_wal_owner`.
    #[cfg(feature = "native")]
    pub fn with_storage_wal_owner(mut self, owner: impl Into<String>) -> Self {
        self.storage_wal_owner = Some(owner.into());
        self
    }

    /// Open file storage without locking its root against a second open.
    ///
    /// A file-backed instance locks its storage root by default. One
    /// instance owns a root: a second one on it, in another process or this
    /// one, does not see the first's commits, and both run indexing and
    /// sweeps over the same files. With the lock, building that second
    /// instance fails with [`ApiError::StorageInUse`]. Share a built `Fluree`
    /// by cloning it within a process, and run a server to share the root
    /// across processes.
    ///
    /// The lock lasts as long as the instance: it is released once the
    /// instance and every clone of it are dropped, or its process exits,
    /// however it exits. Any error taking it fails the build, including a
    /// filesystem that cannot lock, unless
    /// [`fluree_db_core::ALLOW_UNLOCKED_ENV_VAR`] allows opening such a root
    /// unprotected. Only file storage is locked. A root shared on purpose
    /// takes no lock: one journaled under per-process WALs
    /// ([`Self::with_storage_wal_owner`]), and one opened through a read-only
    /// nameservice. Opt out here for any other reader of a root that a
    /// separate process owns, such as a shared-storage query peer.
    #[cfg(feature = "native")]
    pub fn without_storage_lock(mut self) -> Self {
        self.storage_unlocked = true;
        self
    }

    /// Lock the file storage root, which is the default. Undoes
    /// [`Self::without_storage_lock`].
    #[cfg(feature = "native")]
    pub fn with_storage_lock(mut self) -> Self {
        self.storage_unlocked = false;
        self
    }

    /// Whether `lock` keeps every other process out of the root: not a root
    /// opened unprotected because its filesystem cannot lock.
    #[cfg(feature = "native")]
    fn excludes_others(lock: &Option<Arc<fluree_db_core::RootLock>>) -> bool {
        lock.as_ref().is_some_and(|lock| lock.is_locked())
    }

    /// The root lock this build takes, before the root is swept or its WAL
    /// replayed.
    #[cfg(feature = "native")]
    fn lock_storage_root(&self, path: &str) -> Result<Option<Arc<fluree_db_core::RootLock>>> {
        if self.storage_unlocked || self.storage_wal_owner.is_some() {
            return Ok(None);
        }
        use fluree_db_core::RootLockError;
        match fluree_db_core::RootLock::acquire(std::path::Path::new(path)) {
            Ok(lock) => Ok(Some(Arc::new(lock))),
            Err(RootLockError::Held { holder }) => Err(ApiError::StorageInUse {
                root: path.to_string(),
                holder,
            }),
            Err(RootLockError::Unsupported(error)) => Err(ApiError::config(format!(
                "storage '{path}' is on a filesystem that cannot lock it ({error}); set \
                 {}=true to open it without protection from a second process",
                fluree_db_core::ALLOW_UNLOCKED_ENV_VAR
            ))),
            Err(RootLockError::Io(error)) => Err(ApiError::Core(fluree_db_core::Error::io(
                format!("cannot lock storage '{path}': {error}"),
            ))),
        }
    }

    /// Apply the builder's durability and log owner, if chosen, to a storage
    /// built from `storage_path`.
    #[cfg(feature = "native")]
    fn file_storage(&self, path: &str) -> FileStorage {
        let mut storage = FileStorage::new(path);
        if let Some(durability) = self.storage_durability {
            storage = storage.with_durability(durability);
        }
        if let Some(owner) = &self.storage_wal_owner {
            storage = storage.with_wal_owner(owner.clone());
        }
        storage
    }

    /// Open the storage as a reader of a root another process writes, as a
    /// shared-storage query peer reads its transaction server's.
    ///
    /// [`build_client`](Self::build_client) then gives the backend's own
    /// nameservice read-only and runs no background indexer. A file root is
    /// opened without its WAL: the client never applies a log the writer
    /// left, at startup or on a missing file, and does not sweep its staging
    /// files. Those are the writer's to recover and clean up.
    pub fn read_only(mut self) -> Self {
        self.read_only = true;
        self
    }

    /// Exclude this instance's index builds and collector releases against
    /// other indexer workers on the same storage through `fence`, as every
    /// member of a Raft cluster must: see [`fluree_db_indexer::fence`].
    ///
    /// With [`build_client_with_nameservice`](Self::build_client_with_nameservice),
    /// a supplied read-write nameservice gets a background indexer only when a
    /// fence is set and indexing is configured. Without one, it indexes
    /// nothing, and the embedder indexes as it chooses.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn with_index_fence(mut self, fence: Arc<dyn fluree_db_indexer::IndexFence>) -> Self {
        self.index_fence = Some(fence);
        self
    }

    pub fn without_indexing(mut self) -> Self {
        self.indexing_config = None;
        // An explicit opt-out makes any later discard intentional, not
        // surprising — reset the flag so indexing-disabled build paths
        // don't warn.
        self.indexer_config_user_set = false;
        self
    }

    /// Enable background indexing with custom novelty thresholds.
    ///
    /// - `min_bytes`: soft threshold — triggers background indexing
    /// - `max_bytes`: hard threshold — blocks commits until indexed
    pub fn with_indexing_thresholds(mut self, min_bytes: usize, max_bytes: usize) -> Self {
        let index_config = IndexConfig {
            reindex_min_bytes: min_bytes,
            reindex_max_bytes: max_bytes,
        };
        self.indexing_config = Some(IndexingBuilderConfig {
            indexer_config: self
                .indexing_config
                .map(|c| c.indexer_config)
                .unwrap_or_default(),
            index_config,
        });
        self.indexer_config_user_set = true;
        self
    }

    /// Enable background indexing with an explicit [`IndexerConfig`].
    ///
    /// Controls index-build parameters that are otherwise defaults-only
    /// through the builder: `incremental_max_commits`, `run_budget_bytes`,
    /// leaf sizing, and `data_dir`. Novelty thresholds already set via
    /// [`with_indexing_thresholds`] are preserved; otherwise the
    /// production defaults apply.
    ///
    /// Two of these knobs deserve precision. `data_dir` is **not** a
    /// durability lever: the directories under it hold ephemeral,
    /// content-addressed build artifacts, and the canonical index lives in
    /// the content store afterward — nothing is lost by leaving the
    /// default. What it governs is where index builds stage their I/O and
    /// how much RAM that staging can consume: the default is
    /// `{system temp dir}/fluree-index`, usually a different filesystem
    /// from the ledger data and, on many Linux hosts, tmpfs — build
    /// artifacts staged in RAM, fast until a large build isn't. Set it
    /// when build staging should land on a specific disk. A `data_dir` set
    /// here is also [`with_index_staging_dir`]'s, so every build the instance
    /// runs stages there, not only the background worker's.
    /// `incremental_max_commits` is two-sided rather than bigger-is-better:
    /// a commit gap above it falls back to a full rebuild, but larger
    /// windows touch more leaves and erode the incremental advantage.
    ///
    /// Takes effect on the build paths that start an in-process indexer:
    /// [`build`], `build_s3*`, and the encrypted variants. It is a no-op
    /// under [`build_memory`] (background indexing is unconditionally
    /// disabled there; a `tracing::warn!` is emitted when an explicitly-set
    /// config is discarded) and is not honored by [`build_with`],
    /// [`Fluree::from_backend`], or [`Fluree::with_indexing_mode`], which
    /// construct without an in-process worker. Provider hooks set on the
    /// supplied config (`ledger_config_provider`, `warm_cache_source`)
    /// are replaced by
    /// the API layer's own wiring at build time.
    ///
    /// [`with_indexing_thresholds`]: FlureeBuilder::with_indexing_thresholds
    /// [`build`]: FlureeBuilder::build
    /// [`build_memory`]: FlureeBuilder::build_memory
    /// [`build_with`]: FlureeBuilder::build_with
    /// [`with_index_staging_dir`]: FlureeBuilder::with_index_staging_dir
    pub fn with_indexer_config(mut self, indexer_config: IndexerConfig) -> Self {
        let index_config = self
            .indexing_config
            .map(|c| c.index_config)
            .unwrap_or_else(server_defaults::default_index_config);
        if let Some(dir) = &indexer_config.data_dir {
            self.index_staging_dir = Some(dir.clone());
        }
        self.indexing_config = Some(IndexingBuilderConfig {
            indexer_config,
            index_config,
        });
        self.indexer_config_user_set = true;
        self
    }

    /// Stage this instance's index builds under `dir` instead of
    /// `{system temp dir}/fluree-index`.
    ///
    /// A full rebuild is an external sort: it stages sorted commit runs,
    /// dictionaries and leaves under `dir` while it runs, and removes them
    /// when it ends. They are plaintext even over encrypted storage, so an
    /// encrypted deployment puts `dir` on an encrypted volume. Every build
    /// the instance runs stages here: the background worker's,
    /// [`Fluree::reindex`], [`Fluree::build_index`], and a rebuild after an
    /// erasure purge. A worker the embedder starts itself takes it through
    /// [`Fluree::worker_indexer_config`].
    ///
    /// Unlike the rest of the indexer configuration, it survives
    /// [`without_indexing`](Self::without_indexing): a reindex runs without
    /// a background worker too.
    pub fn with_index_staging_dir(mut self, dir: impl Into<std::path::PathBuf>) -> Self {
        self.index_staging_dir = Some(dir.into());
        self
    }

    /// Set how often the background indexer re-sweeps for stalled ledgers.
    ///
    /// `Duration::ZERO` disables the re-sweep. The sweep the worker performs at
    /// start-up always runs — see [`fluree_db_indexer::IndexerConfig::catchup_interval`].
    ///
    /// No-op unless background indexing is enabled, since it configures the
    /// worker; call it after `with_indexing*`.
    /// Mint new commit and transaction CIDs with `alg` (SHA2-256 by
    /// default). Index and other content stays SHA2-256, and existing
    /// objects keep the hash they were written with.
    pub fn with_content_hash(mut self, alg: fluree_db_core::HashAlgorithm) -> Self {
        self.config.content_hash = alg;
        self
    }

    pub fn with_indexer_catchup_interval(mut self, interval: std::time::Duration) -> Self {
        if let Some(cfg) = self.indexing_config.take() {
            self.indexing_config = Some(IndexingBuilderConfig {
                indexer_config: cfg.indexer_config.with_catchup_interval(interval),
                index_config: cfg.index_config,
            });
        }
        self
    }

    /// Declare that another worker owns catch-up for this nameservice, so the
    /// background indexer this builder spawns must not sweep.
    ///
    /// Both sweeps are skipped — the start-up one and the periodic re-sweep.
    /// Everything else about the worker is unchanged: post-commit triggers,
    /// admin reindex, the max-novelty nudge, and maintenance holds all keep
    /// working, because they route through `IndexerHandle` rather than the
    /// sweeps.
    ///
    /// Raft is the case this exists for. Every node builds a `Fluree` through
    /// this builder and so runs a node-scope worker, while the leader
    /// additionally runs a leader-scope worker wired to the consensus event
    /// bus. Catch-up belongs to the leader-scope one: it is the worker raft
    /// starts and stops with leadership, and it is the only one whose publishes
    /// land. `RaftNameService::publish_index` swallows the `ForwardToLeader`
    /// that `client_write` returns on a non-leader, so a follower's build pays
    /// its full cost, is told it succeeded, and advances no index head. Left
    /// enabled here, the leader would sweep twice over independent `states`
    /// maps — `trigger_if_idle` cannot see the other worker's claim, so the
    /// same ledger is queued and built concurrently — and every follower would
    /// begin building into that no-op.
    ///
    /// Prefer this over `without_indexing()` for that case. `without_indexing()`
    /// leaves `IndexingMode::Disabled`, which also turns off `admin::reindex`
    /// and `admin::trigger_index` (they answer `ApiError::IndexingDisabled`),
    /// drops the `cancel` + `wait_for_idle` quiesce that ledger drop and branch
    /// purge rely on, and silently no-ops the max-novelty nudge.
    ///
    /// No-op unless background indexing is enabled, since it configures the
    /// worker; call it after `with_indexing*`.
    pub fn without_indexer_catchup_sweeps(mut self) -> Self {
        if let Some(cfg) = self.indexing_config.take() {
            self.indexing_config = Some(IndexingBuilderConfig {
                indexer_config: cfg.indexer_config.with_catchup_sweeps(false),
                index_config: cfg.index_config,
            });
        }
        self
    }

    /// Override index garbage-collection retention. `None` leaves a setting at its
    /// default; order relative to [`Self::with_indexing_thresholds`] does not
    /// matter, since each preserves the other's half of the config.
    ///
    /// `min_time_mins` is the age guard: a superseded version is kept that long
    /// so a query that started on it can finish. `hard_max_old_indexes` is a
    /// ceiling (default 10) past which versions go whatever their age, and
    /// `max_old_indexes` an optional floor (default 0) kept whatever its age.
    /// The ceiling bounds retained versions, not bytes, and can release
    /// artifacts a query still reading an older version needs; see
    /// `CleanGarbageConfig::hard_max_old_indexes` in `fluree_db_indexer::gc`
    /// for the trade-off. To remove it, set
    /// `IndexerConfig::gc_hard_max_old_indexes` to `None`.
    pub fn with_gc_settings(
        mut self,
        max_old_indexes: Option<u32>,
        min_time_mins: Option<u32>,
        hard_max_old_indexes: Option<u32>,
    ) -> Self {
        let existing = self.indexing_config.take();
        let index_config = existing
            .as_ref()
            .map(|c| c.index_config.clone())
            .unwrap_or_else(server_defaults::default_index_config);
        let mut indexer_config = existing.map(|c| c.indexer_config).unwrap_or_default();
        if let Some(v) = max_old_indexes {
            indexer_config.gc_max_old_indexes = v;
        }
        if let Some(v) = min_time_mins {
            indexer_config.gc_min_time_mins = v;
        }
        if hard_max_old_indexes.is_some() {
            indexer_config.gc_hard_max_old_indexes = hard_max_old_indexes;
        }
        if max_old_indexes.is_some() || min_time_mins.is_some() || hard_max_old_indexes.is_some() {
            // An explicit retention choice deserves the same "this build path
            // discards indexer config" warning as any other explicit setter.
            self.indexer_config_user_set = true;
        }
        self.indexing_config = Some(IndexingBuilderConfig {
            indexer_config,
            index_config,
        });
        self
    }

    /// Set novelty backpressure thresholds without enabling background indexing.
    ///
    /// Use this for short-lived processes (CLI, one-shot scripts) that need
    /// the correct commit-blocking limits but exit before a background indexer
    /// could finish. The thresholds take priority over any values set via
    /// `with_indexing()` or `with_indexing_thresholds()`.
    pub fn with_novelty_thresholds(mut self, min_bytes: usize, max_bytes: usize) -> Self {
        self.novelty_thresholds = Some(IndexConfig {
            reindex_min_bytes: min_bytes,
            reindex_max_bytes: max_bytes,
        });
        self
    }

    /// Use a caller-supplied `LedgerEventBus` instead of allocating
    /// a new one on `build*`.
    ///
    /// Every consumer that subscribes via `Fluree::event_bus()`
    /// (including the cache event listener spawned on build) then
    /// observes notifications from every publisher wired to the
    /// supplied bus, with no bridge task between separate instances.
    pub fn with_event_bus(mut self, bus: Arc<fluree_db_nameservice::LedgerEventBus>) -> Self {
        self.event_bus = Some(bus);
        self
    }

    /// Returns the caller-supplied event bus if one was set via
    /// [`with_event_bus`](Self::with_event_bus), otherwise allocates
    /// a fresh bus with the historical default capacity. Called from
    /// every `build_*` path so the override behaviour is uniform.
    fn resolve_event_bus(&self) -> Arc<fluree_db_nameservice::LedgerEventBus> {
        self.event_bus
            .clone()
            .unwrap_or_else(|| Arc::new(fluree_db_nameservice::LedgerEventBus::new(1024)))
    }

    /// Register a remote Fluree connection for SERVICE federation.
    ///
    /// The `name` is used in SPARQL queries as `SERVICE <fluree:remote:name/ledger> { ... }`.
    pub fn remote_connection(
        mut self,
        name: impl Into<String>,
        base_url: impl Into<String>,
        token: Option<String>,
    ) -> Self {
        self.remote_connections
            .register(name, remote_service::RemoteConnection::new(base_url, token));
        self
    }

    /// Mount a remote Fluree's ledgers read-only under the spec's alias
    /// prefix (e.g. prefix `acme` exposes remote `inventory:main` as
    /// `acme/inventory:main`).
    ///
    /// Reads (nameservice lookups and CAS content) route to the mount;
    /// writes to mounted aliases fail with a "read-only remote mount" error.
    /// Registering a second mount with the same prefix replaces the first.
    ///
    /// Mounts require a read-write local nameservice; on a read-only
    /// (proxy-peer) instance they are ignored with an error log.
    pub fn with_remote_mount(mut self, spec: RemoteMountSpec) -> Self {
        self.remote_mounts.retain(|m| m.prefix != spec.prefix);
        self.remote_mounts.push(spec);
        self
    }

    /// Inject a secret resolver used to hydrate `ConfigValue::SecretRef` auth
    /// references in Iceberg graph sources built by this builder. It is forwarded
    /// to the finalized `Fluree`. Most hosts inject per-request via
    /// [`Fluree::with_secret_resolver`] instead; use this for a build-time default.
    ///
    /// Gated on `iceberg` ONLY (not `native`): the no-native BYO-IAM `SecretRef`
    /// surface this exists for must be available on a per-lambda fast path.
    #[cfg(feature = "iceberg")]
    pub fn with_secret_resolver(
        mut self,
        resolver: Arc<dyn fluree_db_iceberg::SecretResolver>,
    ) -> Self {
        self.identity.secret_resolver = Some(resolver);
        self
    }

    /// Set which host-derived identities graph sources built by this instance
    /// may use (the ambient AWS chain, the GCE metadata server, the host's
    /// gcloud ADC, host-signed Workload Identity Federation). Defaults to
    /// [`HostIdentityPolicy::from_env`](fluree_db_iceberg::HostIdentityPolicy::from_env),
    /// the operator's `FLUREE_GRAPH_SOURCE_HOST_IDENTITIES` and
    /// `FLUREE_GRAPH_SOURCE_AMBIENT_BUCKETS`, which allows all of them when
    /// neither is set.
    /// Forwarded to the finalized `Fluree`; see [`Fluree::with_host_identity_policy`].
    #[cfg(feature = "iceberg")]
    pub fn with_host_identity_policy(
        mut self,
        policy: fluree_db_iceberg::HostIdentityPolicy,
    ) -> Self {
        self.identity.policy = policy;
        self
    }

    /// Set the AWS credentials that sign Workload Identity Federation subject
    /// tokens for Google graph-source identities, instead of the host's own
    /// aws-config chain. Forwarded to the finalized `Fluree`; see
    /// [`Fluree::with_aws_subject_credentials`].
    #[cfg(feature = "iceberg")]
    pub fn with_aws_subject_credentials(
        mut self,
        subject: Arc<dyn fluree_db_iceberg::AwsSubjectCredentials>,
    ) -> Self {
        self.identity.aws_subject = Some(subject);
        self
    }

    /// Build a file-backed Fluree instance
    ///
    /// Returns an error if storage_path is not set. A key set on the builder
    /// (`with_encryption_key*()` or `AES256Key` in JSON-LD) encrypts the
    /// storage; the file nameservice stays plaintext.
    ///
    /// Indexing is enabled by default for `file`-constructed builders; call
    /// `without_indexing()` to opt out (see that method for when that's
    /// appropriate). When indexing is enabled, a `BackgroundIndexerWorker` is
    /// spawned on the tokio runtime, so `build()` must be called within a
    /// tokio context.
    ///
    /// It recovers the storage root's WAL on the calling thread.
    /// From async code, use [`Self::build_async`].
    #[cfg(feature = "native")]
    pub fn build(mut self) -> Result<Fluree> {
        let (storage, root_lock) = self.open_file_storage()?;
        storage.recover_wal()?;
        // A store from before name bindings moves to the current format.
        let nameservice = FileNameService::with_storage(storage.clone());
        nameservice.migrate_blocking()?;
        let locked = Self::excludes_others(&root_lock);
        Ok(self
            .build_file(storage, nameservice, locked)
            .holding(root_lock))
    }

    /// Build a file-backed Fluree instance, recovering the storage root's WAL
    /// without blocking the caller.
    ///
    /// It builds the same instance as [`Self::build`].
    #[cfg(feature = "native")]
    pub async fn build_async(mut self) -> Result<Fluree> {
        let (storage, root_lock) = self.open_file_storage()?;
        let startup_storage = storage.clone();
        let (nameservice, root_lock) = Self::holding_root(root_lock, async move {
            startup_storage.recover_wal_async().await?;
            // A store from before name bindings moves to the current format.
            let nameservice = FileNameService::with_storage(startup_storage);
            Box::pin(nameservice.migrate()).await?;
            Ok(nameservice)
        })
        .await?;
        let locked = Self::excludes_others(&root_lock);
        Ok(self
            .build_file(storage, nameservice, locked)
            .holding(root_lock))
    }

    /// Run a build's startup work on its root in a task that holds
    /// `root_lock` until the work ends. The work goes on when the caller
    /// stops waiting (WAL replay runs on the blocking pool, the nameservice
    /// migration writes the store), so the lock must not go with the caller's
    /// future.
    #[cfg(feature = "native")]
    async fn holding_root<T: Send + 'static>(
        root_lock: Option<Arc<fluree_db_core::RootLock>>,
        work: impl std::future::Future<Output = Result<T>> + Send + 'static,
    ) -> Result<(T, Option<Arc<fluree_db_core::RootLock>>)> {
        tokio::spawn(async move { work.await.map(|done| (done, root_lock)) })
            .await
            .map_err(|e| ApiError::internal(format!("storage startup task failed: {e}")))?
    }

    /// Takes the builder's storage path and opens its file storage, with
    /// the root's lock when one was asked for.
    ///
    /// Building an instance is startup, so this starts the sweep of staging
    /// files a crash left behind. The sweep runs once per base path per
    /// process. The file nameservice shares the tree and needs no sweep of its own.
    #[cfg(feature = "native")]
    fn open_file_storage(
        &mut self,
    ) -> Result<(FileStorage, Option<Arc<fluree_db_core::RootLock>>)> {
        self.refuse_read_only("build")?;
        let path = self
            .storage_path
            .take()
            .ok_or_else(|| ApiError::config("File storage requires a path"))?;
        let root_lock = self.lock_storage_root(&path)?;
        let storage = self.file_storage(&path);
        storage.sweep_orphaned_staging();
        Ok((storage, root_lock))
    }

    /// Assembles a file-backed instance over `storage`, whose WAL is already
    /// recovered, and its `nameservice`, already in the current format.
    /// `locked`: the instance holds the root's lock, so it is the only writer
    /// and may collect commit and transaction garbage.
    #[cfg(feature = "native")]
    fn build_file(
        mut self,
        storage: FileStorage,
        nameservice: FileNameService,
        locked: bool,
    ) -> Fluree {
        let event_bus = self.resolve_event_bus();
        let notifying =
            fluree_db_nameservice::NotifyingNameService::new(nameservice, event_bus.clone());
        let stored = self.encrypt_if_configured(Arc::new(storage));
        let pins = locked.then(|| Arc::new(fluree_db_core::BlobPins::new()));
        let (stored, erasure) = self.erasure_storage(stored, pins.clone());
        let backend = StorageBackend::Managed(stored);
        let index_config = self.derive_indexing();
        let ns_mode = NameServiceMode::ReadWrite(Arc::new(notifying.clone()));
        let ledger_manager_cell = Self::new_ledger_manager_cell();
        let indexing_mode =
            self.start_background_indexing(&backend, &notifying, &ledger_manager_cell);
        let mut fluree = Self::finalize_with_backend(
            self.ledger_cache_config,
            self.config,
            RuntimeParts {
                backend,
                nameservice: ns_mode,
                event_bus,
                indexing_mode,
                index_config,
                ledger_manager_cell,
                index_staging_dir: self.index_staging_dir,
            },
            self.remote_connections,
            self.remote_mounts,
            #[cfg(feature = "iceberg")]
            self.identity,
        );
        // The storage root's lock keeps every other process out.
        if locked {
            fluree.retention.watch.set_sole_writer();
            erasure.index.set_sole_writer();
        }
        let _ = fluree.retention.erasure.set(erasure);
        fluree.root.pins = pins;
        fluree
    }

    /// Front file storage with erasure: every read of an erased commit
    /// reads its verified replacement, whether or not this instance proves
    /// erasures itself.
    #[cfg(feature = "native")]
    fn erasure_storage(
        &mut self,
        stored: Arc<dyn Storage>,
        pins: Option<Arc<fluree_db_core::BlobPins>>,
    ) -> (Arc<dyn Storage>, Arc<retention::erasure::ErasureRuntime>) {
        let config = self.erasure.take();
        let verifier = match (&config, self.erasure_verifier.take()) {
            (Some(config), _) => config.verifier.clone(),
            (None, Some(verifier)) => verifier,
            (None, None) => Default::default(),
        };
        let index = Arc::new(retention::erasure::index::ErasureIndex::new(
            stored.clone(),
            verifier,
        ));
        let condemned = Arc::new(collect::Condemned::default());
        let storage: Arc<dyn Storage> = Arc::new(retention::erasure::index::ErasureStorage::new(
            stored,
            index.clone(),
            pins,
            condemned.clone(),
        ));
        (
            storage,
            Arc::new(retention::erasure::ErasureRuntime::new(
                index, condemned, config,
            )),
        )
    }

    /// Build a Fluree instance with custom storage and nameservice.
    ///
    /// Use this when you need a storage or nameservice backend that isn't
    /// covered by the built-in `build()` / `build_memory()` / `build_s3()`
    /// methods (e.g. proxy storage for peer mode).
    ///
    /// Honors the builder's cache settings and novelty thresholds, but does
    /// **not** start background indexing (`indexing_mode` is `Disabled`);
    /// use `build()` / `build_s3*()` when an in-process indexer is needed.
    /// Warn when explicitly-supplied indexing configuration is about to be
    /// discarded by a build path that constructs with background indexing
    /// disabled.
    ///
    /// Keyed on `indexer_config_user_set` rather than
    /// `indexing_config.is_some()`: persistent builders (`file`, `s3`, …)
    /// pre-populate a default config, so `is_some()` would warn on every
    /// defaulted builder routed through these paths. Only an explicit
    /// setter call makes the discard surprising. Note the narrow scope:
    /// novelty thresholds still flow through `derive_indexing()` as commit
    /// backpressure on every build path — what these paths discard is the
    /// in-process background indexer (and any `IndexerConfig` knobs such
    /// as `data_dir` or `incremental_max_commits`).
    /// Refuse [`read_only`](Self::read_only) on a build path that opens the
    /// storage as its writer: only [`build_client`](Self::build_client)
    /// honors it, and a reader that came back a writer would recover,
    /// sweep and index another process's root.
    #[cfg(any(feature = "native", feature = "aws", feature = "ipfs"))]
    fn refuse_read_only(&self, build_path: &'static str) -> Result<()> {
        if self.read_only {
            return Err(ApiError::config(format!(
                "read_only() is honored by build_client(); {build_path}() opens the storage \
                 as its writer"
            )));
        }
        Ok(())
    }

    /// [`Self::refuse_read_only`] for a build path that cannot fail: memory
    /// storage, which no other process writes, or a nameservice mode the
    /// caller chose.
    fn warn_if_discarding_read_only(&self, build_path: &'static str) {
        if self.read_only {
            tracing::warn!(
                build_path,
                "read_only() is ignored: only build_client() honors it"
            );
        }
    }

    fn warn_if_discarding_indexer_config(&self, build_path: &'static str) {
        if self.indexer_config_user_set {
            tracing::warn!(
                build_path,
                "explicitly-set indexing configuration other than its data_dir is ignored: this build path constructs with background indexing disabled"
            );
        }
    }

    pub fn build_with(
        self,
        storage: impl Storage + 'static,
        nameservice: NameServiceMode,
    ) -> Fluree {
        self.warn_if_discarding_indexer_config("build_with");
        self.warn_if_discarding_read_only("build_with");
        // Wrapping here could double-encrypt a storage the caller already
        // wrapped, so the key is left to the caller — but not silently.
        if self.has_encryption_key() {
            tracing::warn!(
                build_path = "build_with",
                "a configured encryption key is ignored: this path uses the storage you supplied"
            );
        }
        let event_bus = self.resolve_event_bus();
        // A nameservice given without the bus it reports to reports to the
        // one built here, which the ledger cache and retention follow.
        let nameservice = match nameservice {
            NameServiceMode::ReadWrite(ns) if self.event_bus.is_none() => {
                NameServiceMode::ReadWrite(Arc::new(
                    fluree_db_nameservice::NotifyingNameService::new(ns, Arc::clone(&event_bus)),
                ))
            }
            given => given,
        };
        let index_config = self.derive_indexing();
        Self::finalize_with_backend(
            self.ledger_cache_config,
            self.config,
            RuntimeParts {
                backend: StorageBackend::Managed(Arc::new(storage)),
                nameservice,
                event_bus,
                indexing_mode: tx::IndexingMode::Disabled,
                index_config,
                ledger_manager_cell: Self::new_ledger_manager_cell(),
                index_staging_dir: self.index_staging_dir,
            },
            self.remote_connections,
            self.remote_mounts,
            #[cfg(feature = "iceberg")]
            self.identity,
        )
    }

    /// Build a file-backed Fluree instance with AES-256-GCM encryption.
    ///
    /// Equivalent to `with_encryption_key(key).build()`: the `key` argument
    /// replaces any key previously set on the builder via
    /// `with_encryption_key()` or JSON-LD config.
    ///
    /// To use a key configured on the builder, use [`build_encrypted_from_config()`] instead.
    ///
    /// # Arguments
    ///
    /// * `key` - 32-byte AES-256 encryption key
    ///
    /// # Example
    ///
    /// ```ignore
    /// let key = [0u8; 32]; // Use a secure key in production
    /// let fluree = FlureeBuilder::file("/path/to/data")
    ///     .build_encrypted(key)?;
    /// ```
    ///
    /// # Security
    ///
    /// - Key material stored in `EncryptionKey` is zeroized on drop
    /// - Uses AES-256-GCM (authenticated encryption with integrity protection)
    /// - Each write uses a fresh random nonce
    /// - Encrypted data is portable between storage backends
    ///
    /// Note: The input `[u8; 32]` passed to this method is not automatically zeroized;
    /// callers should zeroize their own key copies if needed.
    #[cfg(feature = "native")]
    pub fn build_encrypted(self, key: [u8; 32]) -> Result<Fluree> {
        self.with_encryption_key(key).build()
    }

    /// Build a file-backed Fluree instance with encryption using the configured key.
    ///
    /// The encryption key must have been set via `with_encryption_key()`,
    /// `with_encryption_key_base64()`, or parsed from JSON-LD config.
    ///
    /// # Errors
    ///
    /// Returns an error if no encryption key has been configured.
    ///
    /// # Example
    ///
    /// ```ignore
    /// // From JSON-LD config with environment variable
    /// let config = json!({
    ///     "@context": {
    ///         "@base": "https://ns.flur.ee/config/connection/",
    ///         "@vocab": "https://ns.flur.ee/system#"
    ///     },
    ///     "@graph": [
    ///         {
    ///             "@id": "storage",
    ///             "@type": "Storage",
    ///             "filePath": "/data/fluree",
    ///             "AES256Key": {"envVar": "FLUREE_ENCRYPTION_KEY"}
    ///         },
    ///         {"@id": "connection", "@type": "Connection", "indexStorage": {"@id": "storage"}}
    ///     ]
    /// });
    /// let fluree = FlureeBuilder::from_json_ld(&config)?
    ///     .build_encrypted_from_config()?;
    /// ```
    #[cfg(feature = "native")]
    pub fn build_encrypted_from_config(self) -> Result<Fluree> {
        if !self.has_encryption_key() {
            return Err(ApiError::config("No encryption key configured. Set via with_encryption_key(), with_encryption_key_base64(), or AES256Key in JSON-LD config"));
        }
        self.build()
    }

    /// Check if this builder has an encryption key configured.
    pub fn has_encryption_key(&self) -> bool {
        self.encryption_key.is_some()
    }

    /// Wrap `storage` in [`EncryptedStorage`] when this builder carries a
    /// key. Every terminal build path routes its base storage through here,
    /// so a key set by `with_encryption_key*()` or parsed from JSON-LD is
    /// honoured on every backend rather than dropped by one backend's path.
    fn encrypt_if_configured(&self, storage: Arc<dyn Storage>) -> Arc<dyn Storage> {
        match &self.encryption_key {
            Some(key) => key.wrap(storage),
            None => storage,
        }
    }

    /// Build a memory-backed Fluree instance
    ///
    /// Background indexing is **always disabled** for this builder path
    /// regardless of `with_indexing()` — memory storage is intended for
    /// short-lived tests and scratch use where a background worker would
    /// outlive the `Fluree` handle. Use `set_indexing_mode` after building
    /// if you need it, or switch to a persistent builder (`file`, `s3`,
    /// `ipfs`), which enable indexing by default.
    ///
    /// A key set on the builder encrypts the storage, as on every build path.
    pub fn build_memory(self) -> Fluree {
        self.warn_if_discarding_indexer_config("build_memory");
        self.warn_if_discarding_read_only("build_memory");
        let storage = self.encrypt_if_configured(Arc::new(MemoryStorage::new()));
        let nameservice = MemoryNameService::new();
        let event_bus = self.resolve_event_bus();
        let notifying =
            fluree_db_nameservice::NotifyingNameService::new(nameservice, event_bus.clone());
        let ns_mode = NameServiceMode::ReadWrite(Arc::new(notifying));
        let index_config = self.derive_indexing();
        let fluree = Self::finalize_with_backend(
            self.ledger_cache_config,
            self.config,
            RuntimeParts {
                backend: StorageBackend::Managed(storage),
                nameservice: ns_mode,
                event_bus,
                indexing_mode: tx::IndexingMode::Disabled,
                index_config,
                ledger_manager_cell: Self::new_ledger_manager_cell(),
                index_staging_dir: self.index_staging_dir,
            },
            self.remote_connections,
            self.remote_mounts,
            #[cfg(feature = "iceberg")]
            self.identity,
        );
        // Nothing else writes this nameservice.
        fluree.retention.watch.set_sole_writer();
        fluree
    }

    /// Build an IPFS-backed Fluree instance with an in-memory nameservice.
    ///
    /// Stores content-addressed data (commits, indexes) in IPFS via the Kubo
    /// HTTP RPC API. The nameservice is in-memory only — ledger heads and
    /// branch metadata do not persist across restarts. There is no builder yet
    /// that pairs IPFS storage with a persistent nameservice: [`build_with`]
    /// takes an address-based `Storage`, which
    /// [`fluree_db_storage_ipfs::IpfsStorage`] does not implement.
    ///
    /// # Arguments
    ///
    /// * `api_url` - Kubo RPC API base URL (e.g., `"http://127.0.0.1:5001"`)
    ///
    /// # Notes
    ///
    /// - Requires the `ipfs` feature.
    /// - Background indexing is supported. GC unpins replaced CIDs so Kubo's
    ///   garbage collector can reclaim them.
    /// - Admin operations that require prefix listing (e.g., fast-path ledger
    ///   drop) fall back to CID-walking, which is slower but correct.
    /// - Encryption at rest is not supported: a builder carrying an
    ///   encryption key is rejected rather than publishing plaintext to IPFS.
    ///
    /// [`build_with`]: FlureeBuilder::build_with
    #[cfg(feature = "ipfs")]
    pub fn build_ipfs(self, api_url: impl Into<String>) -> Result<Fluree> {
        use fluree_db_storage_ipfs::{IpfsConfig, IpfsStorage};
        self.refuse_read_only("build_ipfs")?;
        // `IpfsStorage` is a `ContentStore`, not a `Storage`, so
        // `encrypt_if_configured` cannot wrap it.
        if self.has_encryption_key() {
            return Err(ApiError::config(
                "build_ipfs cannot honour a configured encryption key: IPFS storage \
                 does not support encryption at rest. Remove the key or choose \
                 another storage backend.",
            ));
        }
        let ipfs_store = IpfsStorage::new(IpfsConfig {
            api_url: api_url.into(),
            pin_on_put: true,
        });
        // IPFS serves the bytes as published, so a disk copy is no exposure.
        let cache_dir = self.ledger_cache_config.as_ref().map_or_else(
            || LedgerManagerConfig::default().cache_dir,
            |c| c.cache_dir.clone(),
        );
        let backend = StorageBackend::cached_permanent(Arc::new(ipfs_store), &cache_dir);
        let nameservice = MemoryNameService::new();
        let event_bus = self.resolve_event_bus();
        let notifying =
            fluree_db_nameservice::NotifyingNameService::new(nameservice, event_bus.clone());
        let ns_mode = NameServiceMode::ReadWrite(Arc::new(notifying.clone()));
        let index_config = self.derive_indexing();
        let ledger_manager_cell = Self::new_ledger_manager_cell();
        let indexing_mode =
            self.start_background_indexing(&backend, &notifying, &ledger_manager_cell);
        Ok(Self::finalize_with_backend(
            self.ledger_cache_config,
            self.config,
            RuntimeParts {
                backend,
                nameservice: ns_mode,
                event_bus,
                indexing_mode,
                index_config,
                ledger_manager_cell,
                index_staging_dir: self.index_staging_dir,
            },
            self.remote_connections,
            self.remote_mounts,
            #[cfg(feature = "iceberg")]
            self.identity,
        ))
    }

    /// Build an S3-backed Fluree instance (storage-backed nameservice).
    ///
    /// Convenience wrapper around JSON-LD config for S3-backed storage.
    ///
    /// Notes:
    /// - Requires the `aws` feature.
    /// - Uses the AWS default credential/region chain.
    /// - Ledger caching is enabled when `ledger_cache_config` is set on the builder.
    /// - A key set on the builder encrypts the storage, as on every build path;
    ///   the storage-backed nameservice stays plaintext.
    #[cfg(feature = "aws")]
    pub async fn build_s3(self) -> Result<Fluree> {
        use fluree_db_connection::aws;
        use fluree_db_connection::config::S3StorageConfig;
        use fluree_db_storage_aws::S3Storage;
        self.refuse_read_only("build_s3")?;

        let s3_cfg: &S3StorageConfig = match &self.config.index_storage.storage_type {
            StorageType::S3(s3) => s3,
            _ => {
                return Err(ApiError::config(
                    "build_s3 requires FlureeBuilder::s3(...) or an S3 indexStorage config",
                ))
            }
        };

        let sdk_config = aws::get_or_init_sdk_config().await?;
        let storage = S3Storage::new(sdk_config, aws::s3_config_from(s3_cfg))
            .await
            .map_err(|e| ApiError::config(format!("Failed to create S3 storage: {e}")))?;

        // Empty prefix: S3Storage already applies its own key prefix.
        let nameservice = StorageNameService::new(storage.clone(), "");
        Box::pin(nameservice.migrate()).await?;
        let event_bus = self.resolve_event_bus();
        let notifying =
            fluree_db_nameservice::NotifyingNameService::new(nameservice, event_bus.clone());
        let ns_mode = NameServiceMode::ReadWrite(Arc::new(notifying.clone()));
        let index_config = self.derive_indexing();
        let backend = StorageBackend::Managed(self.encrypt_if_configured(Arc::new(storage)));
        let ledger_manager_cell = Self::new_ledger_manager_cell();
        let indexing_mode =
            self.start_background_indexing(&backend, &notifying, &ledger_manager_cell);
        Ok(Self::finalize_with_backend(
            self.ledger_cache_config,
            self.config,
            RuntimeParts {
                backend,
                nameservice: ns_mode,
                event_bus,
                indexing_mode,
                index_config,
                ledger_manager_cell,
                index_staging_dir: self.index_staging_dir,
            },
            self.remote_connections,
            self.remote_mounts,
            #[cfg(feature = "iceberg")]
            self.identity,
        ))
    }

    /// Build a Fluree instance on S3 storage + a DynamoDB nameservice.
    ///
    /// Unlike [`build_s3`](Self::build_s3) (which uses an S3 storage-backed
    /// nameservice), this pairs S3 object storage with a DynamoDB-backed
    /// nameservice — the production AWS topology. The DynamoDB table is created
    /// if absent (`ensure_table`) so the commit-CID index items have somewhere
    /// to land.
    ///
    /// Notes:
    /// - Requires the `aws` feature.
    /// - Uses the AWS default credential/region chain.
    /// - `region`/`endpoint` are passed straight through to the DynamoDB client.
    #[cfg(feature = "aws")]
    pub async fn build_s3_dynamo(
        self,
        dynamo_table: impl Into<String>,
        region: Option<String>,
        endpoint: Option<String>,
    ) -> Result<Fluree> {
        use fluree_db_connection::aws;
        use fluree_db_connection::config::S3StorageConfig;
        use fluree_db_storage_aws::{DynamoDbConfig, DynamoDbNameService, S3Storage};
        self.refuse_read_only("build_s3_dynamo")?;

        let s3_cfg: &S3StorageConfig =
            match &self.config.index_storage.storage_type {
                StorageType::S3(s3) => s3,
                _ => return Err(ApiError::config(
                    "build_s3_dynamo requires FlureeBuilder::s3(...) or an S3 indexStorage config",
                )),
            };

        let sdk_config = aws::get_or_init_sdk_config().await?;
        let s3_config = aws::s3_config_from(s3_cfg);
        // The DynamoDB client shares the consolidated S3 operation timeout.
        let timeout_ms = s3_config.timeout_ms;
        let storage = S3Storage::new(sdk_config, s3_config)
            .await
            .map_err(|e| ApiError::config(format!("Failed to create S3 storage: {e}")))?;

        let dynamo_ns = DynamoDbNameService::new(
            sdk_config,
            DynamoDbConfig {
                table_name: dynamo_table.into(),
                region,
                endpoint,
                timeout_ms,
            },
        )
        .await
        .map_err(|e| ApiError::config(format!("Failed to create DynamoDB nameservice: {e}")))?;
        dynamo_ns
            .ensure_table()
            .await
            .map_err(|e| ApiError::config(format!("Failed to ensure DynamoDB table: {e}")))?;
        Box::pin(dynamo_ns.migrate()).await?;

        let event_bus = self.resolve_event_bus();
        let notifying =
            fluree_db_nameservice::NotifyingNameService::new(dynamo_ns, event_bus.clone());
        let ns_mode = NameServiceMode::ReadWrite(Arc::new(notifying.clone()));
        let index_config = self.derive_indexing();
        let backend = StorageBackend::Managed(self.encrypt_if_configured(Arc::new(storage)));
        let ledger_manager_cell = Self::new_ledger_manager_cell();
        let indexing_mode =
            self.start_background_indexing(&backend, &notifying, &ledger_manager_cell);
        Ok(Self::finalize_with_backend(
            self.ledger_cache_config,
            self.config,
            RuntimeParts {
                backend,
                nameservice: ns_mode,
                event_bus,
                indexing_mode,
                index_config,
                ledger_manager_cell,
                index_staging_dir: self.index_staging_dir,
            },
            self.remote_connections,
            self.remote_mounts,
            #[cfg(feature = "iceberg")]
            self.identity,
        ))
    }

    /// Build an S3-backed Fluree instance with AES-256-GCM encryption.
    ///
    /// Equivalent to `with_encryption_key(key).build_s3()`: all data written
    /// to S3 is transparently encrypted before upload and decrypted on read,
    /// while the storage-backed nameservice stays plaintext, as on every
    /// other build path.
    ///
    /// Notes:
    /// - Requires the `aws` feature.
    /// - Uses the AWS default credential/region chain.
    /// - Ledger caching is enabled when `ledger_cache_config` is set on the builder.
    ///
    /// # Arguments
    ///
    /// * `key` - 32-byte AES-256 encryption key
    #[cfg(feature = "aws")]
    pub async fn build_s3_encrypted(self, key: [u8; 32]) -> Result<Fluree> {
        self.with_encryption_key(key).build_s3().await
    }

    /// Build a memory-backed Fluree instance with AES-256-GCM encryption.
    ///
    /// Equivalent to `with_encryption_key(key).build_memory()`. Useful for
    /// testing encryption without touching the filesystem.
    ///
    /// # Arguments
    ///
    /// * `key` - 32-byte AES-256 encryption key
    pub fn build_memory_encrypted(self, key: [u8; 32]) -> Fluree {
        self.with_encryption_key(key).build_memory()
    }

    // ========================================================================
    // Shared finalization — single source of truth for caching + assembly
    // ========================================================================

    /// Extract the `IndexConfig` from builder settings (no runtime required).
    ///
    /// Priority: `novelty_thresholds` > `indexing_config` thresholds > defaults.
    fn derive_indexing(&self) -> IndexConfig {
        if let Some(ref thresholds) = self.novelty_thresholds {
            return thresholds.clone();
        }
        self.indexing_config
            .as_ref()
            .map(|c| c.index_config.clone())
            .unwrap_or_else(server_defaults::default_index_config)
    }

    /// Spawn the background indexer worker if configured.
    ///
    /// Must be called within a tokio runtime context.
    #[cfg(not(target_arch = "wasm32"))]
    fn start_background_indexing<N>(
        &self,
        backend: &StorageBackend,
        nameservice: &N,
        ledger_manager_cell: &indexer_warm_cache::LedgerManagerCell,
    ) -> tx::IndexingMode
    where
        N: NameServiceLookup + BranchLifecycle + fluree_db_nameservice::Publisher + Clone + 'static,
    {
        self.start_background_indexing_dyn(
            backend,
            Arc::new(nameservice.clone()),
            ledger_manager_cell,
        )
    }

    /// [`Self::start_background_indexing`] for a nameservice the embedder
    /// supplied: a read-write one indexes as a backend-owned one does, when
    /// indexing is configured and an index fence is set. A Raft member builds
    /// the branches it owns and publishes through the replicated nameservice.
    /// Without a fence the embedder owns indexing, as it did before members
    /// built.
    fn start_supplied_background_indexing(
        &self,
        backend: &StorageBackend,
        nameservice: &NameServiceMode,
        ledger_manager_cell: &indexer_warm_cache::LedgerManagerCell,
    ) -> tx::IndexingMode {
        match nameservice {
            #[cfg(not(target_arch = "wasm32"))]
            NameServiceMode::ReadWrite(publisher) if self.index_fence.is_some() => {
                let nameservice: Arc<dyn fluree_db_nameservice::ReadWriteNameService> =
                    publisher.clone();
                self.start_background_indexing_dyn(backend, nameservice, ledger_manager_cell)
            }
            _ => {
                let _ = (backend, ledger_manager_cell);
                tx::IndexingMode::Disabled
            }
        }
    }

    /// Construct an empty late-binding `LedgerManager` cell. Filled in
    /// `finalize_with_backend` after `LedgerManager` is built.
    fn new_ledger_manager_cell() -> indexer_warm_cache::LedgerManagerCell {
        Arc::new(std::sync::OnceLock::new())
    }

    /// wasm32: background indexing has no meaning in a browser peer — run in
    /// the existing "external indexer" mode (`IndexingMode::Disabled`).
    #[cfg(target_arch = "wasm32")]
    fn start_background_indexing<N>(
        &self,
        _backend: &StorageBackend,
        _nameservice: &N,
        _cell: &indexer_warm_cache::LedgerManagerCell,
    ) -> tx::IndexingMode
    where
        N: NameServiceLookup + BranchLifecycle + fluree_db_nameservice::Publisher + Clone + 'static,
    {
        tx::IndexingMode::Disabled
    }

    /// [`start_background_indexing`](Self::start_background_indexing) over a
    /// type-erased nameservice. Pass one wrapped in `NotifyingNameService`:
    /// cached ledgers install a new index only when its publish is announced.
    #[cfg(not(target_arch = "wasm32"))]
    fn start_background_indexing_dyn(
        &self,
        backend: &StorageBackend,
        nameservice: Arc<dyn fluree_db_nameservice::ReadWriteNameService>,
        ledger_manager_cell: &indexer_warm_cache::LedgerManagerCell,
    ) -> tx::IndexingMode {
        let backend = &with_artifact_cache(backend.clone(), self.ledger_cache_config.as_ref());
        if let Some(ref idx_config) = self.indexing_config {
            // Attach an api-side ledger config provider so each index build
            // refreshes its full-text properties and graph placement from
            // the live ledger. Without this, background / CLI incremental
            // runs would silently drop configured plain-string values
            // committed after the connection started. 64MB cache matches
            // the default `LeafletCache` budget in `load_per_graph_arenas`.
            let ns_for_provider: Arc<dyn fluree_db_nameservice::NameServiceLookup> =
                Arc::clone(&nameservice) as _;
            let provider = Arc::new(crate::indexer_config_provider::ApiLedgerConfigProvider {
                backend: backend.clone(),
                nameservice: ns_for_provider,
                leaflet_cache: Arc::new(fluree_db_binary_index::LeafletCache::with_max_mb(64)),
            }) as Arc<dyn fluree_db_indexer::LedgerConfigProvider>;
            // Warm-on-write (co-located only): let the background build seed the
            // query server's shared read cache with the leaflets it just wrote.
            // Resolved late from the LedgerManager cell, so the worker warms the
            // exact cache readers use.
            let warm_cache_source = Arc::new(crate::indexer_warm_cache::LedgerManagerWarmCache {
                manager: Arc::clone(ledger_manager_cell),
            }) as Arc<dyn fluree_db_indexer::WarmCacheSource>;
            let mut indexer_config = idx_config
                .indexer_config
                .clone()
                .with_ledger_config_provider(provider)
                .with_warm_cache_source(warm_cache_source);
            if self.index_staging_dir.is_some() {
                indexer_config.data_dir.clone_from(&self.index_staging_dir);
            }
            warn_if_staging_plaintext(backend, &indexer_config);
            if let Some(fence) = &self.index_fence {
                indexer_config = indexer_config.with_fence(Arc::clone(fence));
            }
            // BackgroundIndexerWorker takes an
            // `Arc<dyn IndexingNameService>` — the combined lookup
            // + index-publish surface. `ReadWriteNameService`
            // declares `IndexingNameService` as a supertrait, so
            // `Arc<dyn ReadWriteNameService>` upcasts directly.
            let nameservice: Arc<dyn fluree_db_nameservice::IndexingNameService> = nameservice;
            let (worker, handle) =
                BackgroundIndexerWorker::new(backend.clone(), nameservice, indexer_config);
            tokio::spawn(worker.run());
            tx::IndexingMode::Background(handle)
        } else {
            tx::IndexingMode::Disabled
        }
    }

    /// Assemble a `Fluree` with the builder's caching config.
    ///
    /// This is the **single source of truth** for:
    /// - LeafletCache creation
    /// - LedgerManager wiring (from `ledger_cache_config`)
    /// - R2RML cache creation
    /// - Final struct assembly
    ///
    /// Shared finalize logic taking a pre-built `StorageBackend` + runtime bundle.
    fn finalize_with_backend(
        ledger_cache_config: Option<LedgerManagerConfig>,
        config: ConnectionConfig,
        parts: RuntimeParts,
        remote_connections: remote_service::RemoteConnectionRegistry,
        remote_mounts: Vec<RemoteMountSpec>,
        // The single assembly point forwards the builder's identity context
        // (secret resolver, host-identity policy, AWS subject) so every
        // `build*` path carries it uniformly. Gated: the types live in the
        // optional `fluree-db-iceberg` dep.
        #[cfg(feature = "iceberg")] identity: fluree_db_iceberg::IdentityContext,
    ) -> Fluree {
        let RuntimeParts {
            backend,
            nameservice,
            event_bus,
            indexing_mode,
            index_config,
            ledger_manager_cell,
            index_staging_dir,
        } = parts;
        let (backend, nameservice) = apply_remote_mounts(backend, nameservice, remote_mounts);
        let backend = with_artifact_cache(backend, ledger_cache_config.as_ref());
        let leaflet_cache = make_leaflet_cache(&config, &backend);
        let result_cache = std::sync::Arc::new(query::result_cache::ResultCache::with_max_mb(
            config.cache.query_result_mb(),
        ));
        let governance_cache = std::sync::Arc::new(cross_ledger::GovernanceCache::new());

        // Register SPARQL lowering hooks for f:sparql policy queries and
        // datalog rules (idempotent; must precede any policy/rule evaluation).
        sparql_lang::ensure_sparql_support_registered();
        cypher_lang::ensure_cypher_support_registered();

        let ledger_manager = ledger_cache_config.map(|mut lm_config| {
            if lm_config.leaflet_cache.is_none() {
                lm_config.leaflet_cache = Some(std::sync::Arc::clone(&leaflet_cache));
            }
            Arc::new(LedgerManager::new(
                backend.clone(),
                nameservice.clone(),
                lm_config,
            ))
        });

        // Fill the late-binding cell so the background indexer can warm
        // the running ledgers' read cache.
        // Failure to set is silent — happens if `finalize_with_backend`
        // ran twice somehow; the first set wins.
        if let Some(ref mgr) = ledger_manager {
            let _ = ledger_manager_cell.set(Arc::clone(mgr));
        }

        if let Some(manager) = &ledger_manager {
            spawn_local_cache_event_listener(Arc::clone(&event_bus), Arc::clone(manager));
        }
        let retention = Arc::<retention::RetentionRuntime>::default();
        retention.watch.track(&event_bus);

        let config_content_hash = config.content_hash;
        Fluree {
            config,
            backend,
            nameservice_mode: nameservice,
            leaflet_cache,
            governance_cache,
            result_cache,
            indexing_mode,
            index_config,
            index_staging_dir,
            r2rml_cache: std::sync::Arc::new(graph_source::R2rmlCache::with_defaults()),
            event_bus,
            ledger_manager,
            remote_service: build_remote_service(remote_connections),
            #[cfg(feature = "iceberg")]
            identity,
            key_rotation: Arc::new(key_rotation::KeyRotationSlot::default()),
            reasoning_index_state: Arc::default(),
            #[cfg(not(target_arch = "wasm32"))]
            leader_indexer: Arc::default(),
            retention,
            content_hash: Arc::new(content_hash::ContentHashPolicy::new(config_content_hash)),
            #[cfg(feature = "native")]
            root: RootHold::default(),
        }
    }

    /// Build a type-erased `FlureeClient` from the builder configuration.
    ///
    /// This is the dynamic counterpart to `build()` / `build_memory()` / `build_s3()`.
    /// It handles the full configuration surface including:
    /// - Storage backend selection (memory, file, S3) based on `ConnectionConfig`
    /// - Encryption (wraps storage if encryption key is configured)
    /// - Address identifier routing (multi-storage read routing)
    /// - Tiered commit/index storage (S3: separate buckets for reads vs writes)
    /// - Nameservice selection based on publisher config
    /// - Ledger caching (enabled by default)
    /// - Background indexing (if configured)
    ///
    /// Use this when the storage backend is determined at runtime (e.g., from
    /// JSON-LD config). For compile-time-known backends, prefer the typed build
    /// methods for better type safety.
    pub async fn build_client(self) -> Result<FlureeClient> {
        self.dispatch_build_client(None).await
    }

    /// Build a type-erased `FlureeClient` whose nameservice is the
    /// supplied `nameservice` rather than the backend-implied default.
    ///
    /// Intended for replicated read-paths — most notably the Raft
    /// state machine, where every node must serve reads against
    /// committed log state rather than its local backend.
    ///
    /// The supplied nameservice fully replaces the per-backend
    /// nameservice the default `build_client` path would build, and
    /// is not wrapped in a `NotifyingNameService`: it emits its own
    /// events. A read-write one gets the background indexer, which
    /// publishes through it, when indexing is configured and
    /// [`with_index_fence`](Self::with_index_fence) set a fence.
    pub async fn build_client_with_nameservice(
        self,
        nameservice: NameServiceMode,
    ) -> Result<FlureeClient> {
        self.dispatch_build_client(Some(nameservice)).await
    }

    /// Internal dispatcher that backs both [`build_client`](Self::build_client)
    /// and [`build_client_with_nameservice`](Self::build_client_with_nameservice).
    async fn dispatch_build_client(
        self,
        nameservice: Option<NameServiceMode>,
    ) -> Result<FlureeClient> {
        // --- S3 / AWS path (async-only) ---
        #[cfg(feature = "aws")]
        if matches!(self.config.index_storage.storage_type, StorageType::S3(_)) {
            return self.build_client_s3(nameservice).await;
        }

        // --- Local (memory/filesystem) ---
        match &self.config.index_storage.storage_type {
            StorageType::Memory => self.build_client_memory(nameservice).await,
            StorageType::File => self.build_client_file(nameservice).await,
            StorageType::S3(_) => Err(ApiError::config(
                "S3 storage requires the 'aws' feature on fluree-db-api",
            )),
            StorageType::Unsupported { type_iri, .. } => Err(ApiError::config(format!(
                "Unsupported storage type: {type_iri}"
            ))),
        }
    }

    /// Build a type-erased memory-backed client. When `nameservice`
    /// is `Some`, it replaces the default `MemoryNameService` (and
    /// the notifying wrapper + background indexer that ride along
    /// with it).
    async fn build_client_memory(
        self,
        nameservice: Option<NameServiceMode>,
    ) -> Result<FlureeClient> {
        let base_storage = self.encrypt_if_configured(Arc::new(MemoryStorage::new()));

        // Wrap with address identifier routing if configured
        let storage = self
            .wrap_address_identifiers(base_storage, &self.config)
            .await?;
        let backend = StorageBackend::Managed(storage);
        let event_bus = self.resolve_event_bus();
        let index_config = self.derive_indexing();
        let ledger_manager_cell = Self::new_ledger_manager_cell();

        let (ns_mode, indexing_mode) = match nameservice {
            Some(ns) => {
                let indexing_mode =
                    self.start_supplied_background_indexing(&backend, &ns, &ledger_manager_cell);
                (ns, indexing_mode)
            }
            None => {
                let ns = MemoryNameService::new();
                let notifying =
                    fluree_db_nameservice::NotifyingNameService::new(ns, event_bus.clone());
                let indexing_mode =
                    self.start_background_indexing(&backend, &notifying, &ledger_manager_cell);
                (
                    NameServiceMode::ReadWrite(Arc::new(notifying)),
                    indexing_mode,
                )
            }
        };
        Ok(Self::finalize_with_backend(
            self.ledger_cache_config,
            self.config,
            RuntimeParts {
                backend,
                nameservice: ns_mode,
                event_bus,
                indexing_mode,
                index_config,
                ledger_manager_cell,
                index_staging_dir: self.index_staging_dir,
            },
            self.remote_connections,
            self.remote_mounts,
            #[cfg(feature = "iceberg")]
            self.identity,
        ))
    }

    /// Build a type-erased file-backed client. When `nameservice`
    /// is `Some`, it replaces the default `FileNameService` (and
    /// the notifying wrapper + background indexer that ride along
    /// with it).
    async fn build_client_file(
        #[cfg_attr(not(feature = "native"), allow(unused_mut))] mut self,
        nameservice: Option<NameServiceMode>,
    ) -> Result<FlureeClient> {
        #[cfg(not(feature = "native"))]
        {
            let _ = nameservice;
            Err(ApiError::config(
                "Filesystem storage requires the 'native' feature",
            ))
        }
        #[cfg(feature = "native")]
        {
            let path = self
                .config
                .index_storage
                .path
                .as_ref()
                .ok_or_else(|| ApiError::config("File storage requires filePath"))?
                .clone();

            // A reader takes no lock on the root: it is the writer's.
            let read_only =
                self.read_only || matches!(&nameservice, Some(NameServiceMode::ReadOnly(_)));
            let root_lock = if read_only {
                None
            } else {
                self.lock_storage_root(path.as_ref())?
            };
            let mut file_storage = self.file_storage(path.as_ref());
            // A client given a read-only nameservice recovers the preceding
            // writer's tail without retaining its WAL lock. Any incidental
            // storage writes remain durable through per-write flushing and
            // cannot reacquire the WAL.
            if read_only && file_storage.durability() == fluree_db_core::Durability::Wal {
                file_storage = file_storage.with_durability(fluree_db_core::Durability::Sync);
            }
            // Client build is startup: take the explicit sweep of
            // crash-orphaned staging files here, where startup is known, and
            // recover the WAL. Both are the writer's on a root it is read from.
            let root_lock = if self.read_only {
                file_storage = file_storage.without_wal_replay();
                root_lock
            } else {
                file_storage.sweep_orphaned_staging();
                let startup_storage = file_storage.clone();
                let ((), root_lock) = Self::holding_root(root_lock, async move {
                    Ok(startup_storage.recover_wal_async().await?)
                })
                .await?;
                root_lock
            };
            let ns_storage = file_storage.clone();
            let base_storage = self.encrypt_if_configured(Arc::new(file_storage));

            // Wrap with address identifier routing if configured
            let storage = self
                .wrap_address_identifiers(base_storage, &self.config)
                .await?;
            let pins = Self::excludes_others(&root_lock)
                .then(|| Arc::new(fluree_db_core::BlobPins::new()));
            let (storage, erasure) = self.erasure_storage(storage, pins.clone());
            let backend = StorageBackend::Managed(storage);
            let event_bus = self.resolve_event_bus();
            let index_config = self.derive_indexing();
            let ledger_manager_cell = Self::new_ledger_manager_cell();
            // The root's lock keeps every other process out, and its own
            // nameservice reports every write this instance makes.
            let sole_writer = nameservice.is_none() && Self::excludes_others(&root_lock);

            let (ns_mode, indexing_mode) = match nameservice {
                Some(ns) => {
                    let indexing_mode = self.start_supplied_background_indexing(
                        &backend,
                        &ns,
                        &ledger_manager_cell,
                    );
                    (ns, indexing_mode)
                }
                None if self.read_only => (
                    NameServiceMode::ReadOnly(Arc::new(FileNameService::with_storage(ns_storage))),
                    tx::IndexingMode::Disabled,
                ),
                None => {
                    let ns = FileNameService::with_storage(ns_storage);
                    ns.migrate_blocking()?;
                    let notifying =
                        fluree_db_nameservice::NotifyingNameService::new(ns, event_bus.clone());
                    let indexing_mode =
                        self.start_background_indexing(&backend, &notifying, &ledger_manager_cell);
                    (
                        NameServiceMode::ReadWrite(Arc::new(notifying)),
                        indexing_mode,
                    )
                }
            };
            let mut fluree = Self::finalize_with_backend(
                self.ledger_cache_config,
                self.config,
                RuntimeParts {
                    backend,
                    nameservice: ns_mode,
                    event_bus,
                    indexing_mode,
                    index_config,
                    ledger_manager_cell,
                    index_staging_dir: self.index_staging_dir,
                },
                self.remote_connections,
                self.remote_mounts,
                #[cfg(feature = "iceberg")]
                self.identity,
            );
            if sole_writer {
                fluree.retention.watch.set_sole_writer();
                erasure.index.set_sole_writer();
            }
            let _ = fluree.retention.erasure.set(erasure);
            fluree.root.pins = pins;
            Ok(fluree.holding(root_lock))
        }
    }

    /// Build a type-erased S3-backed client. When `nameservice` is
    /// `Some`, it replaces the AWS-managed nameservice (and the
    /// background indexer that rides along with it).
    #[cfg(feature = "aws")]
    async fn build_client_s3(self, nameservice: Option<NameServiceMode>) -> Result<FlureeClient> {
        // Delegate to fluree_db_connection for AWS SDK init,
        // storage registry sharing, and nameservice creation.
        let handle = fluree_db_connection::connect_from_config(self.config.clone()).await?;
        let fluree_db_connection::ConnectionHandle::Aws(aws_handle) = handle else {
            return Err(ApiError::config(
                "Expected AWS connection handle for S3 config",
            ));
        };

        // Decide whether to use tiered commit/index routing.
        let index = aws_handle.index_storage().clone();
        let commit = aws_handle.commit_storage().clone();
        let base_storage: Arc<dyn Storage> =
            if index.bucket() != commit.bucket() || index.prefix() != commit.prefix() {
                Arc::new(TieredStorage::new(commit, index))
            } else {
                Arc::new(index)
            };
        // Encrypt below the address-identifier router so both tiers and every
        // routed write share the key; the AWS nameservice stays plaintext,
        // as the file nameservice does.
        let base_storage = self.encrypt_if_configured(base_storage);

        // Wrap with address identifier routing if configured
        let storage = self
            .wrap_address_identifiers(base_storage, aws_handle.config())
            .await?;
        let backend = StorageBackend::Managed(storage);
        let event_bus = self.resolve_event_bus();
        let index_config = self.derive_indexing();
        let ledger_manager_cell = Self::new_ledger_manager_cell();

        let (ns_mode, indexing_mode) = match nameservice {
            Some(ns) => {
                let indexing_mode =
                    self.start_supplied_background_indexing(&backend, &ns, &ledger_manager_cell);
                (ns, indexing_mode)
            }
            None if self.read_only => {
                let ns: Arc<dyn NameServiceLookup> = aws_handle.nameservice_arc().clone();
                (NameServiceMode::ReadOnly(ns), tx::IndexingMode::Disabled)
            }
            None => {
                let notifying = fluree_db_nameservice::NotifyingNameService::new(
                    aws_handle.nameservice_arc().clone(),
                    event_bus.clone(),
                );
                let indexing_mode =
                    self.start_background_indexing(&backend, &notifying, &ledger_manager_cell);
                (
                    NameServiceMode::ReadWrite(Arc::new(notifying)),
                    indexing_mode,
                )
            }
        };
        Ok(Self::finalize_with_backend(
            self.ledger_cache_config,
            aws_handle.config().clone(),
            RuntimeParts {
                backend,
                nameservice: ns_mode,
                event_bus,
                indexing_mode,
                index_config,
                ledger_manager_cell,
                index_staging_dir: self.index_staging_dir,
            },
            self.remote_connections,
            self.remote_mounts,
            #[cfg(feature = "iceberg")]
            self.identity,
        ))
    }

    /// Wrap base storage with routing for `config`'s address identifiers, if it has any.
    ///
    /// An S3 identifier needs the `aws` feature.
    /// Without it, the identifier is rejected with a configuration error.
    async fn wrap_address_identifiers(
        &self,
        base_storage: Arc<dyn Storage>,
        config: &ConnectionConfig,
    ) -> Result<Arc<dyn Storage>> {
        if let Some(addr_ids) = &config.address_identifiers {
            let mut identifier_map = std::collections::HashMap::new();
            for (identifier, storage_config) in addr_ids {
                let id_storage: Arc<dyn Storage> = match &storage_config.storage_type {
                    #[cfg(feature = "aws")]
                    StorageType::S3(_) => build_s3_storage_from_config(storage_config).await?,
                    _ => build_local_storage_from_config(storage_config).await?,
                };
                identifier_map.insert(identifier.to_string(), id_storage);
            }
            Ok(Arc::new(AddressIdentifierResolverStorage::new(
                base_storage,
                identifier_map,
            )))
        } else {
            Ok(base_storage)
        }
    }
}

/// Main Fluree API entry point
///
/// Combines connection management, nameservice, and query execution
/// into a unified interface.
///
/// `Clone` is cheap: every field is either config data or `Arc`-backed shared
/// state (caches, event bus, ledger manager). This lets a host derive a
/// per-tenant instance via [`Fluree::with_secret_resolver`] per request without
/// re-opening storage.
#[derive(Clone)]
pub struct Fluree {
    /// Connection configuration
    config: ConnectionConfig,
    /// Storage backend (managed or permanent).
    backend: StorageBackend,
    /// Nameservice for ledger discovery and publishing.
    nameservice_mode: NameServiceMode,
    /// Shared global cache for decoded index artifacts (one budget).
    leaflet_cache: std::sync::Arc<fluree_db_binary_index::LeafletCache>,
    /// Per-instance cache for resolved cross-ledger governance
    /// artifacts (`f:policySource` from a model ledger, etc.). Keyed
    /// on `(ArtifactKind, model_ledger_id, graph_iri, model head)`
    /// so a single entry is reusable across every data ledger on
    /// this instance that references the same model graph at the
    /// same model head commit.
    governance_cache: std::sync::Arc<cross_ledger::GovernanceCache>,
    /// Opted-in query answers, in a pool of their own beside the leaflet
    /// cache's budget; see `query::result_cache`.
    result_cache: std::sync::Arc<query::result_cache::ResultCache>,
    /// Indexing mode (disabled or background with handle)
    pub indexing_mode: tx::IndexingMode,
    /// Novelty backpressure thresholds used by commits and soft-trigger logic.
    ///
    /// Set from `FlureeBuilder::with_indexing_thresholds()` for builder paths,
    /// or derived from `ConnectionConfig::defaults.indexing` for JSON-LD paths.
    index_config: IndexConfig,
    /// Where builds stage, from [`FlureeBuilder::with_index_staging_dir`];
    /// read through [`Fluree::index_staging_dir`].
    index_staging_dir: Option<std::path::PathBuf>,
    /// R2RML cache for compiled mappings and table metadata
    r2rml_cache: std::sync::Arc<graph_source::R2rmlCache>,
    /// In-process event bus for ledger/graph-source change notifications.
    event_bus: Arc<fluree_db_nameservice::LedgerEventBus>,
    /// Ledger manager for connection-level caching (enabled by default).
    ///
    /// Loaded ledgers are cached for reuse across queries and transactions.
    /// Disabled via `FlureeBuilder::without_ledger_caching()` for one-shot use.
    ledger_manager: Option<Arc<LedgerManager>>,
    /// Remote SERVICE executor for `fluree:remote:` federation.
    ///
    /// Populated from `FlureeBuilder::remote_connection()`. When `Some`,
    /// the executor is passed to `ContextConfig` and made available to
    /// `ServiceOperator` during query execution.
    remote_service: Option<Arc<dyn fluree_db_query::remote_service::RemoteServiceExecutor>>,
    /// What graph-source auth providers are built with: the injected resolver
    /// for `ConfigValue::SecretRef` references (`None` in OSS/CLI, where they
    /// fail closed; a multi-tenant host injects a tenant-scoped one via
    /// [`Fluree::with_secret_resolver`] — db never sees tenant identity, the
    /// resolver authorizes itself), the host-identity policy, and the AWS
    /// subject that signs Workload Identity Federation exchanges.
    #[cfg(feature = "iceberg")]
    identity: fluree_db_iceberg::IdentityContext,
    /// The key-rotation sweep running in this process, if any.
    key_rotation: Arc<key_rotation::KeyRotationSlot>,
    /// Reasoning indexes being refreshed, and generations loaded for serving.
    reasoning_index_state: Arc<reasoning_index::ReasoningIndexState>,
    /// On a cluster member: the indexer its leader role builds with.
    #[cfg(not(target_arch = "wasm32"))]
    leader_indexer: Arc<admin::LeaderIndexer>,
    /// The retention worker's in-process state: the branches it knows are
    /// active, and how to wake it.
    retention: Arc<retention::RetentionRuntime>,
    /// The hash new commit and transaction CIDs are minted with.
    content_hash: Arc<content_hash::ContentHashPolicy>,
    /// What this instance holds of its file storage root.
    #[cfg(feature = "native")]
    root: RootHold,
}

/// What an instance holds of its file storage root.
#[cfg(feature = "native")]
#[derive(Clone, Default)]
struct RootHold {
    /// The root's lock, when the builder took one. Every clone shares it,
    /// so it is released only when the last clone is dropped.
    lock: Option<Arc<fluree_db_core::RootLock>>,
    /// Set for an instance [`SharedFluree`] handles own. Its lifecycle is
    /// theirs, so [`Fluree::disconnect`] leaves it alone.
    owned_by_shared_handles: bool,
    /// Pins on the commit and transaction blobs writers have not yet
    /// published. Only an instance holding the lock collects garbage.
    pins: Option<Arc<fluree_db_core::BlobPins>>,
    /// The ledger the next garbage collection starts with: the first the
    /// last ran out of time for.
    collect_from: Arc<parking_lot::Mutex<Option<String>>>,
    /// On a cluster's leader: when it first saw each open intent, which
    /// begins deleting a settle period later.
    intents_seen: Arc<parking_lot::Mutex<std::collections::HashMap<u64, std::time::Instant>>>,
    /// On a cluster member: held through each collection pass.
    cluster_pass: Arc<tokio::sync::Mutex<()>>,
}

impl Fluree {
    /// Create a new Fluree instance with custom components
    ///
    /// Most users should use `FlureeBuilder` instead.
    pub fn new(
        config: ConnectionConfig,
        storage: impl Storage + 'static,
        nameservice: NameServiceMode,
    ) -> Self {
        Self::from_backend(
            config,
            StorageBackend::Managed(Arc::new(storage)),
            nameservice,
        )
    }

    /// Create a new Fluree instance from a pre-built `StorageBackend`.
    pub fn from_backend(
        config: ConnectionConfig,
        backend: StorageBackend,
        nameservice: NameServiceMode,
    ) -> Self {
        let leaflet_cache = make_leaflet_cache(&config, &backend);
        let config_content_hash = config.content_hash;
        let event_bus = Arc::new(fluree_db_nameservice::LedgerEventBus::new(1024));
        let retention = Arc::<retention::RetentionRuntime>::default();
        // Writes made through this instance reach its bus, so what it keeps
        // of a branch follows them. A writer it does not see (another
        // process on the same storage) is learned in the background.
        let nameservice = match nameservice {
            NameServiceMode::ReadWrite(ns) => {
                retention.watch.track(&event_bus);
                NameServiceMode::ReadWrite(Arc::new(
                    fluree_db_nameservice::NotifyingNameService::new(ns, Arc::clone(&event_bus)),
                ))
            }
            read_only => read_only,
        };
        let result_cache = std::sync::Arc::new(query::result_cache::ResultCache::with_max_mb(
            config.cache.query_result_mb(),
        ));
        Self {
            config,
            backend: with_artifact_cache(backend, None),
            nameservice_mode: nameservice,
            leaflet_cache,
            governance_cache: std::sync::Arc::new(cross_ledger::GovernanceCache::new()),
            result_cache,
            indexing_mode: tx::IndexingMode::Disabled,
            index_config: server_defaults::default_index_config(),
            index_staging_dir: None,
            r2rml_cache: std::sync::Arc::new(graph_source::R2rmlCache::with_defaults()),
            event_bus,
            ledger_manager: None,
            remote_service: None,
            #[cfg(feature = "iceberg")]
            identity: default_identity_context(),
            key_rotation: Arc::new(key_rotation::KeyRotationSlot::default()),
            reasoning_index_state: Arc::default(),
            #[cfg(not(target_arch = "wasm32"))]
            leader_indexer: Arc::default(),
            retention,
            content_hash: Arc::new(content_hash::ContentHashPolicy::new(config_content_hash)),
            #[cfg(feature = "native")]
            root: RootHold::default(),
        }
    }

    /// Create a new Fluree instance with a specific indexing mode
    pub fn with_indexing_mode(
        config: ConnectionConfig,
        storage: impl Storage + 'static,
        nameservice: NameServiceMode,
        indexing_mode: tx::IndexingMode,
    ) -> Self {
        let mut fluree = Self::new(config, storage, nameservice);
        fluree.indexing_mode = indexing_mode;
        fluree
    }

    #[cfg(feature = "native")]
    fn holding(mut self, root_lock: Option<Arc<fluree_db_core::RootLock>>) -> Self {
        self.root.lock = root_lock;
        self
    }

    #[cfg(feature = "native")]
    pub(crate) fn owned_by_shared_handles(mut self) -> Self {
        self.root.owned_by_shared_handles = true;
        self
    }

    /// Set the indexing mode
    pub fn set_indexing_mode(&mut self, mode: tx::IndexingMode) {
        self.indexing_mode = mode;
    }

    /// The background indexer handle, when indexing runs in this process.
    ///
    /// `None` under [`IndexingMode::Disabled`]. Lets embedders observe or
    /// drain indexing (`status`, `wait_for_idle`) on an instance built via
    /// [`FlureeBuilder`], whose worker is otherwise reachable only through
    /// the `indexing_mode` field. Only the build paths that start an
    /// in-process indexer return `Some` — `build()`, `build_s3*`, and the
    /// encrypted variants; `build_memory()`, `build_with()`, and
    /// `from_backend()` construct with indexing disabled.
    ///
    /// [`IndexingMode::Disabled`]: tx::IndexingMode::Disabled
    pub fn indexer_handle(&self) -> Option<&IndexerHandle> {
        self.indexing_mode.handle()
    }

    /// Where this instance's index builds stage: the builder's
    /// [`with_index_staging_dir`](FlureeBuilder::with_index_staging_dir), else
    /// the background worker's `data_dir`. `None` stages under
    /// `{system temp dir}/fluree-index`.
    pub fn index_staging_dir(&self) -> Option<&std::path::Path> {
        self.index_staging_dir
            .as_deref()
            .or_else(|| self.indexer_handle().and_then(IndexerHandle::data_dir))
    }

    /// The configuration this instance's background worker runs with, for a
    /// worker the embedder starts beside it, such as a Raft leader's: the
    /// staging directory, GC retention, run budget, catch-up interval, and the
    /// providers that refresh a ledger's config and warm its read cache. With
    /// no background worker it is the defaults with this instance's staging
    /// directory and ledger-config provider. The caller sets what belongs to
    /// its own worker, such as whether it sweeps and its fence.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn worker_indexer_config(&self) -> fluree_db_indexer::IndexerConfig {
        match self.indexer_handle() {
            Some(handle) => handle.config().clone(),
            None => self.fill_index_staging_dir(
                fluree_db_indexer::IndexerConfig::default()
                    .with_ledger_config_provider(self.ledger_config_provider()),
            ),
        }
    }

    /// `config` with [`Self::index_staging_dir`] filled in, unless it names a
    /// directory of its own. Warns when that staging is plaintext beside
    /// encrypted storage.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn fill_index_staging_dir(
        &self,
        mut config: fluree_db_indexer::IndexerConfig,
    ) -> fluree_db_indexer::IndexerConfig {
        if config.data_dir.is_none() {
            config.data_dir = self.index_staging_dir().map(std::path::Path::to_path_buf);
        }
        warn_if_staging_plaintext(&self.backend, &config);
        config
    }

    /// Return a clone of this `Fluree` carrying `resolver`, used to hydrate
    /// `ConfigValue::SecretRef` auth references in Iceberg graph sources.
    ///
    /// The clone is cheap (config + `Arc`-backed shared state) and the original
    /// is left untouched, so a host can derive a per-tenant instance per request.
    /// db performs no authorization itself — the resolver captures the tenant and
    /// authorizes each `secret_ref` resolution.
    #[cfg(feature = "iceberg")]
    pub fn with_secret_resolver(
        &self,
        resolver: Arc<dyn fluree_db_iceberg::SecretResolver>,
    ) -> Fluree {
        let mut cloned = self.clone();
        cloned.identity.secret_resolver = Some(resolver);
        cloned
    }

    /// Return a clone of this `Fluree` whose graph sources may use only the
    /// host-derived identities `policy` allows (see
    /// [`HostIdentityPolicy`](fluree_db_iceberg::HostIdentityPolicy)). Cheap,
    /// and leaves the original untouched, like [`Fluree::with_secret_resolver`].
    #[cfg(feature = "iceberg")]
    pub fn with_host_identity_policy(
        &self,
        policy: fluree_db_iceberg::HostIdentityPolicy,
    ) -> Fluree {
        let mut cloned = self.clone();
        cloned.identity.policy = policy;
        cloned
    }

    /// Return a clone of this `Fluree` whose Google Workload Identity
    /// Federation exchanges are signed with `subject` instead of the host's
    /// own AWS credential chain — e.g. an AssumeRole session per tenant, so a
    /// customer's WIF provider can condition on the tenant. An embedder's
    /// subject is not a host identity, so the host-identity policy does not
    /// gate it. Cheap, and leaves the original untouched.
    #[cfg(feature = "iceberg")]
    pub fn with_aws_subject_credentials(
        &self,
        subject: Arc<dyn fluree_db_iceberg::AwsSubjectCredentials>,
    ) -> Fluree {
        let mut cloned = self.clone();
        cloned.identity.aws_subject = Some(subject);
        cloned
    }

    /// The injected secret resolver, if any. Used by the Iceberg auth-hydration
    /// path; `None` means `ConfigValue::SecretRef` references fail closed.
    #[cfg(feature = "iceberg")]
    pub(crate) fn secret_resolver(&self) -> Option<&Arc<dyn fluree_db_iceberg::SecretResolver>> {
        self.identity.secret_resolver.as_ref()
    }

    /// Whether this instance can resolve a graph source's `secret_ref` values
    /// (see [`Fluree::with_secret_resolver`]); a surface refuses them otherwise.
    #[cfg(feature = "iceberg")]
    pub fn has_secret_resolver(&self) -> bool {
        self.identity.secret_resolver.is_some()
    }

    /// Everything a graph-source auth provider is built with on this instance.
    #[cfg(feature = "iceberg")]
    pub(crate) fn identity_context(&self) -> &fluree_db_iceberg::IdentityContext {
        &self.identity
    }

    /// Get the remote SERVICE executor, if configured.
    pub fn remote_service_executor(
        &self,
    ) -> Option<&dyn fluree_db_query::remote_service::RemoteServiceExecutor> {
        self.remote_service.as_deref()
    }

    /// Set a custom remote SERVICE executor (for testing or advanced use).
    pub fn set_remote_service(
        &mut self,
        executor: Arc<dyn fluree_db_query::remote_service::RemoteServiceExecutor>,
    ) {
        self.remote_service = Some(executor);
    }

    /// Returns the novelty backpressure thresholds for this instance.
    ///
    /// Set from `FlureeBuilder::with_indexing_thresholds()` for builder paths,
    /// or derived from `ConnectionConfig::defaults.indexing` for JSON-LD paths.
    ///
    /// Public so a process that runs the Raft commit workers alongside
    /// this engine can hand them the same thresholds. A worker staging
    /// against different thresholds than the engine's novelty
    /// backpressure silently diverges the two.
    pub fn default_index_config(&self) -> IndexConfig {
        self.index_config.clone()
    }

    /// Check whether indexing is enabled in connection defaults.
    ///
    /// Defaults to `true` if not explicitly configured.
    pub(crate) fn defaults_indexing_enabled(&self) -> bool {
        self.config
            .defaults
            .as_ref()
            .and_then(|d| d.indexing.as_ref())
            .and_then(|i| i.indexing_enabled)
            .unwrap_or(true)
    }

    /// Get read-only nameservice access (always available).
    pub fn nameservice(&self) -> &dyn NameServiceLookup {
        self.nameservice_mode.reader()
    }

    /// Get read-write nameservice access, or error if read-only.
    ///
    /// Returns the full [`NameServicePublisher`] surface — only available
    /// from [`NameServiceMode::ReadWrite`]. In replicated (Raft) mode,
    /// callers should use the narrower capability accessors
    /// ([`ledger_admin`](Self::ledger_admin),
    /// [`branch_admin`](Self::branch_admin),
    /// [`index_publisher`](Self::index_publisher)) — those are
    /// supported in both `ReadWrite` and `Replicated` modes.
    pub fn publisher(&self) -> Result<&dyn NameServicePublisher> {
        self.nameservice_mode
            .publisher()
            .ok_or_else(|| ApiError::internal("write operations require a read-write nameservice"))
    }

    /// Get the branch-admin write surface ([`BranchLifecycle`] —
    /// create_branch, drop_branch, reset_head). Available from both
    /// `ReadWrite` and `Replicated` nameservices.
    pub fn branch_admin(&self) -> Result<&dyn BranchLifecycle> {
        self.nameservice_mode
            .branch_admin()
            .ok_or_else(|| ApiError::internal("branch admin requires a writable nameservice"))
    }

    /// Get the [`IndexPublisher`] write surface. Available from both
    /// `ReadWrite` and `Replicated` nameservices.
    pub fn index_publisher(&self) -> Result<&dyn IndexPublisher> {
        self.nameservice_mode
            .index_publisher()
            .ok_or_else(|| ApiError::internal("index publishing requires a writable nameservice"))
    }

    /// Get the raw nameservice mode (for mode checks or `publisher_arc()`).
    pub fn nameservice_mode(&self) -> &NameServiceMode {
        &self.nameservice_mode
    }

    /// Get the in-process event bus for subscribing to ledger/graph-source changes.
    pub fn event_bus(&self) -> &Arc<fluree_db_nameservice::LedgerEventBus> {
        &self.event_bus
    }

    /// Get a reference to the connection config
    pub fn config(&self) -> &ConnectionConfig {
        &self.config
    }

    /// Get a reference to the storage backend.
    pub fn backend(&self) -> &StorageBackend {
        &self.backend
    }

    /// Get a content store scoped to one branch's storage namespace.
    ///
    /// Take the namespace from the branch's nameservice record
    /// ([`NsRecord::storage_namespace`](fluree_db_nameservice::NsRecord::storage_namespace))
    /// or loaded state ([`LedgerState::storage_namespace`]); a ledger id alone
    /// does not say where its artifacts live.
    pub fn content_store(&self, namespace: &StorageNamespace) -> Arc<dyn ContentStore> {
        self.backend.content_store(namespace)
    }

    /// Where blobs written under `namespace` are pinned against the garbage
    /// collector: by the storage, so every instance writing to it pins.
    pub(crate) fn blob_pinner(
        &self,
        namespace: &StorageNamespace,
    ) -> Option<fluree_db_core::BlobPinner> {
        self.admin_storage()?
            .blob_pins()
            .map(|pins| fluree_db_core::BlobPinner::new(pins, namespace.clone()))
    }

    /// Where `ledger_id`'s artifacts live, from its nameservice record.
    pub async fn storage_namespace(&self, ledger_id: &str) -> Result<StorageNamespace> {
        Ok(self
            .nameservice()
            .lookup(ledger_id)
            .await?
            .ok_or_else(|| ApiError::NotFound(format!("Ledger not found: {ledger_id}")))?
            .storage_namespace())
    }

    /// Get a content store for a graph source's artifacts, which always live
    /// under its own id.
    pub fn graph_source_store(&self, graph_source_id: &str) -> Result<Arc<dyn ContentStore>> {
        let namespace = StorageNamespace::parse_graph_source(graph_source_id)?;
        Ok(self.backend.content_store(&namespace))
    }

    /// Get a content store for `ledger_id` that walks branch ancestry on
    /// read miss.
    ///
    /// For non-branched ledgers this is identical to [`Self::content_store`];
    /// the only added cost is a single nameservice lookup. For branched
    /// ledgers it returns a `BranchedContentStore` that resolves pre-fork
    /// commits from the source branch's namespace, which a flat
    /// branch-scoped store cannot do.
    ///
    /// Use this on any path that walks the commit chain (catch-up,
    /// incremental indexing, full rebuild). Per-query reads against an
    /// already-loaded `LedgerState` do not need it — the branched store
    /// is already wired up by [`fluree_db_ledger::LedgerState::load`].
    pub async fn branched_content_store(&self, ledger_id: &str) -> Result<Arc<dyn ContentStore>> {
        Ok(fluree_db_nameservice::branched_content_store_for_id(
            &self.backend,
            self.nameservice_mode.reader(),
            ledger_id,
        )
        .await?)
    }

    /// Resolve a content store from an `Option<NsRecord>`, falling back
    /// to the flat store for `fallback` when no record is present.
    ///
    /// This collapses the recurring `match record { Some(...) => ..., None
    /// => ... }` pattern at every site that wants a branch-aware store
    /// when an `NsRecord` is in scope but may not be loaded yet.
    pub(crate) async fn content_store_for_record_or_id(
        &self,
        record: Option<&fluree_db_nameservice::NsRecord>,
        fallback: &StorageNamespace,
    ) -> Result<Arc<dyn ContentStore>> {
        Ok(fluree_db_nameservice::content_store_for_record_or_id(
            &self.backend,
            self.nameservice_mode.reader(),
            record,
            fallback,
        )
        .await?)
    }

    /// Read and parse a ledger's `default_context` blob from CAS via a
    /// branch-aware store. Returns `Ok(None)` when the record has no
    /// `default_context` CID set; returns `Err` on read or parse failure.
    /// Callers that want soft-fail behavior should match on the result.
    pub(crate) async fn load_default_context_blob(
        &self,
        record: &fluree_db_nameservice::NsRecord,
    ) -> Result<Option<serde_json::Value>> {
        Ok(fluree_db_nameservice::load_default_context_blob(
            &self.backend,
            self.nameservice_mode.reader(),
            record,
        )
        .await?)
    }

    /// Build `ledger_id`'s index in this process: incremental over the
    /// commits since the last index when possible, a full rebuild otherwise.
    /// The caller publishes the result. A branch whose built commits carry
    /// retention input is registered for retention first, and the build
    /// leaves out the history its `f:noHistory` rules dropped.
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn build_index(&self, ledger_id: &str) -> Result<fluree_db_indexer::IndexResult> {
        let mut config = fluree_db_indexer::IndexerConfig::default()
            .with_ledger_config_provider(self.ledger_config_provider());
        config.history_suppression = self
            .suppressed_history_for_index(fluree_db_core::LedgerId::parse(ledger_id)?.as_str())
            .await?;
        let config = self.fill_index_staging_dir(config);
        let content_store = self.branched_content_store(ledger_id).await?;
        let built = fluree_db_indexer::build_index_for_ledger(
            content_store,
            self.nameservice(),
            ledger_id,
            config,
        )
        .await?;
        self.register_built_retention(&built).await?;
        Ok(built)
    }

    /// Build a [`fluree_db_indexer::LedgerConfigProvider`] backed by this
    /// connection's storage + nameservice. Attach it to the indexer's
    /// `IndexerConfig` (via `with_ledger_config_provider`) so every index
    /// build — including CLI-driven incremental runs — refreshes its
    /// configured full-text properties and named-graph placement from the
    /// live ledger's config graph.
    ///
    /// The background indexer constructed at `FlureeBuilder::build()` time
    /// already attaches one of these automatically, as does
    /// [`Self::build_index`]; callers invoking
    /// `fluree_db_indexer::build_index_for_ledger` directly should attach
    /// their own by calling this method.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn ledger_config_provider(&self) -> Arc<dyn fluree_db_indexer::LedgerConfigProvider> {
        Arc::new(crate::indexer_config_provider::ApiLedgerConfigProvider {
            backend: self.backend.clone(),
            nameservice: self.nameservice_mode.as_arc_reader(),
            leaflet_cache: Arc::clone(&self.leaflet_cache),
        })
    }

    /// Per-instance cache for cross-ledger governance artifacts.
    ///
    /// Exposed so the resolver in `cross_ledger::resolver` can plug
    /// the cache between per-request memo and materialization, and
    /// for callers that want to introspect occupancy in tests.
    pub fn governance_cache(&self) -> &Arc<cross_ledger::GovernanceCache> {
        &self.governance_cache
    }

    /// Run `write`, which stores what it then publishes, in a write scope:
    /// on a cluster member what it stores is checked against what the
    /// cluster's collection condemned; elsewhere it runs as is.
    pub(crate) async fn write_scope<F: std::future::Future>(&self, write: F) -> F::Output {
        #[cfg(feature = "native")]
        if let Some(condemned) = self.condemned() {
            return condemned.scoped(write).await;
        }
        write.await
    }

    /// Get the raw address-based storage for admin/GC operations.
    ///
    /// Returns `None` for `Permanent` (IPFS) backends, which do not
    /// support address-based listing or deletion.
    pub fn admin_storage(&self) -> Option<&dyn Storage> {
        self.backend.admin_storage()
    }

    /// Get a reference to the R2RML cache
    pub fn r2rml_cache(&self) -> &std::sync::Arc<graph_source::R2rmlCache> {
        &self.r2rml_cache
    }

    /// Get a reference to the global decoded-artifact cache.
    pub fn leaflet_cache(&self) -> &std::sync::Arc<fluree_db_binary_index::LeafletCache> {
        &self.leaflet_cache
    }

    /// Global cache budget in MB.
    pub fn cache_budget_mb(&self) -> usize {
        self.config().cache.max_mb
    }

    /// Query-result cache ceiling in MB (in addition to [`Self::cache_budget_mb`]).
    pub fn result_cache_budget_mb(&self) -> usize {
        self.config().cache.query_result_mb()
    }

    /// Entries and weighted bytes in the query-result cache; `None` until a
    /// query has opted in.
    pub fn result_cache_usage(&self) -> Option<(u64, u64)> {
        self.result_cache.usage()
    }

    /// Check if ledger caching is enabled (true by default).
    pub fn is_caching_enabled(&self) -> bool {
        self.ledger_manager.is_some()
    }

    /// Get the ledger manager (if caching is enabled)
    pub fn ledger_manager(&self) -> Option<&Arc<LedgerManager>> {
        self.ledger_manager.as_ref()
    }
}

impl Fluree {
    /// The disk artifact cache directory for this instance: the one its
    /// remote content stores read through, which the Iceberg graph sources
    /// share for their data files and catalog cache.
    #[cfg(feature = "iceberg")]
    pub(crate) fn binary_store_cache_dir(&self) -> std::path::PathBuf {
        self.ledger_manager
            .as_ref()
            .map(|mgr| mgr.config().cache_dir.clone())
            .unwrap_or_else(|| LedgerManagerConfig::default().cache_dir)
    }
}

impl Fluree {
    /// Create a builder for a new ledger.
    ///
    /// Returns a [`CreateBuilder`] that supports `.import(path)` for bulk import
    /// or can be extended for other creation patterns.
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Bulk import from TTL chunks
    /// let result = fluree.create("mydb")
    ///     .import("/data/chunks/")
    ///     .threads(8)
    ///     .execute()
    ///     .await?;
    ///
    /// // Query normally after import
    /// let view = fluree.db("mydb").await?;
    /// let qr = fluree.query(&view, "SELECT * WHERE { ?s ?p ?o } LIMIT 10").await?;
    /// ```
    #[cfg(not(target_arch = "wasm32"))]
    pub fn create(&self, ledger_id: &str) -> import::CreateBuilder<'_> {
        import::CreateBuilder::new(self, ledger_id.to_string())
    }

    /// Bulk-import into a new named graph of an existing ledger.
    ///
    /// The same pipeline as [`Fluree::create`]`(..).import(..)`, continuing
    /// the ledger's commits and extending its index rather than building
    /// one: see [`import::GraphImportTarget`] for what it requires and how it
    /// holds the ledger.
    ///
    /// ```ignore
    /// let result = fluree
    ///     .import_into_graph("mydb", "http://example.org/graph/products")
    ///     .import("/data/products/")
    ///     .threads(8)
    ///     .execute()
    ///     .await?;
    /// ```
    #[cfg(not(target_arch = "wasm32"))]
    pub fn import_into_graph(
        &self,
        ledger_id: &str,
        graph_iri: &str,
    ) -> import::GraphImportTarget<'_> {
        import::GraphImportTarget::new(self, ledger_id.to_string(), graph_iri.to_string())
    }

    /// Create a lazy graph handle for a ledger at the latest head.
    ///
    /// No I/O occurs until a terminal method is called (`.load()`,
    /// `.query().execute()`, `.transact().commit()`).
    ///
    /// # Examples
    ///
    /// ```ignore
    /// // Lazy query
    /// let result = fluree
    ///     .graph("mydb:main")
    ///     .query()
    ///     .sparql("SELECT ?s WHERE { ?s ?p ?o }")
    ///     .execute()
    ///     .await?;
    ///
    /// // Lazy transact + commit
    /// let out = fluree
    ///     .graph("mydb:main")
    ///     .transact()
    ///     .insert(&data)
    ///     .commit()
    ///     .await?;
    ///
    /// // Materialize for reuse
    /// let db = fluree.graph("mydb:main").load().await?;
    /// ```
    pub fn graph(&self, ledger_id: &str) -> Graph<'_> {
        Graph::new(self, ledger_id.to_string(), TimeSpec::Latest)
    }

    /// Create a lazy graph handle at a specific time.
    ///
    /// Supports `TimeSpec::AtT`, `TimeSpec::AtTime` (ISO-8601),
    /// `TimeSpec::AtCommit` (SHA prefix), and `TimeSpec::Latest`.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let result = fluree
    ///     .graph_at("mydb:main", TimeSpec::AtT(42))
    ///     .query()
    ///     .jsonld(&q)
    ///     .execute()
    ///     .await?;
    /// ```
    pub fn graph_at(&self, ledger_id: &str, spec: TimeSpec) -> Graph<'_> {
        Graph::new(self, ledger_id.to_string(), spec)
    }
}

impl Fluree {
    /// Create a transaction builder using a cached [`LedgerHandle`].
    ///
    /// This is the recommended way to transact in server/application contexts.
    /// The handle is borrowed and its internal state is updated in-place
    /// on successful commit, ensuring concurrent readers see the update.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let handle = fluree.ledger_cached("mydb:main").await?;
    /// let result = fluree.stage(&handle)
    ///     .insert(&data)
    ///     .execute().await?;
    /// ```
    pub fn stage<'a>(&'a self, handle: &'a LedgerHandle) -> RefTransactBuilder<'a> {
        RefTransactBuilder::new(self, handle)
    }

    /// Create a transaction builder that consumes a `LedgerState`.
    ///
    /// Use this for CLI tools, scripts, or tests where you manage your own
    /// ledger state. The ledger state is consumed and returned in the result
    /// as an updated `LedgerState` after commit.
    ///
    /// For server/application contexts, prefer [`stage()`](Self::stage) which
    /// uses cached handles with proper concurrency support.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let result = fluree.stage_owned(ledger)
    ///     .insert(&data)
    ///     .execute().await?;
    /// let ledger = result.ledger;
    /// ```
    pub fn stage_owned(&self, ledger: LedgerState) -> OwnedTransactBuilder<'_> {
        OwnedTransactBuilder::new(self, ledger)
    }

    /// Stage a Cypher write statement.
    ///
    /// The Cypher parser produces a Txn that mirrors what the JSON-LD
    /// `@annotation` lowering produces: base triples plus an
    /// `f:reifies*` reifier bundle for every directed typed
    /// relationship (LPG-mode default).
    ///
    /// v1 supports CREATE only. SET / REMOVE / DELETE / DETACH
    /// DELETE / MERGE return clear deferred-feature errors. See
    /// `docs/concepts/cypher.md` for the surface.
    ///
    /// Context resolution: the ledger's configured `default_context`
    /// (if any) supplies `@vocab` and bare-identifier overrides
    /// (RDF-compat mode). A CAS read or parse failure on a configured
    /// context propagates as an error — writes never silently fall
    /// back to bare names when a custom context was specified. Bare
    /// namespace-0 names (the default) apply only when (a) the ledger
    /// has no nameservice record yet (genesis / pre-commit), or
    /// (b) the record exists but no `default_context` CID is
    /// configured.
    pub async fn transact_cypher(
        &self,
        ledger: LedgerState,
        cypher: &str,
    ) -> Result<TransactResult> {
        self.transact_cypher_with_params(ledger, cypher, None).await
    }

    /// Like [`transact_cypher`](Self::transact_cypher) but substitutes
    /// `$param` references from `params` before lowering.
    ///
    /// This convenience method carries no [`PolicyContext`], so a conditional
    /// `MERGE` here probes an UNWRAPPED view — correct precisely because there is
    /// no policy to enforce. A policy-gated caller must NOT route through here:
    /// it would choose the match-vs-create branch against unfiltered data. The
    /// consensus write path wraps the probe instead (see
    /// `fluree-db-consensus/src/local.rs`), and any future policy-aware variant
    /// of this method must do the same before calling
    /// [`resolve_conditional_cypher`](Self::resolve_conditional_cypher).
    pub async fn transact_cypher_with_params(
        &self,
        ledger: LedgerState,
        cypher: &str,
        params: Option<&fluree_db_cypher::ParamMap>,
    ) -> Result<TransactResult> {
        Ok(self
            .transact_cypher_returning(ledger, cypher, params)
            .await?
            .0)
    }

    /// Like [`transact_cypher_with_params`](Self::transact_cypher_with_params)
    /// but also answers a trailing `RETURN` on the write statement: the second
    /// tuple element is the Cypher-JSON envelope of the created entities
    /// (`None` when the statement has no RETURN clause). See
    /// [`crate::cypher_write::plan_write_return`] for the v1 surface.
    ///
    /// ## Scripts
    ///
    /// A semicolon-separated script of write statements executes
    /// sequentially, one commit per statement, matching `cypher-shell`
    /// autocommit semantics: later statements see earlier ones' effects, a
    /// failure aborts the remainder but keeps prior commits, and only the
    /// final statement may carry a `RETURN`. (For atomic multi-statement,
    /// use an explicit Bolt transaction.) Statement splitting respects
    /// string literals, backticked identifiers, and comments.
    pub async fn transact_cypher_returning(
        &self,
        ledger: LedgerState,
        cypher: &str,
        params: Option<&fluree_db_cypher::ParamMap>,
    ) -> Result<(TransactResult, Option<serde_json::Value>)> {
        let statements = crate::cypher_import::split_statements(cypher);
        if statements.len() > 1 {
            let mut ledger = ledger;
            let (last, init) = statements.split_last().expect("len > 1");
            for (i, stmt) in init.iter().enumerate() {
                if !crate::cypher_write::cypher_statement_is_write(stmt)? {
                    return Err(ApiError::cypher(
                        format!(
                            "statement {} of the script is a read — a script executes write \
                             statements; only the final statement may carry a RETURN",
                            i + 1
                        ),
                        Vec::new(),
                    ));
                }
                ledger = self
                    .transact_cypher_statement(ledger, stmt, params)
                    .await?
                    .0
                    .ledger;
            }
            return self.transact_cypher_statement(ledger, last, params).await;
        }
        // Single statement (any trailing `;` was consumed by the splitter).
        let single = statements.first().map_or(cypher, String::as_str);
        self.transact_cypher_statement(ledger, single, params).await
    }

    /// Execute exactly one Cypher write statement (the single-commit body of
    /// [`Self::transact_cypher_returning`]).
    async fn transact_cypher_statement(
        &self,
        ledger: LedgerState,
        cypher: &str,
        params: Option<&fluree_db_cypher::ParamMap>,
    ) -> Result<(TransactResult, Option<serde_json::Value>)> {
        // Multi-clause statements: the sequential driver stages clause-by-
        // clause into one commit and answers a trailing RETURN from its final
        // row table (so the created-entity-only RETURN planner below must not
        // see them).
        //
        // Unwrapped probes: this method carries no policy (see the
        // `transact_cypher_with_params` doc) — correct precisely because
        // there is nothing to enforce.
        if let Ok(ast) = crate::query::helpers::substituted_cypher_ast(cypher, params) {
            if let Some(sq) = crate::cypher_seq::detect_sequential(&ast) {
                let ledger_id = ledger.ledger_id().to_string();
                let index_config = crate::server_defaults::default_index_config();
                let outcome = self
                    .stage_cypher_sequential(
                        ledger,
                        &sq,
                        &ledger_id,
                        None,
                        Some(&index_config),
                        None,
                        None,
                        None,
                        None,
                    )
                    .await?;
                return self.commit_sequential_outcome(outcome, &index_config).await;
            }
        }

        // Plan the RETURN from the same parse+substitution the write plan
        // uses; a Some plan needs a caller-known skolem id so the created
        // Sids are reconstructible post-commit.
        let return_plan = {
            match crate::query::helpers::substituted_cypher_ast(cypher, params) {
                Ok(ast) => crate::cypher_write::plan_write_return(&ast)
                    .map_err(|e| ApiError::cypher(e, Vec::new()))?,
                // Parse errors surface with full diagnostics below.
                Err(_) => None,
            }
        };
        let skolem_txn_id = return_plan
            .as_ref()
            .map(|_| fluree_db_transact::generate_txn_id());

        let plan = self
            .cypher_write_plan_with_skolem(
                cypher,
                params,
                ledger.ledger_id(),
                &ledger.snapshot,
                skolem_txn_id.clone(),
            )
            .await?;
        let resolved = match plan {
            crate::cypher_write::WritePlan::Single(txn) => {
                crate::cypher_write::ResolvedConditional::single(*txn)
            }
            crate::cypher_write::WritePlan::Conditional(cw) => {
                // Unwrapped probe: this method has no policy. See the method doc.
                let probe = GraphDb::from_ledger_state(&ledger);
                self.resolve_conditional_cypher(&cw, probe, ledger.ledger_id(), &ledger.snapshot)
                    .await?
            }
            crate::cypher_write::WritePlan::Sequential(_) => {
                // Handled by the early detect_sequential branch above; the
                // same AST cannot classify differently here.
                return Err(ApiError::internal(
                    "sequential Cypher write reached the single-statement path",
                ));
            }
        };
        let mut builder = self.stage_owned(ledger).txn(resolved.primary);
        if let Some(followup) = resolved.followup {
            builder = builder.txn_followup(followup);
        }
        let result = builder.execute().await?;

        let rows = match (&return_plan, &skolem_txn_id) {
            (Some(plan), Some(id)) => {
                Some(crate::cypher_write::write_return_rows(plan, id, &result.ledger).await?)
            }
            _ => None,
        };
        Ok((result, rows))
    }

    /// Parse + param-substitute a Cypher write and classify it as a single
    /// `Txn` or a conditional write needing a pre-write probe.
    pub async fn cypher_write_plan(
        &self,
        cypher: &str,
        params: Option<&fluree_db_cypher::ParamMap>,
        ledger_id: &str,
        snapshot: &fluree_db_core::LedgerSnapshot,
    ) -> Result<crate::cypher_write::WritePlan> {
        self.cypher_write_plan_with_skolem(cypher, params, ledger_id, snapshot, None)
            .await
    }

    /// [`cypher_write_plan`](Self::cypher_write_plan) with a caller-supplied
    /// skolemization id (`TxnOpts::skolem_txn_id`), which makes the write's
    /// created-entity Sids reconstructible — the mechanism behind
    /// `CREATE … RETURN n` (see [`crate::cypher_write::write_return_rows`]).
    pub async fn cypher_write_plan_with_skolem(
        &self,
        cypher: &str,
        params: Option<&fluree_db_cypher::ParamMap>,
        ledger_id: &str,
        snapshot: &fluree_db_core::LedgerSnapshot,
        skolem_txn_id: Option<String>,
    ) -> Result<crate::cypher_write::WritePlan> {
        let ast = crate::query::helpers::substituted_cypher_ast(cypher, params)?;

        // Multi-clause statements route to the sequential driver FIRST — it
        // answers a trailing RETURN itself (full read surface off the final
        // row table), so the created-entity-only RETURN validation below must
        // not reject it.
        if let Some(sq) = crate::cypher_seq::detect_sequential(&ast) {
            return Ok(crate::cypher_write::WritePlan::Sequential(Box::new(sq)));
        }

        // Validate a trailing RETURN up front (lowering ignores it): the v1
        // surface is bare created-entity variables, and it never combines with
        // the conditional (probe-based) shapes.
        crate::cypher_write::plan_write_return(&ast)
            .map_err(|e| ApiError::cypher(e, Vec::new()))?;

        if let Some(cw) = crate::cypher_write::detect_conditional(&ast) {
            return Ok(crate::cypher_write::WritePlan::Conditional(Box::new(cw)));
        }
        let mut txn = self
            .lower_cypher_ast_to_txn(&ast, ledger_id, snapshot)
            .await?;
        txn.opts.skolem_txn_id = skolem_txn_id;
        Ok(crate::cypher_write::WritePlan::Single(Box::new(txn)))
    }

    /// Resolve a conditional Cypher write by probing the writer view, then
    /// lowering the chosen branch to a concrete `Txn`. The probe view must
    /// represent the same pre-write state the resulting `Txn` will commit
    /// against.
    ///
    /// POLICY CONTRACT: `probe_view` must already be policy-wrapped to match the
    /// write's governance. This method does not (and cannot) wrap it — it has no
    /// `PolicyContext` — so passing an unwrapped view under an active policy
    /// would select the `MERGE` match-vs-create branch against unfiltered data,
    /// leaking existence. Callers under policy wrap first (see
    /// `fluree-db-consensus/src/local.rs`, which wraps when the governance has
    /// any policy inputs).
    pub async fn resolve_conditional_cypher(
        &self,
        cw: &crate::cypher_write::ConditionalCypherWrite,
        probe_view: GraphDb,
        ledger_id: &str,
        snapshot: &fluree_db_core::LedgerSnapshot,
    ) -> Result<crate::cypher_write::ResolvedConditional> {
        use crate::cypher_write::ConditionalCypherWrite;
        use crate::cypher_write::ResolvedConditional;
        // Attach the ledger's default context so the probe resolves bare
        // identifiers the same way the write does.
        let default_context = match self.get_default_context(ledger_id).await {
            Ok(ctx) => ctx,
            Err(ApiError::NotFound(_)) => None,
            Err(e) => return Err(e),
        };
        // A write-decision probe reads asserted data only. Reasoning is a
        // read-time view over the ledger, not something the ledger holds, so
        // letting an entailed triple answer "does this already exist?" makes
        // the branch depend on the reasoner. Worse than a mis-branch: staging
        // does not reason, so an entailment-only match takes `ON MATCH` and
        // then updates nothing, and the statement silently writes nothing at
        // all. Explicit here rather than implicit in the view's origin,
        // because config-graph defaults are completed at query preparation
        // (`complete_config_defaults`) for every view that reaches it.
        //
        // For the same reason the probe reads the default graph alone, as
        // every read of a write statement does: the write stages against it,
        // whatever the ledger's union default graph.
        let probe_view = probe_view
            .with_default_context(default_context)
            .with_reasoning(fluree_db_query::ir::reasoning::ReasoningModes::none())
            .with_union_default_graph(false);

        match cw {
            ConditionalCypherWrite::MergeSet { merge, trailing } => {
                let part = &merge.pattern.parts[0];
                let probe = if part.tail.is_empty() {
                    // The SET items reference the MERGE variable, so the node
                    // needs one.
                    if part.head.var.is_none() {
                        return Err(ApiError::cypher(
                            "MERGE with ON MATCH SET or a trailing SET requires a node variable"
                                .to_string(),
                            Vec::new(),
                        ));
                    }
                    crate::cypher_write::build_merge_probe_ast(&part.head)
                } else {
                    crate::cypher_write::build_merge_path_probe_ast(merge)
                };
                let exists = self
                    .query_cypher_ast(&probe_view, &probe)
                    .await?
                    .row_count()
                    > 0;
                let ast = if exists {
                    crate::cypher_write::build_on_match_ast(merge, trailing)
                } else {
                    crate::cypher_write::build_create_ast(merge, trailing)
                };
                Ok(ResolvedConditional::single(
                    self.lower_cypher_ast_to_txn(&ast, ledger_id, snapshot)
                        .await?,
                ))
            }
            ConditionalCypherWrite::MergePerRowSet(update) => {
                // Per-row find-or-create (relationship, or an UNWIND-batch node
                // upsert) with an ON MATCH / trailing SET. Decompose into two
                // branches over the same leading rows, staged into one commit:
                // the ON MATCH SET over already-existing edges/nodes FIRST (it
                // only mutates properties, never existence), then the create
                // branch over the absent rows (its NOT EXISTS guard is thus
                // unaffected by the first branch). No probe needed — each branch's
                // guard partitions the rows.
                let merge = update
                    .write_clauses
                    .iter()
                    .find_map(|w| match w {
                        fluree_db_cypher::ast::WriteClause::Merge(m) => Some(m),
                        _ => None,
                    })
                    .ok_or_else(|| {
                        ApiError::cypher(
                            "per-row MERGE plan has no MERGE clause".to_string(),
                            Vec::new(),
                        )
                    })?;
                let on_match_ast =
                    crate::cypher_write::build_merge_per_row_on_match_ast(update, merge);
                let create_ast = crate::cypher_write::build_merge_per_row_create_ast(update);
                let primary = self
                    .lower_cypher_ast_to_txn(&on_match_ast, ledger_id, snapshot)
                    .await?;
                let followup = self
                    .lower_cypher_ast_to_txn(&create_ast, ledger_id, snapshot)
                    .await?;
                Ok(ResolvedConditional {
                    primary,
                    followup: Some(followup),
                })
            }
            ConditionalCypherWrite::DeleteNode(update) => {
                let delete = crate::cypher_write::delete_clause(update).ok_or_else(|| {
                    ApiError::cypher("DELETE plan has no DELETE clause".to_string(), Vec::new())
                })?;
                // Cypher requires bare DELETE to fail when a target still has
                // relationships. Probe each target in both directions.
                for target in &delete.targets {
                    // Only mandatorily-bound targets are well-defined here. An
                    // OPTIONAL-only binding can leave `target` unbound on some
                    // rows, where the appended relationship hop would bind an
                    // unrelated node and false-trigger the guard.
                    if !crate::cypher_write::bound_by_mandatory_match(update, &target.name) {
                        return Err(ApiError::cypher(
                            format!(
                                "DELETE of `{}` requires the node to be bound by a \
                                 mandatory MATCH (not only OPTIONAL MATCH)",
                                target.name
                            ),
                            Vec::new(),
                        ));
                    }
                    for inbound in [false, true] {
                        if self
                            .delete_target_has_relationship(&probe_view, update, target, inbound)
                            .await?
                        {
                            return Err(ApiError::cypher(
                                format!(
                                    "DELETE of `{}` failed: the node still has relationships; \
                                     use DETACH DELETE to remove it together with its relationships",
                                    target.name
                                ),
                                Vec::new(),
                            ));
                        }
                    }
                }
                // No relationships → the node retraction is identical to
                // DETACH DELETE.
                let ast = crate::cypher_write::build_detach_delete_ast(update);
                Ok(ResolvedConditional::single(
                    self.lower_cypher_ast_to_txn(&ast, ledger_id, snapshot)
                        .await?,
                ))
            }
            ConditionalCypherWrite::DeleteRel(update) => {
                // `DELETE r` retracts the relationship's base `(a)-[:T]->(b)`
                // triple, whose `f:reifies*` cascade removes the bundle; staging
                // refuses an edge that backs a parallel sibling too (see
                // `TxnOpts::relationship_deletes`). Lower the original DELETE
                // directly.
                let ast = fluree_db_cypher::CypherAst {
                    statement: fluree_db_cypher::ast::Statement::Update(update.clone()),
                    span: update.span,
                };
                Ok(ResolvedConditional::single(
                    self.lower_cypher_ast_to_txn(&ast, ledger_id, snapshot)
                        .await?,
                ))
            }
        }
    }

    async fn delete_target_has_relationship(
        &self,
        probe_view: &GraphDb,
        update: &fluree_db_cypher::ast::Update,
        target: &fluree_db_cypher::ast::Variable,
        inbound: bool,
    ) -> Result<bool> {
        use fluree_db_query::ir::{Pattern, QueryOutput, Ref, Term, TriplePattern};

        let probe_ast =
            crate::cypher_write::build_delete_target_probe_ast(&update.read_clauses, target);
        let (mut vars, mut parsed) = crate::query::helpers::lower_cypher_ast_to_ir(
            &probe_ast,
            &probe_view.snapshot,
            probe_view.default_context.as_ref(),
            Some((&*probe_view.overlay, probe_view.graph_id)),
            probe_view.policy_enforcer().map(|e| &**e),
        )?;

        let target_var = vars.get(&target.name).ok_or_else(|| {
            ApiError::cypher(
                format!("DELETE probe could not resolve target `{}`", target.name),
                Vec::new(),
            )
        })?;
        let pred_var = vars.get_or_insert("?#__cydel_p");
        let other_var = vars.get_or_insert(if inbound {
            "?#__cydel_s"
        } else {
            "?#__cydel_o"
        });

        let triple = if inbound {
            TriplePattern::new(
                Ref::Var(other_var),
                Ref::Var(pred_var),
                Term::Var(target_var),
            )
        } else {
            TriplePattern::new(
                Ref::Var(target_var),
                Ref::Var(pred_var),
                Term::Var(other_var),
            )
        };
        parsed.patterns.push(Pattern::Triple(triple));
        parsed.output = if inbound {
            QueryOutput::select_all(vec![pred_var])
        } else {
            QueryOutput::select_all(vec![pred_var, other_var])
        };
        parsed.limit = None;

        // A delete-target existence probe is internal bookkeeping, not a caller
        // request: it runs anonymous for override control by design.
        let executable = self
            .build_executable_for_view(probe_view, &parsed, None)
            .await?;
        let batches = self
            .execute_view_internal(
                probe_view,
                &vars,
                &executable,
                &fluree_db_core::Tracker::disabled(),
                &QueryExecutionOptions::default(),
            )
            .await?;
        let binary_graph = probe_view.binary_graph();

        for batch in &batches {
            for row in 0..batch.len() {
                let Some(pred) = batch.get(row, pred_var) else {
                    continue;
                };
                if !cypher_delete_predicate_is_relationship(pred, binary_graph.as_ref())? {
                    continue;
                }
                if inbound {
                    return Ok(true);
                }
                let Some(object) = batch.get(row, other_var) else {
                    continue;
                };
                if binding_is_node_ref(object) {
                    return Ok(true);
                }
            }
        }

        Ok(false)
    }

    /// Parse and lower a Cypher write statement to a `Txn`, resolving bare
    /// identifiers against the ledger's default context (so writes match the
    /// read path's IRI mapping). The returned `Txn` carries its own
    /// `namespace_delta`, so it can be staged against any builder
    /// (`stage_owned` for the owned-ledger path, or `stage(&handle)` for the
    /// server's cached-handle path, which keeps the in-memory cache current).
    pub async fn lower_cypher_to_txn(
        &self,
        ledger_id: &str,
        snapshot: &fluree_db_core::LedgerSnapshot,
        cypher: &str,
        params: Option<&fluree_db_cypher::ParamMap>,
    ) -> Result<fluree_db_transact::ir::Txn> {
        let ast = crate::query::helpers::substituted_cypher_ast(cypher, params)?;
        self.lower_cypher_ast_to_txn(&ast, ledger_id, snapshot)
            .await
    }

    /// Lower an already-parsed, param-substituted Cypher AST to a `Txn`,
    /// resolving bare identifiers against the ledger's default context. The
    /// conditional-write path uses this to lower the constructed branch ASTs
    /// (create vs on-match) it derives from a probe.
    pub async fn lower_cypher_ast_to_txn(
        &self,
        ast: &fluree_db_cypher::CypherAst,
        ledger_id: &str,
        snapshot: &fluree_db_core::LedgerSnapshot,
    ) -> Result<fluree_db_transact::ir::Txn> {
        self.lower_cypher_ast_to_txn_seeded(ast, ledger_id, snapshot, Vec::new())
            .await
    }

    /// [`Self::lower_cypher_ast_to_txn`] with externally-seeded variables:
    /// the sequential write driver lowers each clause's sub-statement with the
    /// row table's columns declared bound, then appends the row block itself
    /// (an `UnresolvedPattern::Values` of `PreBound` bindings) to the returned
    /// `Txn`'s `where_patterns`.
    pub(crate) async fn lower_cypher_ast_to_txn_seeded(
        &self,
        ast: &fluree_db_cypher::CypherAst,
        ledger_id: &str,
        snapshot: &fluree_db_core::LedgerSnapshot,
        seeded_vars: Vec<String>,
    ) -> Result<fluree_db_transact::ir::Txn> {
        // Pull @vocab and term overrides out of the ledger's default context so
        // write Cypher resolves bare identifiers the same way `query_cypher`
        // does. `Ok(None)` (no default_context configured) and
        // `Err(NotFound)` (genesis / no nameservice record yet) both mean "no
        // context" (bare namespace-0 names); every other error propagates so
        // writes never silently land under bare names when a custom context
        // couldn't be loaded.
        let default_context = match self.get_default_context(ledger_id).await {
            Ok(ctx) => ctx,
            Err(ApiError::NotFound(_)) => None,
            Err(e) => return Err(e),
        };
        let (vocab, overrides) =
            crate::query::helpers::extract_cypher_iri_mapping(default_context.as_ref());
        let cypher_opts = fluree_db_transact::lower_cypher_update::CypherLowerOpts {
            vocab,
            overrides,
            seeded_vars,
        };

        let mut ns = NamespaceRegistry::from_db(snapshot);
        Ok(
            fluree_db_transact::lower_cypher_update::lower_cypher_update(
                ast,
                &mut ns,
                TxnOpts::default(),
                cypher_opts,
            )?,
        )
    }

    /// Create a FROM-driven query builder.
    ///
    /// Use this when the query body itself specifies which ledgers to target
    /// (via `"from"` in JSON-LD or `FROM`/`FROM NAMED` in SPARQL).
    ///
    /// # Example
    ///
    /// ```ignore
    /// let result = fluree.query_from()
    ///     .jsonld(&query_with_from)
    ///     .policy(ctx)
    ///     .execute().await?;
    /// ```
    /// Create a FROM-driven query builder.
    ///
    /// When the `iceberg` feature is compiled, R2RML/Iceberg graph source
    /// support is automatically enabled — graph sources referenced via
    /// `FROM` or `GRAPH` patterns resolve transparently.
    pub fn query_from(&self) -> FromQueryBuilder<'_> {
        let builder = FromQueryBuilder::new(self);
        #[cfg(feature = "iceberg")]
        let builder = builder.with_r2rml();
        builder
    }

    /// Create a ledger info builder for retrieving comprehensive ledger metadata.
    ///
    /// Returns metadata including commit info, nameservice record, namespace
    /// codes, stats with decoded IRIs, and index information.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let info = fluree.ledger_info("mydb:main")
    ///     .with_context(&context)
    ///     .execute()
    ///     .await?;
    /// ```
    pub fn ledger_info(&self, ledger_id: &str) -> ledger_info::LedgerInfoBuilder<'_> {
        ledger_info::LedgerInfoBuilder::new(self, ledger_id.to_string())
    }

    /// Check if a ledger exists by address.
    ///
    /// Returns `true` if the ledger is registered in the nameservice,
    /// `false` otherwise. This is a lightweight check that only queries
    /// the nameservice without loading the ledger data.
    ///
    /// # Arguments
    /// * `ledger_id` - Ledger ID (e.g., "my/ledger") or full address
    ///
    /// # Example
    ///
    /// ```ignore
    /// if fluree.ledger_exists("my/ledger").await? {
    ///     let ledger = fluree.ledger("my/ledger").await?;
    /// } else {
    ///     let ledger = fluree.create_ledger(&config).await?;
    /// }
    /// ```
    pub async fn ledger_exists(&self, ledger_id: &str) -> Result<bool> {
        // Retracted counts as absent: tombstoning backends (the raft
        // nameservice) keep serving the record so admin tooling can read
        // the flag, but "exists" is a query-path question.
        Ok(self
            .nameservice()
            .lookup(ledger_id)
            .await?
            .is_some_and(|r| !r.retracted))
    }

    /// Get a cached ledger handle (loads if not cached).
    ///
    /// Ledger caching is enabled by default. If disabled via
    /// `FlureeBuilder::without_ledger_caching()`, returns an ephemeral
    /// handle that wraps a fresh load.
    pub async fn ledger_cached(&self, ledger_id: &str) -> Result<LedgerHandle> {
        self.ledger_handle(&LedgerId::parse(ledger_id)?).await
    }

    /// [`ledger_cached`](Self::ledger_cached) for an id the caller has
    /// already parsed (a route's path ledger): the handle is found by the id
    /// as it stands, with no second parse.
    pub async fn ledger_handle(&self, ledger_id: &LedgerId) -> Result<LedgerHandle> {
        match &self.ledger_manager {
            Some(mgr) => mgr.get_or_load(ledger_id).await,
            // Boxed like the manager's own load path
            // ([`LedgerManager::get_or_load`]), and as rare: every call loads.
            None => Ok(Self::ephemeral_handle(
                ledger_id,
                Box::pin(self.ledger(ledger_id)).await?,
            )),
        }
    }

    /// Caching disabled: a fresh load wrapped in an ephemeral handle, which is
    /// NOT cached (each call loads fresh). The concrete `BinaryIndexStore` is
    /// taken from the state's type-erased store, so the handle's binary store
    /// stays coherent with the snapshot's range provider.
    fn ephemeral_handle(ledger_id: &LedgerId, state: LedgerState) -> LedgerHandle {
        let binary_store = state.binary_store.as_ref().and_then(|te| {
            te.0.clone()
                .downcast::<fluree_db_binary_index::BinaryIndexStore>()
                .ok()
        });
        LedgerHandle::new(ledger_id.clone(), state, binary_store)
    }

    /// Disconnect a ledger from the connection cache
    ///
    /// Releases the cached ledger state, forcing a fresh load on the next access.
    /// Release a cached ledger handle.
    ///
    /// Use this when:
    /// - You want to force a fresh load of a ledger (e.g., after external changes)
    /// - You want to free memory for a ledger you no longer need
    /// - You're shutting down and want to release resources cleanly
    ///
    /// If caching is disabled, this is a no-op.
    /// If the ledger is currently being loaded or reloaded, waiters will receive
    /// cancellation errors.
    ///
    /// # Arguments
    ///
    /// * `ledger_id` - The ledger ID to disconnect
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Force fresh load on next access
    /// fluree.disconnect_ledger("my/ledger").await;
    ///
    /// // Next query will load fresh state
    /// let handle = fluree.ledger_cached("my/ledger").await?;
    /// ```
    pub async fn disconnect_ledger(&self, ledger_id: &str) {
        // An id that does not parse cannot have been cached.
        if let (Some(mgr), Ok(ledger_id)) = (&self.ledger_manager, LedgerId::parse(ledger_id)) {
            mgr.disconnect(&ledger_id).await;
        }
        // If caching is disabled, this is a no-op
    }

    /// Drop what this instance holds of `ledger_id`, whose stored history
    /// another instance changed in place (see
    /// [`fluree_db_nameservice::NameServiceEvent::LedgerRefresh`]): its
    /// cached state reloads on next use, after the erasure maps are listed
    /// again, and decoded leaves are read again.
    pub async fn refresh_ledger(&self, ledger_id: &str) {
        self.retention.watch.forget(ledger_id);
        self.expire_erasures();
        self.disconnect_ledger(ledger_id).await;
        self.clear_decoded();
    }

    /// After installing erasures over `holders`: as [`Self::refresh_ledger`]
    /// for each, then wait until every read of a commit or transaction
    /// document begun before this has finished, since one may still return
    /// an original.
    #[cfg(feature = "native")]
    pub(crate) async fn evict_erased(&self, holders: &[String]) {
        self.expire_erasures();
        for holder in holders {
            self.disconnect_ledger(holder).await;
            self.reasoning_index_state.forget_loaded(holder);
        }
        self.clear_decoded();
        if let Some(runtime) = self.retention.erasure.get() {
            runtime.index.drain().await;
        }
    }

    /// [`Self::refresh_ledger`] for every ledger cached here: a follower
    /// that may have missed a refresh.
    pub async fn refresh_ledgers(&self) {
        self.retention.watch.forget_all();
        self.expire_erasures();
        if let Some(mgr) = &self.ledger_manager {
            for ledger_id in mgr.cached_aliases().await {
                mgr.disconnect(&ledger_id).await;
            }
        }
        self.clear_decoded();
    }

    fn expire_erasures(&self) {
        #[cfg(feature = "native")]
        if let Some(runtime) = self.retention.erasure.get() {
            runtime.index.expire();
        }
    }

    fn clear_decoded(&self) {
        self.leaflet_cache().clear();
        crate::ontology_imports::global_schema_bundle_cache().clear();
        fluree_db_query::binary_scan::clear_translated_overlay_ops();
    }

    /// Disconnect the Fluree system, performing best-effort cleanup
    ///
    /// Callers should stop issuing new queries and transactions before calling
    /// this method. New operations issued concurrently with `disconnect` may
    /// receive cancellation errors, and `wait_all_idle` could block if new
    /// indexing work keeps arriving.
    ///
    /// This drains and releases cached state:
    /// 1. Cancels any pending background indexing and waits for in-progress work to idle
    /// 2. Evicts all cached ledgers from the ledger manager (with a shutdown flag
    ///    that prevents in-flight loaders from re-inserting)
    /// 3. Clears the R2RML mapping cache
    /// 4. Retires a file storage root's WAL
    ///
    /// It does not release the storage root's lock: that lasts until the
    /// instance's last clone is dropped. An instance
    /// that `SharedFluree` handles own is theirs to shut down, so this
    /// does nothing to it; close the handles instead.
    ///
    /// For full termination, the caller should also:
    /// - Abort the maintenance task JoinHandle (if spawned via `spawn_maintenance`)
    /// - Drop the Fluree instance (stops the indexer worker)
    pub async fn disconnect(&self) {
        #[cfg(feature = "native")]
        if self.root.owned_by_shared_handles {
            tracing::warn!(
                "disconnect() on an instance that SharedFluree handles own does nothing; \
                 close the handles instead"
            );
            return;
        }
        self.shut_down().await;
    }

    /// [`Self::disconnect`]'s work, for the owner of the instance's lifecycle.
    pub(crate) async fn shut_down(&self) {
        // 1. Cancel background indexing and wait for idle
        if let tx::IndexingMode::Background(handle) = &self.indexing_mode {
            handle.cancel_all().await;
            handle.wait_all_idle().await;
        }

        // 2. Evict all cached ledgers
        if let Some(mgr) = &self.ledger_manager {
            mgr.disconnect_all().await;
        }

        // 3. Clear R2RML cache
        self.r2rml_cache.clear().await;

        // 4. Retire the storage root's WAL, so the root reads the same
        //    to any binary. Dropping the last handle would do this too, but a
        //    background task may hold one for the life of the runtime.
        #[cfg(all(feature = "native", not(target_arch = "wasm32")))]
        if let Some(path) = self.config.index_storage.path.clone() {
            let checkpoint =
                tokio::task::spawn_blocking(move || FileStorage::checkpoint_wal(path.as_ref()))
                    .await
                    .map_err(|e| e.to_string())
                    .and_then(|r| r.map_err(|e| e.to_string()));
            if let Err(error) = checkpoint {
                tracing::warn!(
                    error,
                    "WAL checkpoint on disconnect failed; the next open will replay it"
                );
            }
        }
    }

    /// Refresh a cached ledger by polling the nameservice
    ///
    /// Refresh a cached ledger if stale.
    ///
    /// # Behavior
    ///
    /// - Looks up the latest nameservice record for the ledger
    /// - If the ledger is cached, compares local state vs remote and updates if stale
    /// - If the ledger is being loaded, waits for that load, then applies the
    ///   latest record
    /// - Does NOT cold-load: if the ledger isn't cached, returns `NotLoaded`
    ///
    /// # Returns
    ///
    /// - `Ok(None)` - Nameservice lookup returned no record (ledger doesn't
    ///   exist); a cached state of it is removed
    /// - `Ok(Some(NotifyResult::NotLoaded))` - Record exists but ledger not cached
    /// - `Ok(Some(NotifyResult::Current))` - Ledger is already up to date
    /// - `Ok(Some(NotifyResult::IndexUpdated))` - Index was refreshed incrementally
    /// - `Ok(Some(NotifyResult::CommitsApplied { count }))` - Commits applied incrementally
    /// - `Ok(Some(NotifyResult::Reloaded))` - Full reload was performed, as
    ///   when the record belongs to a ledger created under the name since
    ///
    /// # Use Cases
    ///
    /// - **Serverless/Lambda**: Poll for updates on warm invocations before querying
    /// - **Long-running processes**: Periodic freshness check without SSE subscriptions
    /// - **External updates**: Check if another process has committed new data
    ///
    /// # `min_t` enforcement
    ///
    /// Pass [`RefreshOpts`] with `min_t` to assert the ledger has reached at
    /// least that transaction time.  If, after pulling and applying the latest
    /// nameservice state, `t` is still below `min_t`, the call returns
    /// [`ApiError::AwaitTNotReached`].  The caller owns retry / back-off /
    /// timeout policy.
    ///
    /// # Important
    ///
    /// `refresh` is only meaningful when ledger caching is enabled (the server always
    /// enables caching). If caching is disabled, returns `Some(NotLoaded)`.
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Cold start: load the ledger
    /// let _ledger = fluree.ledger_cached("mydb:main").await?;
    ///
    /// // Later (warm invocation): poll for updates
    /// let result = fluree.refresh("mydb:main", Default::default()).await?;
    /// match result {
    ///     Some(r) => println!("refreshed to t={}, action={:?}", r.t, r.action),
    ///     None => println!("Ledger not found in nameservice"),
    /// }
    ///
    /// // With min_t enforcement (e.g. after a transaction returned t=42):
    /// let opts = RefreshOpts { min_t: Some(42) };
    /// match fluree.refresh("mydb:main", opts).await {
    ///     Ok(Some(r)) => println!("ready at t={}", r.t),
    ///     Err(ApiError::AwaitTNotReached { current, requested }) => {
    ///         println!("not yet: t={current}, need t={requested} — retry later");
    ///     }
    ///     _ => {}
    /// }
    /// ```
    pub async fn refresh(
        &self,
        ledger_id: &str,
        opts: RefreshOpts,
    ) -> Result<Option<RefreshResult>> {
        // Step A: Check if caching is enabled
        let mgr = match &self.ledger_manager {
            Some(mgr) => mgr,
            None => {
                // Caching disabled - refresh is a no-op
                return Ok(Some(RefreshResult {
                    t: 0,
                    action: NotifyResult::NotLoaded,
                }));
            }
        };

        let ledger_id = LedgerId::parse(ledger_id)?;

        // Step B: Lookup nameservice record. Always, even when the cached `t`
        // already meets `min_t`: a ledger created under the name since starts
        // again at `t` 1, so only the record tells the two apart. The cached
        // line is taken first: an index this record names is not installed
        // over a reload since. A load in flight is waited for first: it may
        // have read the record before a commit that has since returned, and
        // the record read next is applied only to a ledger it has loaded.
        mgr.join_load(&ledger_id).await;
        let planned_on = mgr.line_of(&ledger_id).await;
        let ns_record = match self.nameservice().lookup(&ledger_id).await? {
            Some(record) => record,
            // Gone, or never there: a cached state of it must not outlive it.
            None => {
                mgr.disconnect(&ledger_id).await;
                return Ok(None);
            }
        };
        // Step C: Use NsRecord.ledger_id as the cache key
        let canonical_alias = ns_record.ledger_id.clone();

        // Step D: Delegate to notify with the fresh record
        let action = mgr
            .notify_planned(
                NsNotify {
                    ledger_id: canonical_alias.clone(),
                    record: Some(ns_record),
                },
                Some(planned_on),
            )
            .await?;

        // Step E: Read resulting t from the cached state
        let t = mgr.current_t(&canonical_alias).await.unwrap_or(0);
        // Step F: Enforce min_t if requested
        if let Some(min_t) = opts.min_t {
            if t < min_t {
                return Err(ApiError::AwaitTNotReached {
                    requested: min_t,
                    current: t,
                });
            }
        }

        Ok(Some(RefreshResult { t, action }))
    }

    /// Spawn the ledger manager maintenance task (idle eviction)
    ///
    /// Returns JoinHandle for graceful shutdown. Call `.abort()` on shutdown.
    /// Should be called once after building Fluree.
    /// Returns None if caching is not enabled.
    ///
    /// Native-only: spawns onto the ambient tokio runtime, which browser
    /// builds do not have. A wasm embedder that wants idle eviction drives
    /// it from its own scheduler instead.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn spawn_maintenance(&self) -> Option<tokio::task::JoinHandle<()>> {
        self.ledger_manager
            .as_ref()
            .map(ledger_manager::LedgerManager::spawn_maintenance)
    }
}

fn binding_is_node_ref(binding: &fluree_db_query::Binding) -> bool {
    matches!(
        binding,
        fluree_db_query::Binding::Sid { .. }
            | fluree_db_query::Binding::IriMatch { .. }
            | fluree_db_query::Binding::Iri(_)
            | fluree_db_query::Binding::EncodedSid { .. }
    )
}

fn cypher_delete_predicate_is_relationship(
    binding: &fluree_db_query::Binding,
    binary_graph: Option<&fluree_db_binary_index::BinaryGraphView>,
) -> Result<bool> {
    let sid = match binding {
        fluree_db_query::Binding::Sid { sid, .. } => sid.clone(),
        fluree_db_query::Binding::IriMatch { primary_sid, .. } => primary_sid.clone(),
        fluree_db_query::Binding::EncodedPid { p_id } => {
            let gv = binary_graph.ok_or_else(|| {
                ApiError::query(
                    "DELETE relationship probe returned an encoded predicate without a binary graph",
                )
            })?;
            let iri = gv.store().resolve_predicate_iri(*p_id).ok_or_else(|| {
                ApiError::query(format!(
                    "DELETE relationship probe could not resolve predicate id {p_id}"
                ))
            })?;
            gv.store().encode_iri(iri)
        }
        fluree_db_query::Binding::Iri(iri) => {
            return Ok(iri.as_ref() != fluree_vocab::rdf::TYPE);
        }
        _ => return Ok(false),
    };

    Ok(!fluree_db_core::is_rdf_type(&sid) && !fluree_db_core::is_annotation_predicate(&sid))
}

// ============================================================================
// Default context management
// ============================================================================

/// Result of a set_default_context operation.
#[derive(Debug)]
pub enum SetContextResult {
    /// Context was successfully updated.
    Updated,
    /// CAS conflict — another writer updated the config concurrently.
    /// The caller may retry.
    Conflict,
}

/// Maximum retries for CAS conflict during context update.
const CONTEXT_CAS_MAX_RETRIES: usize = 3;

/// Where [`Fluree::archive_ledger_to_path`] writes before renaming over
/// `path`: a hidden `.partial` sibling in the same directory (so the rename
/// stays on one filesystem), unique per process and call so two archives to
/// one path never share it. `None` when `path` names no file.
#[cfg(not(target_arch = "wasm32"))]
fn partial_archive_path(path: &std::path::Path) -> Option<std::path::PathBuf> {
    use std::sync::atomic::{AtomicU64, Ordering};
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let name = path.file_name()?.to_string_lossy();
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    Some(path.with_file_name(format!(".{name}.{}-{seq}.partial", std::process::id())))
}

impl Fluree {
    /// Create an export builder for streaming RDF data from a ledger.
    ///
    /// # Example
    ///
    /// ```ignore
    /// use fluree_db_api::export::ExportFormat;
    ///
    /// let stats = fluree.export("mydb")
    ///     .format(ExportFormat::Turtle)
    ///     .write_to(&mut writer)
    ///     .await?;
    /// ```
    pub fn export(&self, ledger_id: &str) -> export_builder::ExportBuilder<'_> {
        export_builder::ExportBuilder::new(self, ledger_id.to_string())
    }

    /// Stream a self-contained ledger archive (`.flpack`) for `ledger_id`.
    ///
    /// This is the export side of the `fluree create --from <file>.flpack`
    /// pipeline. Frame bytes (header → commits → optional indexes →
    /// nameservice manifest → end) are written to `writer` in order, so the
    /// caller can target a file, stdout, or any `AsyncWrite` sink without
    /// buffering the full archive in memory.
    ///
    /// `include_indexes` controls whether binary index artifacts ride along
    /// (`true` → instantly queryable on import; `false` → smaller archive,
    /// import will need to reindex). When the ledger has no index root, the
    /// flag is silently downgraded to commits-only.
    pub async fn archive_ledger<W: tokio::io::AsyncWrite + Unpin + Send>(
        &self,
        ledger_id: &str,
        include_indexes: bool,
        writer: &mut W,
    ) -> Result<pack::PackStreamResult> {
        use tokio::io::AsyncWriteExt as _;

        let record = self
            .nameservice()
            .lookup(ledger_id)
            .await?
            .ok_or_else(|| ApiError::NotFound(ledger_id.to_string()))?;

        let canonical_id = record.ledger_id.clone();
        let handle = self.ledger_cached(&canonical_id).await?;

        // Source the manifest *and* the pack request from the same view, so
        // the archive bytes and the manifest pointers always agree. Reading
        // the heads from the nameservice record while reading the pack
        // contents from the cached handle could disagree if the cache is
        // behind a freshly committed head.
        let view = handle.snapshot().await;

        let head_commit_id = view.head_commit_id.clone().ok_or_else(|| {
            ApiError::internal(format!("ledger {canonical_id} has no head commit to pack"))
        })?;

        // `full_ledger_pack_request` silently drops the index when the
        // ledger has none. Mirror that decision here so we never advertise
        // an `index_head_id` we did not archive.
        let archived_index = if include_indexes {
            view.head_index_id.clone()
        } else {
            None
        };
        let request = match archived_index.clone() {
            Some(index_root) => pack::PackRequest::with_indexes(
                vec![head_commit_id.clone()],
                vec![],
                index_root,
                None,
            ),
            None => pack::PackRequest::commits(vec![head_commit_id.clone()], vec![]),
        };

        let mut manifest = serde_json::json!({
            "phase": "nameservice",
            "ledger_id": canonical_id,
            "name": record.name,
            "branch": record.branch,
            "commit_head_id": head_commit_id.to_string(),
            "commit_t": view.t,
        });
        if let Some(cid) = archived_index.as_ref() {
            manifest["index_head_id"] = serde_json::Value::String(cid.to_string());
            manifest["index_t"] = serde_json::Value::from(view.index_t());
        }
        // Carry the ledger's stored default JSON-LD context so the restored
        // ledger keeps it. `stream_archive` ships the referenced blob as a data
        // frame; the importer re-points the new ledger's config at it. Only set
        // when present — `stream_archive` keys blob inclusion off this field.
        if let Some(ctx_cid) = record.default_context.as_ref() {
            manifest["default_context_id"] = serde_json::Value::String(ctx_cid.to_string());
        }
        // The removal journal, so the restored ledger serves no history this
        // one no longer serves.
        if let Some(retention) = self.retention_archive_section(&canonical_id).await? {
            manifest["retention"] = retention;
        }

        let (tx, mut rx) = tokio::sync::mpsc::channel::<pack::PackChunk>(64);

        // Run producer and consumer concurrently in the same task: the
        // producer is borrowing `&self`, so we cannot `tokio::spawn` it
        // without an owning handle. The bounded channel still gives us
        // backpressure as long as the consumer keeps draining.
        let producer = pack::stream_archive(self, &handle, &request, manifest, tx);
        // `async move` so the consumer owns `rx`. On consumer error the
        // closure unwinds, `rx` drops, the channel closes, and the producer's
        // bounded `send` returns `Err` — otherwise `tokio::join!` would keep
        // polling a producer that is permanently blocked on a full channel.
        let consumer = async move {
            while let Some(chunk) = rx.recv().await {
                let bytes = chunk.map_err(|e| ApiError::internal(format!("pack stream: {e}")))?;
                writer
                    .write_all(&bytes)
                    .await
                    .map_err(|e| ApiError::internal(format!("archive write: {e}")))?;
            }
            writer
                .flush()
                .await
                .map_err(|e| ApiError::internal(format!("archive flush: {e}")))?;
            Ok::<_, ApiError>(())
        };

        let (producer_result, consumer_result) = tokio::join!(producer, consumer);
        // Surface a producer-side failure even if the consumer drained
        // cleanly. Without this, a corrupt or empty archive would land on
        // disk and `archive_ledger` would still report success.
        let stats = producer_result
            .map_err(|e| ApiError::internal(format!("archive generation failed: {e}")))?;
        consumer_result?;
        Ok(stats)
    }

    /// [`Self::archive_ledger`] into the file at `path`, which only ever holds
    /// a finished archive.
    ///
    /// The archive goes to a hidden `.partial` file beside `path`, is synced,
    /// and is renamed over `path` once it's complete. A failed archive removes
    /// the partial file, so nothing is left under the name asked for (where it
    /// would pass for a finished `.flpack` until a restore failed on it), and a
    /// file already at `path` is kept as it was.
    ///
    /// A `path` that exists but isn't a regular file is written in place and
    /// left alone on an error, as a plain create-and-write would: a rename
    /// can't stand in for writing to `/dev/stdout` or a FIFO, and over a
    /// symlink it would replace the link instead of writing through it.
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn archive_ledger_to_path(
        &self,
        ledger_id: &str,
        include_indexes: bool,
        path: &std::path::Path,
    ) -> Result<pack::PackStreamResult> {
        let io_err = |what: &str, at: &std::path::Path, e: std::io::Error| {
            ApiError::internal(format!("cannot {what} {}: {e}", at.display()))
        };

        let existing = tokio::fs::symlink_metadata(path).await.ok();
        if existing.is_some_and(|meta| !meta.is_file()) {
            let file = tokio::fs::File::create(path)
                .await
                .map_err(|e| io_err("write", path, e))?;
            let mut out = tokio::io::BufWriter::new(file);
            return self
                .archive_ledger(ledger_id, include_indexes, &mut out)
                .await;
        }

        let partial = partial_archive_path(path)
            .ok_or_else(|| ApiError::internal(format!("not a file path: {}", path.display())))?;
        let file = tokio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&partial)
            .await
            .map_err(|e| io_err("create", &partial, e))?;
        let mut out = tokio::io::BufWriter::new(file);
        let archived = match self
            .archive_ledger(ledger_id, include_indexes, &mut out)
            .await
        {
            // `archive_ledger` has flushed `out`; sync so the rename can't
            // publish a file whose bytes a crash would still lose.
            Ok(stats) => match out.get_mut().sync_all().await {
                Ok(()) => Ok(stats),
                Err(e) => Err(io_err("write", &partial, e)),
            },
            Err(e) => Err(e),
        };
        // Close the file before renaming or removing it.
        drop(out);
        let finished = match archived {
            Ok(stats) => tokio::fs::rename(&partial, path)
                .await
                .map(|()| stats)
                .map_err(|e| io_err("write", path, e)),
            Err(e) => Err(e),
        };
        if finished.is_err() {
            let _ = tokio::fs::remove_file(&partial).await;
        }
        finished
    }

    /// Walk the commit chain for a ledger and return per-commit summaries.
    ///
    /// `limit` caps the number of returned summaries (newest-first by `t`).
    /// The returned `total` reflects the full chain length regardless of cap;
    /// truncation is implied by `summaries.len() < total`.
    ///
    /// Uses a branch-aware content store so the walk crosses fork points —
    /// pre-fork commits live under the source branch's namespace, not the
    /// current branch's.
    pub async fn commit_log(
        &self,
        ledger_id: &str,
        limit: Option<usize>,
    ) -> Result<(Vec<CommitSummary>, usize)> {
        let record = self
            .nameservice()
            .lookup(ledger_id)
            .await?
            .ok_or_else(|| ApiError::NotFound(ledger_id.to_string()))?;

        let head = match record.commit_head_id.as_ref() {
            Some(id) => id.clone(),
            None => return Ok((Vec::new(), 0)),
        };

        let store = fluree_db_nameservice::branched_content_store_for_record(
            self.backend(),
            self.nameservice(),
            &record,
        )
        .await?;

        let (summaries, total) =
            fluree_db_core::walk_commit_summaries(&store, &head, 0, limit).await?;
        Ok((summaries, total))
    }

    /// Get the default JSON-LD context for a ledger.
    ///
    /// Reads the context CID from nameservice config and fetches the blob
    /// from CAS. Returns `None` if no default context has been set.
    pub async fn get_default_context(&self, ledger_id: &str) -> Result<Option<serde_json::Value>> {
        // Resolve to canonical ledger ID (e.g., "mydb" -> "mydb:main")
        let record = self
            .nameservice()
            .lookup(ledger_id)
            .await?
            .ok_or_else(|| ApiError::NotFound(ledger_id.to_string()))?;
        let canonical_id = &record.ledger_id;

        // Read config to get context CID
        use fluree_db_nameservice::ConfigLookup as _;
        let config = self.nameservice_mode.get_config(canonical_id).await?;
        let ctx_cid = config
            .as_ref()
            .and_then(|c| c.payload.as_ref())
            .and_then(|p| p.default_context.as_ref());

        let cid = match ctx_cid {
            Some(cid) => cid,
            None => return Ok(None),
        };

        // Branch-aware store: branches inherit the parent's default
        // context CID until they publish their own, and that blob lives
        // under the source branch's namespace.
        let cs = fluree_db_nameservice::branched_content_store_for_record(
            self.backend(),
            self.nameservice(),
            &record,
        )
        .await?;
        let bytes = cs.get(cid).await.map_err(|e| {
            ApiError::internal(format!("failed to read default context from CAS: {e}"))
        })?;

        let ctx: serde_json::Value = serde_json::from_slice(&bytes).map_err(|e| {
            ApiError::internal(format!("failed to parse default context JSON: {e}"))
        })?;

        Ok(Some(ctx))
    }

    /// Set (replace) the default JSON-LD context for a ledger.
    ///
    /// Writes the new context blob to CAS, then updates the nameservice config
    /// using compare-and-set semantics. Retries internally on CAS conflict
    /// (up to 3 attempts). After success, invalidates the ledger cache so
    /// subsequent queries pick up the new context.
    pub async fn set_default_context(
        &self,
        ledger_id: &str,
        context: &serde_json::Value,
    ) -> Result<SetContextResult> {
        // Validate: context must be a JSON object (prefix → IRI map)
        if !context.is_object() {
            return Err(ApiError::Config(
                "context must be a JSON object mapping prefixes to IRIs".to_string(),
            ));
        }

        // Resolve to canonical ledger ID (e.g., "mydb" -> "mydb:main")
        let record = self
            .nameservice()
            .lookup(ledger_id)
            .await?
            .ok_or_else(|| ApiError::NotFound(ledger_id.to_string()))?;
        self.push_default_context(&record, context).await
    }

    /// [`Self::set_default_context`] for the branch `record` describes,
    /// which need not be visible yet.
    pub(crate) async fn push_default_context(
        &self,
        record: &NsRecord,
        context: &serde_json::Value,
    ) -> Result<SetContextResult> {
        let canonical_id = &record.ledger_id;
        let namespace = record.storage_namespace();

        // Serialize and write context blob to CAS
        let context_bytes = serde_json::to_vec(context)
            .map_err(|e| ApiError::internal(format!("failed to serialize context: {e}")))?;

        let cs = self.content_store(&namespace);
        let new_cid = cs
            .put(ContentKind::LedgerConfig, &context_bytes)
            .await
            .map_err(|e| ApiError::internal(format!("failed to write context to CAS: {e}")))?;

        // CAS loop: read current config, push new config
        for attempt in 0..CONTEXT_CAS_MAX_RETRIES {
            use fluree_db_nameservice::ConfigLookup as _;
            let current_config = self.nameservice_mode.get_config(canonical_id).await?;

            let old_cid = current_config
                .as_ref()
                .and_then(|c| c.payload.as_ref())
                .and_then(|p| p.default_context.clone());

            // Preserve existing config_id and extra fields
            let mut new_payload = current_config
                .as_ref()
                .and_then(|c| c.payload.clone())
                .unwrap_or_default();
            new_payload.default_context = Some(new_cid.clone());

            let new_v = current_config.as_ref().map_or(1, |c| c.v + 1);
            let new_config = ConfigValue::new(new_v, Some(new_payload));

            match self
                .publisher()?
                .push_config_fenced(
                    canonical_id,
                    record.fence,
                    current_config.as_ref(),
                    &new_config,
                )
                .await?
            {
                ConfigCasResult::Updated => {
                    tracing::info!(
                        cid = %new_cid,
                        ledger = %canonical_id,
                        "default context updated"
                    );

                    // GC old blob if CID changed.
                    if let Some(old) = old_cid {
                        if old != new_cid {
                            let cs = self.content_store(&namespace);
                            if let Err(e) = cs.release(&old).await {
                                tracing::debug!(
                                    %e,
                                    old_cid = %old,
                                    "could not release old default context blob"
                                );
                            }
                        }
                    }

                    // Invalidate cached ledger so next query reloads with new context
                    self.disconnect_ledger(canonical_id).await;

                    return Ok(SetContextResult::Updated);
                }
                ConfigCasResult::Conflict { .. } => {
                    tracing::debug!(
                        attempt,
                        ledger = %canonical_id,
                        "CAS conflict updating default context, retrying"
                    );
                    continue;
                }
            }
        }

        // All retries exhausted — best-effort GC the orphan blob we wrote.
        let cs = self.content_store(&namespace);
        if let Err(e) = cs.release(&new_cid).await {
            tracing::debug!(
                %e,
                orphan_cid = %new_cid,
                "could not release orphan context blob after conflict"
            );
        }

        Ok(SetContextResult::Conflict)
    }
}

/// Convenience functions for common configurations
///
/// Create a file-backed Fluree instance
///
/// This is the most common configuration for production use.
#[cfg(feature = "native")]
pub fn fluree_file(path: impl Into<String>) -> Result<Fluree> {
    FlureeBuilder::file(path).build()
}

/// Create a memory-backed Fluree instance
///
/// Useful for testing or when persistence is not needed.
pub fn fluree_memory() -> Fluree {
    FlureeBuilder::memory().build_memory()
}

#[cfg(test)]
mod tests {
    use super::*;
    use fluree_db_nameservice::testing::CurrentFence;

    /// Local reads route like every other read: commit blobs to the commit
    /// tier, everything else to the index tier.
    #[tokio::test]
    async fn tiered_storage_serves_local_bytes_from_the_owning_tier() {
        let commit = MemoryStorage::new();
        let index = MemoryStorage::new();
        let commit_addr = "fluree:memory://l/main/commit/abc.fcv2";
        let index_addr = "fluree:memory://l/main/index/objects/leaves/def.fli";
        commit.insert(commit_addr, b"commit".to_vec());
        index.insert(index_addr, b"leaf".to_vec());
        let tiered = TieredStorage::new(commit.clone(), index.clone());

        assert_eq!(tiered.get_local(commit_addr).unwrap().unwrap(), b"commit");
        assert_eq!(tiered.get_local(index_addr).unwrap().unwrap(), b"leaf");
        // Each address only in the other tier: not found where it routes.
        commit.insert(index_addr, b"misplaced".to_vec());
        index.remove(index_addr);
        assert!(tiered.get_local(index_addr).unwrap().is_none());
    }

    /// Retention records go with the commits: nothing rebuilds them.
    #[tokio::test]
    async fn tiered_storage_keeps_retention_records_with_the_commits() {
        let commit = MemoryStorage::new();
        let index = MemoryStorage::new();
        let tiered = TieredStorage::new(commit.clone(), index.clone());
        let record = "fluree:memory://@retention/journal/abc/def.json";
        tiered.write_bytes(record, b"journal").await.unwrap();

        assert_eq!(commit.read_bytes(record).await.unwrap(), b"journal");
        assert!(!index.exists(record).await.unwrap());
        assert_eq!(
            tiered.list_prefix("fluree:memory://").await.unwrap(),
            [record]
        );
    }

    /// Every constructor that takes a storage fronts a remote one with the
    /// disk cache, as the builder does; local storage is left as it is.
    #[test]
    #[cfg(feature = "native")]
    fn every_constructor_fronts_remote_storage_with_the_disk_cache() {
        let ns = || {
            NameServiceMode::ReadWrite(Arc::new(
                fluree_db_nameservice::memory::MemoryNameService::new(),
            ))
        };
        let remote = || MemoryStorage::new().simulating_remote();
        let built = [
            Fluree::new(ConnectionConfig::default(), remote(), ns()),
            Fluree::from_backend(
                ConnectionConfig::default(),
                StorageBackend::Managed(Arc::new(remote())),
                ns(),
            ),
            Fluree::with_indexing_mode(
                ConnectionConfig::default(),
                remote(),
                ns(),
                tx::IndexingMode::Disabled,
            ),
        ];
        for fluree in built {
            assert!(
                matches!(fluree.backend(), StorageBackend::Cached(_)),
                "{:?}",
                fluree.backend()
            );
        }
        let local = Fluree::new(ConnectionConfig::default(), MemoryStorage::new(), ns());
        assert!(matches!(local.backend(), StorageBackend::Managed(_)));
    }

    #[tokio::test]
    async fn test_fluree_builder_memory() {
        let fluree = FlureeBuilder::memory().cache_max_mb(500).build_memory();

        assert_eq!(fluree.config.cache.max_mb, 500);
    }

    // A tempdir, not a hardcoded path: `build()` is a startup path, and
    // startup sweeps crash-orphaned staging files — pointing it at a shared
    // directory like /tmp/test would have this test unlinking an operator's
    // stale `.tmp` files.
    #[tokio::test]
    #[cfg(feature = "native")]
    async fn test_fluree_builder_file() {
        let dir = tempfile::tempdir().unwrap();
        let result = FlureeBuilder::file(dir.path().to_str().unwrap())
            .without_indexing()
            .parallelism(8)
            .cache_max_mb(1000)
            .build();

        assert!(result.is_ok());
        let fluree = result.unwrap();
        assert_eq!(fluree.config.parallelism, 8);
    }

    /// Moving the sweep out of `FileStorage::new` must not cost the builder
    /// path its sweep: building a file-backed instance is startup, and
    /// startup reclaims what a crash left behind. Built without a runtime
    /// (no indexer, no ledger cache — nothing to spawn) so the walk runs
    /// inline and the assertion cannot race it.
    #[test]
    #[cfg(feature = "native")]
    fn building_a_file_instance_sweeps_orphaned_staging() {
        let dir = tempfile::tempdir().unwrap();
        // A stale orphan in the staging format, another process's token,
        // aged well past the 24h threshold.
        let orphan = dir.path().join("leaf.json.4242.fedcba9876543210.0.tmp");
        std::fs::write(&orphan, b"half a leaf").unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&orphan)
            .unwrap()
            .set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(48 * 3600))
            .unwrap();

        let _fluree = FlureeBuilder::file(dir.path().to_str().unwrap())
            .without_indexing()
            .without_ledger_caching()
            .build()
            .unwrap();

        assert!(
            !orphan.exists(),
            "the builder startup path lost the staging sweep"
        );
    }

    #[test]
    #[cfg(feature = "native")]
    fn test_fluree_builder_no_path_error() {
        let result = FlureeBuilder::new().build();
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_fluree_memory_convenience() {
        let _fluree = fluree_memory();
    }

    // ========================================================================
    // IndexConfig propagation tests (commit e6d0044)
    // ========================================================================

    #[tokio::test]
    async fn test_default_index_config_returns_defaults_without_thresholds() {
        let fluree = FlureeBuilder::memory().build_memory();
        let cfg = fluree.default_index_config();
        let expected = server_defaults::default_index_config();
        assert_eq!(cfg.reindex_min_bytes, expected.reindex_min_bytes);
        assert_eq!(cfg.reindex_max_bytes, expected.reindex_max_bytes);
    }

    #[tokio::test]
    async fn test_with_indexing_thresholds_propagates_to_default_index_config() {
        // This is the exact scenario that was broken before e6d0044:
        // custom thresholds set via the builder were silently dropped.
        let fluree = FlureeBuilder::memory()
            .with_indexing_thresholds(500_000, 5_000_000)
            .build_memory();

        let cfg = fluree.default_index_config();
        assert_eq!(cfg.reindex_min_bytes, 500_000);
        assert_eq!(cfg.reindex_max_bytes, 5_000_000);
    }

    #[test]
    fn test_with_indexer_config_composes_with_thresholds_in_either_order() {
        // Pins the merge semantics both ways: the sibling test above exists
        // because one half of this merge was once silently dropped (e6d0044);
        // this guards the other half.
        let custom = IndexerConfig::default().with_incremental_max_commits(123);

        let b1 = FlureeBuilder::memory()
            .with_indexing_thresholds(500_000, 5_000_000)
            .with_indexer_config(custom.clone());
        let cfg1 = b1.indexing_config.as_ref().expect("set");
        assert_eq!(cfg1.indexer_config.incremental_max_commits, 123);
        assert_eq!(cfg1.index_config.reindex_min_bytes, 500_000);

        let b2 = FlureeBuilder::memory()
            .with_indexer_config(custom)
            .with_indexing_thresholds(500_000, 5_000_000);
        let cfg2 = b2.indexing_config.as_ref().expect("set");
        assert_eq!(cfg2.indexer_config.incremental_max_commits, 123);
        assert_eq!(cfg2.index_config.reindex_min_bytes, 500_000);
    }

    /// The env → `ServerConfig` → `with_gc_settings` → `IndexerConfig` path
    /// is otherwise unpinned. This covers the builder hop in both orders
    /// relative to the thresholds, and that `None` leaves the defaults alone.
    #[test]
    fn test_with_gc_settings_reaches_indexer_config_in_either_order() {
        let b1 = FlureeBuilder::memory()
            .with_indexing_thresholds(500_000, 5_000_000)
            .with_gc_settings(Some(3), Some(45), Some(12));
        let cfg1 = b1.indexing_config.as_ref().expect("set");
        assert_eq!(cfg1.indexer_config.gc_max_old_indexes, 3);
        assert_eq!(cfg1.indexer_config.gc_min_time_mins, 45);
        assert_eq!(cfg1.indexer_config.gc_hard_max_old_indexes, Some(12));
        assert_eq!(cfg1.index_config.reindex_min_bytes, 500_000);
        assert!(b1.indexer_config_user_set);

        let b2 = FlureeBuilder::memory()
            .with_gc_settings(Some(3), Some(45), Some(12))
            .with_indexing_thresholds(500_000, 5_000_000);
        let cfg2 = b2.indexing_config.as_ref().expect("set");
        assert_eq!(cfg2.indexer_config.gc_max_old_indexes, 3);
        assert_eq!(cfg2.indexer_config.gc_min_time_mins, 45);
        assert_eq!(cfg2.indexer_config.gc_hard_max_old_indexes, Some(12));
        assert_eq!(cfg2.index_config.reindex_min_bytes, 500_000);

        let b3 = FlureeBuilder::memory().with_gc_settings(None, None, None);
        let cfg3 = b3.indexing_config.as_ref().expect("set");
        let defaults = IndexerConfig::default();
        assert_eq!(
            cfg3.indexer_config.gc_max_old_indexes,
            defaults.gc_max_old_indexes
        );
        assert_eq!(
            cfg3.indexer_config.gc_min_time_mins,
            defaults.gc_min_time_mins
        );
        assert_eq!(
            cfg3.indexer_config.gc_hard_max_old_indexes,
            defaults.gc_hard_max_old_indexes
        );
        assert_eq!(defaults.gc_hard_max_old_indexes, Some(10));
        assert!(!b3.indexer_config_user_set);
    }

    #[tokio::test]
    async fn test_indexer_handle_none_without_background_indexing() {
        let fluree = FlureeBuilder::memory().build_memory();
        assert!(fluree.indexer_handle().is_none());
    }

    /// Shared-buffer writer for asserting on emitted tracing output.
    #[derive(Clone, Default)]
    struct WarnBuf(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl WarnBuf {
        fn contents(&self) -> String {
            String::from_utf8(self.0.lock().unwrap().clone()).expect("utf8 log output")
        }
    }

    impl std::io::Write for WarnBuf {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for WarnBuf {
        type Writer = WarnBuf;
        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    fn capture_warnings() -> (WarnBuf, tracing::subscriber::DefaultGuard) {
        let buf = WarnBuf::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(buf.clone())
            .with_max_level(tracing::Level::WARN)
            .finish();
        let guard = fluree_test_support::scoped_default(subscriber);
        (buf, guard)
    }

    const DISCARD_WARNING: &str =
        "explicitly-set indexing configuration other than its data_dir is ignored";

    #[tokio::test]
    async fn test_explicit_indexer_config_into_build_memory_warns() {
        let (buf, _guard) = capture_warnings();

        let _fluree = FlureeBuilder::memory()
            .with_indexer_config(IndexerConfig::default())
            .build_memory();

        let out = buf.contents();
        assert!(
            out.contains(DISCARD_WARNING),
            "expected discard warning, got: {out:?}"
        );
        assert!(
            out.contains("build_memory"),
            "warning should name the build path, got: {out:?}"
        );
    }

    #[cfg(feature = "native")]
    #[tokio::test]
    async fn test_default_file_builder_into_build_with_does_not_warn() {
        let (buf, _guard) = capture_warnings();

        // `file()` pre-populates `indexing_config` by default; routing that
        // builder through an indexing-disabled build path must NOT warn —
        // only an explicit setter call makes the discard surprising.
        let tmp = tempfile::TempDir::new().expect("tempdir");
        let _fluree = FlureeBuilder::file(tmp.path().to_string_lossy().to_string()).build_with(
            MemoryStorage::new(),
            NameServiceMode::ReadWrite(Arc::new(MemoryNameService::new())),
        );

        let out = buf.contents();
        assert!(
            !out.contains(DISCARD_WARNING),
            "default-config discard must not warn, got: {out:?}"
        );
    }

    #[tokio::test]
    async fn test_without_indexing_resets_the_discard_warning() {
        let (buf, _guard) = capture_warnings();

        // An explicit opt-out after an explicit opt-in makes the discard
        // intentional — no warning.
        let _fluree = FlureeBuilder::memory()
            .with_indexer_config(IndexerConfig::default())
            .without_indexing()
            .build_memory();

        let out = buf.contents();
        assert!(
            !out.contains(DISCARD_WARNING),
            "explicit without_indexing() must clear the warning, got: {out:?}"
        );
    }

    #[test]
    fn test_derive_index_config_extracts_from_connection_config() {
        use fluree_db_connection::config::{DefaultsConfig, IndexingDefaults};

        let config = ConnectionConfig {
            defaults: Some(DefaultsConfig {
                identity: None,
                indexing: Some(IndexingDefaults {
                    reindex_min_bytes: Some(250_000),
                    reindex_max_bytes: Some(2_500_000),
                    max_old_indexes: None,
                    indexing_enabled: None,
                    track_class_stats: None,
                    gc_min_time_mins: None,
                    gc_hard_max_old_indexes: None,
                }),
            }),
            ..Default::default()
        };

        let idx = derive_index_config(&config);
        assert_eq!(idx.reindex_min_bytes, 250_000);
        assert_eq!(idx.reindex_max_bytes, 2_500_000);
    }

    /// The three retention settings reach the indexer from a JSON-LD
    /// connection config, and an absent ceiling keeps the indexer's default.
    #[cfg(feature = "native")]
    #[test]
    fn connection_config_gc_retention_reaches_the_indexer() {
        use serde_json::{json, Value as JsonValue};

        let parse = |indexing: JsonValue| {
            ConnectionConfig::from_json_ld(&json!({
                "@context": {
                    "@base": "https://ns.flur.ee/config/connection/",
                    "@vocab": "https://ns.flur.ee/system#"
                },
                "@graph": [
                    {"@id": "memory", "@type": "Storage"},
                    {
                        "@id": "connection",
                        "@type": "Connection",
                        "indexStorage": {"@id": "memory"},
                        "defaults": {"indexing": indexing}
                    }
                ]
            }))
            .expect("parse")
        };

        let set = build_indexer_config(&parse(json!({
            "maxOldIndexes": 3,
            "gcMinTimeMins": 60,
            "gcHardMaxOldIndexes": 40
        })));
        assert_eq!(set.gc_max_old_indexes, 3);
        assert_eq!(set.gc_min_time_mins, 60);
        assert_eq!(set.gc_hard_max_old_indexes, Some(40));

        let unset = build_indexer_config(&parse(json!({"gcMinTimeMins": 60})));
        assert_eq!(unset.gc_hard_max_old_indexes, Some(10));
    }

    #[test]
    fn test_derive_index_config_falls_back_to_defaults() {
        let config = ConnectionConfig::default();
        let idx = derive_index_config(&config);
        let expected = server_defaults::default_index_config();
        assert_eq!(idx.reindex_min_bytes, expected.reindex_min_bytes);
        assert_eq!(idx.reindex_max_bytes, expected.reindex_max_bytes);
    }

    // ========================================================================
    // Refresh API tests
    // ========================================================================

    #[tokio::test]
    async fn test_refresh_returns_none_when_no_ns_record() {
        // Build with caching enabled
        let fluree = FlureeBuilder::memory().build_memory();

        // Refresh unknown ledger should return None (not in nameservice)
        let result = fluree
            .refresh("nonexistent:main", RefreshOpts::default())
            .await
            .unwrap();
        assert_eq!(result, None);
    }

    #[tokio::test]
    async fn test_refresh_noop_when_not_cached() {
        use fluree_db_core::{ContentId, ContentKind};

        let fluree = FlureeBuilder::memory().build_memory();
        let cid = ContentId::new(ContentKind::Commit, b"commit-1");

        // Publish a record to nameservice directly (without caching the ledger)
        let publisher = fluree.publisher().unwrap();
        fluree_db_nameservice::testing::create(publisher, "mydb:main")
            .await
            .unwrap();
        publisher
            .publish_commit("mydb:main", 5, &cid)
            .await
            .unwrap();

        // Refresh should return NotLoaded (record exists but not cached)
        let result = fluree
            .refresh("mydb:main", RefreshOpts::default())
            .await
            .unwrap();
        assert_eq!(result.map(|r| r.action), Some(NotifyResult::NotLoaded));
    }

    #[tokio::test]
    async fn test_refresh_noop_when_caching_disabled() {
        // Build WITHOUT caching
        let fluree = FlureeBuilder::memory()
            .without_ledger_caching()
            .build_memory();

        // Refresh should return NotLoaded (caching disabled = no-op)
        let result = fluree
            .refresh("mydb:main", RefreshOpts::default())
            .await
            .unwrap();
        assert_eq!(result.map(|r| r.action), Some(NotifyResult::NotLoaded));
    }

    #[tokio::test]
    async fn test_refresh_with_alias_resolution() {
        use fluree_db_core::{ContentId, ContentKind};

        let fluree = FlureeBuilder::memory().build_memory();
        let cid = ContentId::new(ContentKind::Commit, b"commit-1");

        // Publish with canonical alias
        let publisher = fluree.publisher().unwrap();
        fluree_db_nameservice::testing::create(publisher, "mydb:main")
            .await
            .unwrap();
        publisher
            .publish_commit("mydb:main", 5, &cid)
            .await
            .unwrap();

        // Refresh with short alias should resolve to canonical
        let result = fluree
            .refresh("mydb", RefreshOpts::default())
            .await
            .unwrap();
        // Should return NotLoaded since we haven't cached it
        assert_eq!(result.map(|r| r.action), Some(NotifyResult::NotLoaded));

        // Refresh with full alias should also work
        let result = fluree
            .refresh("mydb:main", RefreshOpts::default())
            .await
            .unwrap();
        assert_eq!(result.map(|r| r.action), Some(NotifyResult::NotLoaded));
    }

    #[tokio::test]
    async fn test_refresh_current_when_up_to_date() {
        let fluree = FlureeBuilder::memory().build_memory();

        // Create a ledger (this publishes to NS and returns state)
        let ledger = fluree.create_ledger("testdb").await.unwrap();
        let initial_t = ledger.t();

        // Cache the ledger by loading it
        let handle = fluree.ledger_cached("testdb:main").await.unwrap();
        let snapshot = handle.snapshot().await;
        assert_eq!(snapshot.t, initial_t);

        // Refresh should return Current (cache matches NS)
        let result = fluree
            .refresh("testdb:main", RefreshOpts::default())
            .await
            .unwrap();
        assert_eq!(result.map(|r| r.action), Some(NotifyResult::Current));

        // Verify cached state is unchanged
        let snapshot_after = handle.snapshot().await;
        assert_eq!(snapshot_after.t, initial_t);
    }

    #[tokio::test]
    async fn test_refresh_after_stage_update() {
        use serde_json::json;

        let fluree = FlureeBuilder::memory().build_memory();

        // Create a ledger (genesis at t=0)
        let _ledger = fluree.create_ledger("txdb").await.unwrap();

        // Cache the ledger (loads from NS at t=0)
        let handle = fluree.ledger_cached("txdb:main").await.unwrap();
        let snapshot_before = handle.snapshot().await;
        assert_eq!(snapshot_before.t, 0);

        // Do a transaction using stage builder (updates cache in place)
        let txn = json!({
            "@context": {"ex": "http://example.org/"},
            "insert": [{"@id": "ex:test", "ex:name": "test"}]
        });
        let _result = fluree.stage(&handle).update(&txn).execute().await.unwrap();

        // The handle should now reflect the new t
        let snapshot_after = handle.snapshot().await;
        assert_eq!(
            snapshot_after.t, 1,
            "Ledger should be at t=1 after transaction"
        );

        // Refresh should return Current (cache is up to date with NS)
        let result = fluree
            .refresh("txdb:main", RefreshOpts::default())
            .await
            .unwrap();
        assert_eq!(result.map(|r| r.action), Some(NotifyResult::Current));
    }

    #[tokio::test]
    async fn test_refresh_with_short_alias_caching() {
        // CRITICAL: Test cache key consistency when using short aliases
        // This verifies that caching via "mydb" and refreshing via "mydb" works
        // (the cache key must be canonical, not the raw input alias)

        let fluree = FlureeBuilder::memory().build_memory();

        // Create ledger
        let _ledger = fluree.create_ledger("shortdb").await.unwrap();

        // Cache via SHORT alias (without :main suffix)
        let handle = fluree.ledger_cached("shortdb").await.unwrap();
        let snapshot = handle.snapshot().await;
        assert_eq!(snapshot.t, 0);

        // Refresh via SHORT alias - should find the cached entry
        // If this returns NotLoaded, there's a cache key mismatch bug
        let result = fluree
            .refresh("shortdb", RefreshOpts::default())
            .await
            .unwrap();
        assert_eq!(
            result.map(|r| r.action),
            Some(NotifyResult::Current),
            "Short alias refresh should find cached entry (not NotLoaded)"
        );

        // Also verify full alias refresh works
        let result_full = fluree
            .refresh("shortdb:main", RefreshOpts::default())
            .await
            .unwrap();
        assert_eq!(
            result_full.map(|r| r.action),
            Some(NotifyResult::Current),
            "Full alias refresh should also find cached entry"
        );
    }

    // ========================================================================
    // AddressIdentifierResolverStorage tests
    // ========================================================================

    #[tokio::test]
    async fn test_resolver_routes_to_identifier_storage() {
        // Create two separate memory storages
        // Note: MemoryStorage uses the address directly as the key
        let default_storage = MemoryStorage::new();
        default_storage
            .write_bytes("fluree:memory://default-key.json", b"default-data")
            .await
            .unwrap();

        let commit_storage = MemoryStorage::new();
        // When routing via identifier, the full address is passed to the storage
        commit_storage
            .write_bytes(
                "fluree:commit-store:memory://mydb/main/commit/abc.fcv2",
                b"commit-data",
            )
            .await
            .unwrap();

        // Build resolver with identifier mapping
        let mut identifier_map = std::collections::HashMap::new();
        identifier_map.insert(
            "commit-store".to_string(),
            Arc::new(commit_storage) as Arc<dyn fluree_db_core::Storage>,
        );

        let resolver = AddressIdentifierResolverStorage::new(
            Arc::new(default_storage) as Arc<dyn fluree_db_core::Storage>,
            identifier_map,
        );

        // Address with identifier should route to mapped storage
        let bytes = resolver
            .read_bytes("fluree:commit-store:memory://mydb/main/commit/abc.fcv2")
            .await
            .unwrap();
        assert_eq!(bytes, b"commit-data");

        // Address without identifier should route to default
        let bytes = resolver
            .read_bytes("fluree:memory://default-key.json")
            .await
            .unwrap();
        assert_eq!(bytes, b"default-data");
    }

    #[tokio::test]
    async fn test_resolver_unknown_identifier_routes_to_default() {
        let default_storage = MemoryStorage::new();
        // Write with the full address that will be used for lookup
        default_storage
            .write_bytes("fluree:unknown-id:memory://fallback.json", b"fallback-data")
            .await
            .unwrap();

        // Empty identifier map - all reads go to default
        let resolver = AddressIdentifierResolverStorage::new(
            Arc::new(default_storage) as Arc<dyn fluree_db_core::Storage>,
            std::collections::HashMap::new(),
        );

        // Unknown identifier falls through to default
        let bytes = resolver
            .read_bytes("fluree:unknown-id:memory://fallback.json")
            .await
            .unwrap();
        assert_eq!(bytes, b"fallback-data");
    }

    #[tokio::test]
    async fn test_resolver_writes_go_to_default() {
        let default_storage = MemoryStorage::new();
        let other_storage = MemoryStorage::new();

        let mut identifier_map = std::collections::HashMap::new();
        identifier_map.insert(
            "other".to_string(),
            Arc::new(other_storage.clone()) as Arc<dyn fluree_db_core::Storage>,
        );

        let resolver = AddressIdentifierResolverStorage::new(
            Arc::new(default_storage.clone()) as Arc<dyn fluree_db_core::Storage>,
            identifier_map,
        );

        // Write with identifier - should go to default (not to "other" storage)
        resolver
            .write_bytes("fluree:other:memory://test.json", b"written-data")
            .await
            .unwrap();

        // Verify it went to default
        let default_exists = default_storage
            .exists("fluree:other:memory://test.json")
            .await
            .unwrap();
        assert!(default_exists, "Write should go to default storage");

        // Verify it did NOT go to other
        let other_exists = other_storage
            .exists("fluree:other:memory://test.json")
            .await
            .unwrap();
        assert!(!other_exists, "Write should NOT go to mapped storage");
    }

    #[tokio::test]
    async fn test_resolver_read_bytes_hint() {
        let default_storage = MemoryStorage::new();
        default_storage
            .write_bytes("fluree:memory://data.json", b"hint-test")
            .await
            .unwrap();

        let resolver = AddressIdentifierResolverStorage::new(
            Arc::new(default_storage) as Arc<dyn fluree_db_core::Storage>,
            std::collections::HashMap::new(),
        );

        // read_bytes_hint should work same as read_bytes
        let bytes = resolver
            .read_bytes_hint(
                "fluree:memory://data.json",
                fluree_db_core::ReadHint::AnyBytes,
            )
            .await
            .unwrap();
        assert_eq!(bytes, b"hint-test");
    }

    #[tokio::test]
    async fn test_resolver_exists() {
        let default_storage = MemoryStorage::new();
        default_storage
            .write_bytes("fluree:memory://exists.json", b"data")
            .await
            .unwrap();

        let mapped_storage = MemoryStorage::new();
        mapped_storage
            .write_bytes("fluree:mapped:memory://mapped.json", b"mapped-data")
            .await
            .unwrap();

        let mut identifier_map = std::collections::HashMap::new();
        identifier_map.insert(
            "mapped".to_string(),
            Arc::new(mapped_storage) as Arc<dyn fluree_db_core::Storage>,
        );

        let resolver = AddressIdentifierResolverStorage::new(
            Arc::new(default_storage) as Arc<dyn fluree_db_core::Storage>,
            identifier_map,
        );

        // Check exists on default storage
        assert!(resolver
            .exists("fluree:memory://exists.json")
            .await
            .unwrap());

        // Check exists on mapped storage
        assert!(resolver
            .exists("fluree:mapped:memory://mapped.json")
            .await
            .unwrap());

        // Check non-existent file
        assert!(!resolver
            .exists("fluree:memory://nonexistent.json")
            .await
            .unwrap());
    }

    #[tokio::test]
    #[cfg(feature = "ipfs")]
    async fn test_build_ipfs_constructs_fluree() {
        // No real Kubo node needed — this only verifies the type plumbing.
        let fluree = FlureeBuilder::memory()
            .build_ipfs("http://127.0.0.1:5001")
            .expect("build_ipfs");
        // Under the disk cache, the backend should be Permanent (IPFS), not Managed.
        assert!(matches!(
            fluree.backend().without_disk_cache(),
            fluree_db_core::StorageBackend::Permanent(_)
        ));
        // Admin storage should be None for IPFS (no raw Storage interface).
        assert!(fluree.admin_storage().is_none());
    }

    #[tokio::test]
    #[cfg(feature = "ipfs")]
    async fn build_ipfs_rejects_an_encryption_key() {
        let err = FlureeBuilder::memory()
            .with_encryption_key([7u8; 32])
            .build_ipfs("http://127.0.0.1:5001")
            .err()
            .expect("a configured key must not be dropped silently");
        assert!(err.to_string().contains("encryption key"), "{err}");
    }
}

#[cfg(all(test, feature = "shacl"))]
mod shacl_tests;

#[cfg(all(test, feature = "shacl"))]
mod shacl_staged_namespace_tests;

#[cfg(all(test, feature = "native"))]
mod storage_lock_tests {
    use super::*;

    fn file(dir: &std::path::Path) -> FlureeBuilder {
        FlureeBuilder::file(dir.to_str().unwrap()).without_indexing()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_file_build_locks_its_root_by_default() {
        let dir = tempfile::tempdir().unwrap();
        let _first = file(dir.path()).build().unwrap();

        let second = file(dir.path()).build();

        assert!(
            matches!(second, Err(ApiError::StorageInUse { .. })),
            "a second instance opened the root"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_unlocked_build_opens_beside_a_holder_and_holds_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let unlocked = file(dir.path()).without_storage_lock().build().unwrap();

        let locked = file(dir.path()).build().expect("nothing held the root");
        let _beside = file(dir.path()).without_storage_lock().build().unwrap();
        drop((unlocked, locked));
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    async fn builds_journaling_under_their_own_wal_take_no_lock() {
        let dir = tempfile::tempdir().unwrap();
        let node = |id: &str| {
            file(dir.path())
                .with_storage_durability(fluree_db_core::Durability::Wal)
                .with_storage_wal_owner(id)
        };
        let _one = node("node-1").build().unwrap();

        let _two = node("node-2").build().expect("a shared payload root");
    }

    /// One blocking thread, held busy, queues the build's WAL replay behind
    /// it; the build is then dropped mid-replay.
    #[test]
    fn a_cancelled_build_keeps_the_root_locked_until_its_replay_ends() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        runtime.block_on(async {
            let (release, wait) = std::sync::mpsc::channel::<()>();
            let busy = tokio::task::spawn_blocking(move || {
                let _ = wait.recv();
            });
            let build = FlureeBuilder::file(dir.path().to_str().unwrap())
                .without_indexing()
                .with_storage_lock()
                .build_async();

            let cancelled = tokio::time::timeout(std::time::Duration::ZERO, build).await;

            assert!(cancelled.is_err(), "the replay was meant to be queued");
            assert!(
                matches!(
                    fluree_db_core::RootLock::acquire(dir.path()),
                    Err(fluree_db_core::RootLockError::Held { .. })
                ),
                "the root was released while its replay was still queued"
            );
            release.send(()).unwrap();
            busy.await.unwrap();
        });
    }
}
