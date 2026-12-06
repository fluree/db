//! Ledger information API
//!
//! This module provides graph-scoped ledger metadata via `build_ledger_info`.
//!
//! ## Response Shape
//!
//! ```json
//! {
//!   "ledger": { "alias", "t", "commit-t", "index-t", "flakes", "size", "named-graphs",
//!               "needs-link-reindex" (only when true) },
//!   "graph": "urn:default",
//!   "stats": { "flakes", "size", "properties": { ... }, "classes": { ... } },
//!   "commit": { ... },
//!   "nameservice": { ... },
//!   "index": { ... }
//! }
//! ```
//!
//! The `stats` block is always scoped to a single graph (default: g_id=0).
//! Use the builder API to select a different graph via name, IRI, or g_id.

use crate::format::iri::IriCompactor;
use async_trait::async_trait;
use fluree_db_binary_index::BinaryIndexStore;
use fluree_db_core::ids::GraphId;
use fluree_db_core::ledger_id::{format_ledger_id, split_ledger_id};
use fluree_db_core::load_commit_by_id;
use fluree_db_core::value_id::ValueTypeTag;
use fluree_db_core::{
    ClassStatEntry, GraphPropertyStatEntry, GraphStatsEntry, IndexSchema, IndexStats,
    LedgerSnapshot, OverlayProvider, RuntimePredicateId, RuntimeSmallDicts, SchemaPredicateInfo,
    Sid, Storage, DEFAULT_GRAPH_IRI,
};
use fluree_db_ledger::LedgerState;
use fluree_db_nameservice::{GraphSourceRecord, GraphSourceType, NsRecord};
use fluree_db_novelty::{
    assemble_fast_stats_with, assemble_full_stats_with, stats_merge_site, NoveltyMerge,
    StatsAssemblyError, StatsLookup,
};
use fluree_db_r2rml::{CompiledR2rmlMapping, ObjectMap, TermType};
use fluree_graph_json_ld::ParsedContext;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value as JsonValue};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use xxhash_rust::xxh3::xxh3_128;

// ============================================================================
// Typed ledger-info response
// ============================================================================
//
// The `/info` (ledger-info) response is assembled by TWO independent builders:
// the native committed-ledger path ([`build_ledger_info_with_options`]) and the
// virtual query-in-place R2RML/Iceberg path ([`build_virtual_ledger_info`]).
// Both now construct the SAME [`LedgerInfo`] type, so the compiler enforces
// native↔virtual parity on the shared `stats`/`classes`/`properties` core — the
// shape that previously drifted silently (a virtual class emitted only `count`
// while a native class emitted `count`+`properties`+`subclass-of`, breaking the
// instance view and the LLM data-model reader with no compile-time signal).
//
// Serde layout preserves the exact on-the-wire bytes of BOTH paths:
//   * `#[serde(skip_serializing_if = "…")]`  → OMIT the key when absent.
//   * a plain `Option<T>` with NO skip        → emit an explicit `null`.
// so null-vs-absent fidelity is exact. `#[serde(default)]` is added to optional
// fields purely so downstream consumers (solo, conformance) can `Deserialize`
// leniently; it never affects serialization. The nested types deliberately do
// NOT derive `Default`, so a builder that omits a shared field (e.g. per-class
// `properties`) fails to compile rather than silently emitting a divergent shape.

/// Typed `/info` (ledger-info) response — see module-level notes.
///
/// Native builders leave `ledger_id`/`t`/`source` unset (the server route stamps
/// `ledger_id`/`t` onto the native response as trailing keys); the virtual
/// builder sets them. `commit` and `nameservice` remain [`JsonValue`] because
/// they are genuinely dynamic JSON-LD documents whose shapes differ between the
/// two paths (native `NsRecord` vs virtual `GraphSourceRecord`; native commit
/// object / `{"error":…}` / `null`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LedgerInfo {
    /// Virtual-only: dataset id echoed at top level. Native omits it here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ledger_id: Option<String>,
    /// Virtual-only top-level version `t` (Iceberg snapshot id; `null` when
    /// unknown). `Some(None)` → `null`; `None` → key omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub t: Option<Option<i64>>,

    /// Ledger-wide metadata (shared).
    pub ledger: Ledger,
    /// Name of the graph the `stats` block is scoped to (shared).
    pub graph: String,
    /// Graph-scoped statistics — holds the drift-prone `classes` core (shared).
    pub stats: Stats,

    /// Commit block. Native: commit JSON-LD object, `null`, or `{"error":…}`;
    /// virtual: always `null`. Kept as [`JsonValue`] (dynamic JSON-LD).
    #[serde(default)]
    pub commit: JsonValue,

    /// Native-only content id of the head commit.
    #[serde(rename = "commitId", default, skip_serializing_if = "Option::is_none")]
    pub commit_id: Option<String>,
    /// Native-only content id of the head index.
    #[serde(rename = "indexId", default, skip_serializing_if = "Option::is_none")]
    pub index_id: Option<String>,

    /// Nameservice JSON-LD (native `NsRecord` view / virtual redacted
    /// `GraphSourceRecord` view). Kept as [`JsonValue`] (dynamic JSON-LD).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nameservice: Option<JsonValue>,

    /// Native-only index pointer block.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index: Option<Index>,

    /// Virtual-only source metadata (identifying only — NEVER credentials).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<Source>,

    /// Native-only: degenerate state in the ledger's config graph (see
    /// [`crate::config_resolver::diagnose`]). Omitted when there is none.
    #[serde(
        rename = "configDiagnostics",
        default,
        skip_serializing_if = "Vec::is_empty"
    )]
    pub config_diagnostics: Vec<crate::config_resolver::ConfigDiagnostic>,

    /// Native-only: the ledger's data model (`f:dataModel`).
    #[serde(rename = "dataModel", default, skip_serializing_if = "Option::is_none")]
    pub data_model: Option<DataModelInfo>,
}

/// A ledger's data model, as ledger info reports it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DataModelInfo {
    /// How the ledger stores lists, `compact` or `rdf` (`f:listStorage`), or
    /// `unknown` for a data model this release does not know.
    #[serde(rename = "listStorage")]
    pub list_storage: String,
}

impl LedgerInfo {
    /// Serialize to a [`JsonValue`] for the `JsonValue`-returning API boundary
    /// (server routes, cache, MCP markdown). Infallible: every field is a
    /// String-keyed, JSON-representable value.
    pub fn into_json(self) -> JsonValue {
        serde_json::to_value(self).expect("LedgerInfo is always JSON-serializable")
    }
}

/// Ledger-wide metadata block (`ledger`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Ledger {
    /// Ledger id / graph-source id.
    pub alias: String,
    /// Version `t`. Native: commit `t`; virtual: Iceberg snapshot id (`null`
    /// when unknown).
    #[serde(default)]
    pub t: Option<i64>,
    /// Commit `t`. `null` for virtual datasets (no commit chain).
    #[serde(rename = "commit-t", default)]
    pub commit_t: Option<i64>,
    /// Index `t`. `null` for virtual datasets (no index chain).
    #[serde(rename = "index-t", default)]
    pub index_t: Option<i64>,
    /// Total flakes (native) / total subject rows (virtual; `null` when
    /// unknown).
    #[serde(default)]
    pub flakes: Option<i64>,
    /// Byte size (native) / `0` (virtual).
    pub size: u64,
    /// Registered named graphs (always includes `urn:default`).
    #[serde(rename = "named-graphs")]
    pub named_graphs: Vec<NamedGraph>,
    /// The index predates RDF 1.2 triple-term links: the ledger's
    /// annotations read only after a full reindex. Omitted when false.
    #[serde(
        rename = "needs-link-reindex",
        default,
        skip_serializing_if = "std::ops::Not::not"
    )]
    pub needs_link_reindex: bool,
}

/// One entry in `ledger.named-graphs`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NamedGraph {
    /// Full graph IRI (usable in FROM / FROM NAMED).
    pub iri: String,
    /// Numeric graph id (`0` = default).
    #[serde(rename = "g-id")]
    pub g_id: GraphId,
    /// Flakes (native) / subject rows (virtual; `null` when unknown).
    #[serde(default)]
    pub flakes: Option<i64>,
    /// Byte size (native) / `0` (virtual).
    pub size: u64,
    /// Where the current index holds the graph's rows. Omitted while the
    /// index holds none of them yet, and for virtual datasets.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement: Option<IndexedPlacement>,
}

/// Where an index holds a named graph's rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum IndexedPlacement {
    /// In the pooled tree, with other small named graphs.
    Pooled,
    /// In trees of its own.
    Dedicated,
}

fn indexed_placement(store: Option<&BinaryIndexStore>, g_id: GraphId) -> Option<IndexedPlacement> {
    use fluree_db_binary_index::RunSortOrder;
    let store = store?;
    if store.is_pooled(g_id) {
        return Some(IndexedPlacement::Pooled);
    }
    [
        RunSortOrder::Spot,
        RunSortOrder::Psot,
        RunSortOrder::Post,
        RunSortOrder::Opst,
    ]
    .into_iter()
    .any(|order| store.dedicated_branch(g_id, order).is_some())
    .then_some(IndexedPlacement::Dedicated)
}

/// Graph-scoped statistics block (`stats`).
///
/// `classes` — and its nested per-class `properties` — is the shape native and
/// virtual builders MUST agree on.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Stats {
    /// Graph-scoped flakes (native) / total rows (virtual; `null` when unknown).
    #[serde(default)]
    pub flakes: Option<i64>,
    /// Byte size (native) / `0` (virtual).
    pub size: u64,
    /// Flat, graph/dataset-wide property stats keyed by (compacted) IRI.
    #[serde(default)]
    pub properties: BTreeMap<String, PropertyStat>,
    /// Per-class stats keyed by (compacted) class IRI.
    #[serde(default)]
    pub classes: BTreeMap<String, ClassInfo>,
}

/// Flat per-property stats (value of a `stats.properties` entry).
///
/// Native fills the rich fields (`last-modified-t`, estimates, `sub-property-of`)
/// as requested by options; virtual fills only `count` + `datatypes`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PropertyStat {
    /// Flake/row count. `null` when unknown (virtual dataset, no scan).
    #[serde(default)]
    pub count: Option<i64>,
    /// An upper bound on the true count, given when `count` is `null` because
    /// it cannot be known from metadata but a bound can (a virtual source's
    /// triples map that keeps only some of its table's rows contributes its
    /// table's row count). The true count is at most this. Omitted otherwise.
    #[serde(
        rename = "count-upper-bound",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub count_upper_bound: Option<i64>,
    /// Native-only: most recent modifying `t`. Omitted for virtual datasets.
    #[serde(
        rename = "last-modified-t",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub last_modified_t: Option<i64>,
    /// Per-datatype counts (`null` value = unknown). Native emits this only when
    /// datatype detail is requested; virtual always emits it. `None` omits it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub datatypes: Option<BTreeMap<String, Option<i64>>>,
    /// Native-only index-derived estimate (present only when requested).
    #[serde(
        rename = "ndv-values",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub ndv_values: Option<u64>,
    /// Native-only index-derived estimate (present only when requested).
    #[serde(
        rename = "ndv-subjects",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub ndv_subjects: Option<u64>,
    /// Native-only index-derived estimate (present only when requested).
    #[serde(
        rename = "selectivity-value",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub selectivity_value: Option<u64>,
    /// Native-only index-derived estimate (present only when requested).
    #[serde(
        rename = "selectivity-subject",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub selectivity_subject: Option<u64>,
    /// Native-only schema hierarchy parents. Omitted when empty.
    #[serde(
        rename = "sub-property-of",
        default,
        skip_serializing_if = "Vec::is_empty"
    )]
    pub sub_property_of: Vec<String>,
}

/// Per-class stats (value of a `stats.classes` entry).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClassInfo {
    /// Instance/row count. `null` when unknown (virtual dataset, no scan).
    #[serde(default)]
    pub count: Option<i64>,
    /// An upper bound on the true count, given when `count` is `null` because
    /// it cannot be known from metadata but a bound can; see
    /// [`PropertyStat::count_upper_bound`]. The true count is at most this.
    /// Omitted otherwise.
    #[serde(
        rename = "count-upper-bound",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub count_upper_bound: Option<i64>,
    /// Native-only schema hierarchy parents. Omitted when empty.
    #[serde(rename = "subclass-of", default, skip_serializing_if = "Vec::is_empty")]
    pub subclass_of: Vec<String>,
    /// Per-class property membership — the map the instance view + data-model /
    /// LLM reader consume. BOTH builders MUST populate it; there is no `Default`,
    /// so omitting it is a compile error (the whole point of this shared type).
    #[serde(default)]
    pub properties: BTreeMap<String, PropertyInfo>,
    /// Native-only ordered list of this class's property IRIs. Virtual omits it
    /// (`None`); native always emits it (possibly empty).
    #[serde(
        rename = "property-list",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub property_list: Option<Vec<String>>,
}

/// Per-(class, property) usage detail (value of a `stats.classes[c].properties`
/// entry) — the exact shape native↔virtual previously disagreed on.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PropertyInfo {
    /// Per-datatype counts (`null` value = unknown, virtual no-scan).
    #[serde(default)]
    pub types: BTreeMap<String, Option<i64>>,
    /// Per-language-tag counts (empty for virtual R2RML datasets).
    #[serde(default)]
    pub langs: BTreeMap<String, i64>,
    /// Per-target-class reference counts. `null` when the count cannot be
    /// known exactly (a virtual dataset's reference, whose child keys may
    /// match no parent row); see [`Self::ref_classes_upper_bound`].
    #[serde(rename = "ref-classes", default)]
    pub ref_classes: BTreeMap<String, Option<i64>>,
    /// An upper bound on each `null` entry of [`Self::ref_classes`] that has
    /// one (a virtual reference whose parent key matches at most one parent
    /// subject is bounded by the child's rows). Omitted when empty.
    #[serde(
        rename = "ref-classes-upper-bound",
        default,
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub ref_classes_upper_bound: BTreeMap<String, i64>,
}

/// Native-only index pointer block (`index`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Index {
    /// Indexed `t`.
    pub t: i64,
    /// Content id of the index root, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
}

/// Virtual-only source metadata block (`source`). Identifying only — the auth /
/// credentials used to read metadata NEVER land here.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Source {
    /// Always `true` — marks a query-in-place (virtual) dataset.
    #[serde(rename = "virtual")]
    pub is_virtual: bool,
    /// Source type label (`"Iceberg"` / `"R2RML"`).
    #[serde(rename = "type")]
    pub source_type: String,
    /// Distinct logical tables referenced by the mapping/config.
    pub tables: Vec<String>,
    /// Current Iceberg snapshot id (the virtual dataset "version"); `null` when
    /// unknown.
    #[serde(default)]
    pub snapshot: Option<i64>,
    /// Catalog descriptor (REST or Direct-mode). Omitted when neither is known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catalog: Option<Catalog>,
    /// Per-table row counts: the Iceberg snapshot summary's `total-records`, or,
    /// when the summary has none (BigQuery writes only `operation`), the sum of
    /// the snapshot manifest list's `added_rows_count + existing_rows_count` over
    /// its data manifests. A table whose count is unknown is absent. Authoritative
    /// for append-only / copy-on-write tables; for any table listed in
    /// [`Self::mor_approximate_tables`] the count is an **upper bound** (it sums live
    /// data-file records without subtracting merge-on-read position/equality deletes,
    /// which Fluree recognizes but does not yet apply — F-AUD-1).
    #[serde(rename = "table-row-counts", default)]
    pub table_row_counts: BTreeMap<String, i64>,
    /// Tables whose [`Self::table_row_counts`] entry is an **approximate upper bound**
    /// because the current Iceberg snapshot carries merge-on-read delete files
    /// (`total-delete-files`/`-position-deletes`/`-equality-deletes` > 0, or, for a
    /// count read from the manifest list, a delete manifest in it). Empty (and
    /// omitted) for the common append-only case. Consumers that ignore unknown keys
    /// (the `/data-model` + MCP readers, all null-safe) are unaffected.
    #[serde(
        rename = "mor-approximate-tables",
        default,
        skip_serializing_if = "Vec::is_empty"
    )]
    pub mor_approximate_tables: Vec<String>,
    /// Model ledger governing this source's view policies and class hierarchy
    /// (registered with `--model`). Omitted when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// The source's `default-allow` for governed requests that match no policy.
    /// Omitted when unset (fail-closed).
    #[serde(
        rename = "default-allow",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub default_allow: Option<bool>,
}

/// Source catalog descriptor. `type`/`warehouse` emit explicit `null` (not
/// omitted) to match the historic REST shape.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Catalog {
    /// REST catalog (Polaris / generic REST).
    Rest {
        /// Catalog type identifier (e.g. `"rest"`, `"polaris"`); `null` when
        /// unknown.
        #[serde(rename = "type", default)]
        catalog_type: Option<String>,
        /// Catalog base URI.
        uri: String,
        /// Optional warehouse identifier; `null` when unset.
        #[serde(default)]
        warehouse: Option<String>,
    },
    /// Direct-mode (S3 table location) catalog.
    Direct {
        /// S3 table location.
        table_location: String,
    },
}

/// Which graph to scope the stats section to.
#[derive(Debug, Clone, Default)]
pub enum GraphSelector {
    /// Default graph (g_id = 0).
    #[default]
    Default,
    /// Select by numeric graph ID.
    ById(GraphId),
    /// Select by graph IRI (resolved via the binary index store).
    ByIri(String),
    /// Select by well-known name ("default", "txn-meta", or "config").
    ByName(String),
}

/// Options controlling `ledger-info` stats detail and freshness.
///
/// Defaults return the full novelty-aware ledger view. Callers can opt into
/// lighter/index-derived payloads explicitly when they want cheaper planner-style
/// metadata instead of the full public ledger-info view.
#[derive(Debug, Clone)]
pub struct LedgerInfoOptions {
    /// When true, include full novelty-aware property/class detail assembly
    /// (including lookup-backed class/ref enrichment).
    ///
    /// When false, `ledger-info` uses the lighter fast novelty-aware merge that
    /// keeps counts current but skips lookup-backed enrichment.
    pub realtime_property_details: bool,

    /// When true, include `datatypes` under `stats.properties[*]`.
    pub include_property_datatypes: bool,

    /// When true, include index-derived NDV/selectivity estimates under
    /// `stats.properties[*]`.
    ///
    /// These values are only as current as the last index refresh, so they are
    /// omitted from the default ledger-info payload to keep the default response
    /// fully current with respect to novelty-aware stats.
    pub include_property_estimates: bool,

    /// Which graph to scope the stats section to.
    pub graph: GraphSelector,
}

impl Default for LedgerInfoOptions {
    fn default() -> Self {
        Self {
            realtime_property_details: true,
            include_property_datatypes: true,
            include_property_estimates: false,
            graph: GraphSelector::Default,
        }
    }
}

/// Schema index for fast SID -> hierarchy lookup
type SchemaIndex<'a> = HashMap<Sid, &'a SchemaPredicateInfo>;

/// Build a schema index for fast hierarchy lookups
fn build_schema_index(schema: &IndexSchema) -> SchemaIndex<'_> {
    schema
        .pred
        .vals
        .iter()
        .map(|info| (info.id.clone(), info))
        .collect()
}

/// Error type for ledger info operations
#[derive(Debug, thiserror::Error)]
pub enum LedgerInfoError {
    #[error("No commit ID available")]
    NoCommitId,

    #[error("Failed to load commit: {0}")]
    CommitLoad(String),

    #[error("Storage error: {0}")]
    Storage(String),

    #[error("Unknown namespace code: {0}")]
    UnknownNamespace(u16),

    #[error("Class lookup failed: {0}")]
    ClassLookup(String),

    #[error("Unknown graph: {0}")]
    UnknownGraph(String),
}

/// Result type for ledger info operations
pub type Result<T> = std::result::Result<T, LedgerInfoError>;

struct LedgerInfoStatsLookup<'a> {
    store: Option<&'a BinaryIndexStore>,
    runtime_small_dicts: Option<&'a RuntimeSmallDicts>,
}

#[async_trait]
impl StatsLookup for LedgerInfoStatsLookup<'_> {
    fn runtime_small_dicts(&self) -> Option<&RuntimeSmallDicts> {
        self.runtime_small_dicts
    }

    fn persisted_predicate_id_for_sid(&self, sid: &Sid) -> Option<RuntimePredicateId> {
        self.store
            .and_then(|store| store.sid_to_p_id(sid).map(RuntimePredicateId::from_u32))
    }

    async fn lookup_subject_classes(
        &self,
        snapshot: &LedgerSnapshot,
        overlay: &dyn OverlayProvider,
        to_t: i64,
        g_id: GraphId,
        subjects: &[Sid],
    ) -> std::result::Result<HashMap<Sid, Vec<Sid>>, StatsAssemblyError> {
        let mut db = fluree_db_core::GraphDbRef::new(snapshot, g_id, overlay, to_t);
        if let Some(runtime_small_dicts) = self.runtime_small_dicts {
            db = db.with_runtime_small_dicts(runtime_small_dicts);
        }
        fluree_db_policy::lookup_subject_classes(subjects, db)
            .await
            .map_err(|e| StatsAssemblyError::Message(e.to_string()))
    }
}

/// Build comprehensive ledger metadata.
///
/// Returns JSON containing:
/// - `ledger`: ledger-wide metadata
/// - `graph`: name of the graph being reported
/// - `stats`: graph-scoped statistics with decoded IRIs
/// - `commit`: Commit info in JSON-LD format
/// - `nameservice`: NsRecord in JSON-LD format
/// - `index`: Index metadata (if available)
pub async fn build_ledger_info<S: Storage + Clone>(
    ledger: &LedgerState,
    storage: &S,
    context: Option<&JsonValue>,
) -> Result<JsonValue> {
    build_ledger_info_with_options(ledger, storage, context, LedgerInfoOptions::default()).await
}

/// Build comprehensive ledger metadata, with optional extra/real-time stats.
pub async fn build_ledger_info_with_options<S: Storage + Clone>(
    ledger: &LedgerState,
    storage: &S,
    context: Option<&JsonValue>,
    options: LedgerInfoOptions,
) -> Result<JsonValue> {
    // Build the IRI compactor for stats decoding
    let parsed_context = context
        .map(|c| ParsedContext::parse(None, c).unwrap_or_default())
        .unwrap_or_default();
    let compactor = IriCompactor::new(ledger.snapshot.shared_namespaces(), &parsed_context);

    // Build schema index for hierarchy lookups
    let schema_index = ledger
        .snapshot
        .schema
        .as_ref()
        .map(build_schema_index)
        .unwrap_or_default();

    // Try to get the BinaryIndexStore for IRI resolution
    let binary_store: Option<Arc<BinaryIndexStore>> = ledger
        .binary_store
        .as_ref()
        .and_then(|te| Arc::clone(&te.0).downcast::<BinaryIndexStore>().ok());

    // Resolve graph selector to g_id
    let g_id = resolve_graph_selector(
        &options.graph,
        &ledger.snapshot.ledger_id,
        binary_store.as_deref(),
    )?;

    // Determine graph display name
    let graph_name = graph_display_name(g_id, binary_store.as_deref());

    let mut indexed = ledger.snapshot.stats.clone().unwrap_or_default();
    // A graph's class table the index keeps in its statistics store: read
    // it, so the merge below has the base to file novelty onto.
    if let Some(store) = binary_store
        .as_deref()
        .filter(|_| indexed.class_placement.detail_in_store())
    {
        match store
            .load_class_tables(&[g_id], ledger.snapshot.stats_predicate_keys(), None)
            .await
        {
            Ok(()) => {
                if let Some(classes) =
                    store.class_table(g_id, ledger.snapshot.stats_predicate_keys())
                {
                    Arc::make_mut(&mut indexed).put_graph_classes(g_id, classes);
                }
            }
            Err(e) => tracing::warn!(g_id, error = %e, "class table unreadable; left unknown"),
        }
    }
    let stats_lookup = LedgerInfoStatsLookup {
        store: binary_store.as_deref(),
        runtime_small_dicts: Some(&ledger.runtime_small_dicts),
    };
    // `NoveltyMerge::Reconciled`: these counts are rendered to users (`fluree
    // info`, the ledger-info route), so a novelty assertion that restates a
    // fact already in the base index must not be charged again (#1391). One
    // bounded base probe per `(graph, subject, predicate)` novelty touched;
    // this is a per-request metadata call, not a query hot path.
    let mut stats: Arc<IndexStats> =
        match (options.realtime_property_details, ledger.novelty.is_empty()) {
            (_, true) => Arc::clone(&indexed),
            (true, false) => Arc::new(
                assemble_full_stats_with(
                    &indexed,
                    &ledger.snapshot,
                    ledger.novelty.as_ref(),
                    ledger.novelty.as_ref(),
                    ledger.t(),
                    &stats_lookup,
                    NoveltyMerge::Reconciled {
                        site: stats_merge_site::LEDGER_INFO_FULL,
                    },
                )
                .await
                .map_err(|e| LedgerInfoError::ClassLookup(e.to_string()))?,
            ),
            _ => Arc::new(assemble_fast_stats_with(
                &indexed,
                &ledger.snapshot,
                ledger.novelty.as_ref(),
                ledger.t(),
                Some(&stats_lookup as &dyn StatsLookup),
                NoveltyMerge::Reconciled {
                    site: stats_merge_site::LEDGER_INFO_FAST,
                },
            )),
        };

    // Pre-index fallback: if no graph stats from index, try loading the pre-index manifest
    if stats.graphs.is_none() && !stats.graphs_unfilled() {
        let namespace = ledger.storage_namespace();
        let manifest_addr_primary = format!(
            "fluree:file://{}/stats/pre-index-stats.json",
            namespace.branch_prefix()
        );
        if let Ok(bytes) = storage.read_bytes(&manifest_addr_primary).await {
            match parse_pre_index_manifest(&bytes) {
                Ok(graphs) => {
                    tracing::debug!(graphs = graphs.len(), "loaded pre-index stats manifest");
                    Arc::make_mut(&mut stats).graphs = Some(graphs);
                }
                Err(e) => {
                    tracing::warn!("failed to parse pre-index stats manifest: {}", e);
                }
            }
        }
    }

    // Build the typed response. BOTH the native path (here) and the virtual
    // path ([`build_virtual_ledger_info`]) construct the shared `LedgerInfo`, so
    // the compiler enforces stats/classes/properties parity. The native path
    // leaves the virtual-only fields (`ledger_id`/`t`/`source`) unset — the
    // server route stamps `ledger_id`/`t` on as trailing keys.

    // 1. Ledger block (ledger-wide metadata).
    let ledger_block = build_ledger_block(ledger, &stats, binary_store.as_deref());

    // 2 + 3. Graph name + graph-scoped stats section.
    let stats_block = build_graph_scoped_stats(
        g_id,
        &stats,
        &compactor,
        &schema_index,
        binary_store.as_deref(),
        Some(&ledger.runtime_small_dicts),
        options.include_property_datatypes,
        options.include_property_estimates,
    )?;

    // 4. Commit section (ALWAYS include, even if None). Dynamic JSON-LD document
    // (or `{"error":…}` on load failure), so kept as `JsonValue`.
    let commit = if let Some(head_cid) = &ledger.head_commit_id {
        match build_commit_jsonld(
            storage,
            head_cid,
            &ledger.snapshot.ledger_id,
            &ledger.storage_namespace(),
        )
        .await
        {
            Ok(commit_json) => commit_json,
            Err(e) => json!({ "error": format!("{}", e) }),
        }
    } else {
        JsonValue::Null
    };

    // Content identifiers when available.
    let commit_id = ledger.head_commit_id.as_ref().map(ToString::to_string);
    let index_id = ledger.head_index_id.as_ref().map(ToString::to_string);

    // 5. Nameservice section (dynamic JSON-LD, kept as `JsonValue`).
    let nameservice = ledger.ns_record.as_ref().map(ns_record_to_jsonld);

    // 6. Index section (if available). `id` prefers the live head index id and
    // falls back to the nameservice record's.
    let index = ledger.ns_record.as_ref().and_then(|ns_record| {
        if ns_record.index_head_id.is_some() || ns_record.index_t > 0 {
            let id = ledger
                .head_index_id
                .as_ref()
                .or(ns_record.index_head_id.as_ref())
                .map(ToString::to_string);
            Some(Index {
                t: ns_record.index_t,
                id,
            })
        } else {
            None
        }
    });

    // 7. Config diagnostics: degenerate config-graph state, omitted when clean.
    // Informational: a failure to compute them is logged, not surfaced.
    let config_diagnostics = match crate::config_resolver::diagnose(
        &ledger.snapshot,
        ledger.novelty.as_ref(),
        ledger.t(),
    )
    .await
    {
        Ok(diagnostics) => diagnostics,
        Err(e) => {
            tracing::warn!(error = %e, "ledger config diagnostics unavailable");
            Vec::new()
        }
    };

    // 8. List storage, fixed when the ledger was created.
    let list_storage = match crate::config_resolver::resolve_data_model(
        &ledger.snapshot,
        ledger.novelty.as_ref(),
        ledger.t(),
    )
    .await
    {
        Ok(model) => Some(
            match model.map_or(Ok(crate::ListStorage::Compact), |m| {
                m.list_storage().map_err(|_| ())
            }) {
                Ok(crate::ListStorage::Compact) => "compact",
                Ok(crate::ListStorage::Rdf) => "rdf",
                Err(()) => "unknown",
            }
            .to_string(),
        ),
        Err(e) => {
            tracing::warn!(error = %e, "ledger list storage unavailable");
            None
        }
    };

    Ok(LedgerInfo {
        ledger_id: None,
        t: None,
        ledger: ledger_block,
        graph: graph_name,
        stats: stats_block,
        commit,
        commit_id,
        index_id,
        nameservice,
        index,
        source: None,
        config_diagnostics,
        data_model: list_storage.map(|list_storage| DataModelInfo { list_storage }),
    }
    .into_json())
}

// ============================================================================
// Graph selector resolution
// ============================================================================

/// Resolve a `GraphSelector` to a numeric `g_id`.
/// Resolve a [`GraphSelector`] to a concrete `g_id` within `ledger_id`.
///
/// The well-known names `"txn-meta"` / `"config"` and the reserved IRIs
/// `urn:fluree:{ledger_id}#txn-meta` / `#config` resolve to their fixed slots
/// without a binary store, so `ledger-info` works pre-index.
///
/// The reserved IRIs are matched EXACTLY against
/// [`txn_meta_graph_iri`]/[`config_graph_iri`] for this ledger. They were
/// previously matched by `ends_with`, so any user graph whose IRI happened to
/// end in `#config` — or another ledger's config IRI — resolved to this
/// ledger's g_id 2 and reported governance stats in place of its own.
pub(crate) fn resolve_graph_selector(
    selector: &GraphSelector,
    ledger_id: &str,
    store: Option<&BinaryIndexStore>,
) -> Result<GraphId> {
    match selector {
        GraphSelector::Default => Ok(0),
        GraphSelector::ById(g_id) => Ok(*g_id),
        GraphSelector::ByName(name) => match fluree_db_core::GraphSel::keyword(name)
            .and_then(|keyword| keyword.reserved_g_id())
        {
            Some(g_id) => Ok(g_id),
            None => {
                let other = name.as_str();
                // Try as IRI
                if let Some(store) = store {
                    store
                        .assigned_graph_id(other)
                        .ok_or_else(|| LedgerInfoError::UnknownGraph(other.to_string()))
                } else {
                    Err(LedgerInfoError::UnknownGraph(format!(
                        "no binary index store available to resolve graph name '{other}'"
                    )))
                }
            }
        },
        GraphSelector::ByIri(iri) => {
            if iri == DEFAULT_GRAPH_IRI {
                return Ok(0);
            }
            // Recognize this ledger's reserved system graph IRIs so resolution
            // works even without a binary store (e.g. pre-index). Exact match,
            // not a suffix: a user graph may legitimately be named
            // `http://example.org/x#config`, and it is its own graph.
            if *iri == fluree_db_core::txn_meta_graph_iri(ledger_id) {
                return Ok(1);
            }
            if *iri == fluree_db_core::config_graph_iri(ledger_id) {
                return Ok(2);
            }
            if let Some(store) = store {
                store
                    .assigned_graph_id(iri)
                    .ok_or_else(|| LedgerInfoError::UnknownGraph(iri.clone()))
            } else {
                Err(LedgerInfoError::UnknownGraph(format!(
                    "no binary index store available to resolve graph IRI '{iri}'"
                )))
            }
        }
    }
}

/// Determine the display name for a graph ID.
fn graph_display_name(g_id: GraphId, store: Option<&BinaryIndexStore>) -> String {
    if g_id == 0 {
        return DEFAULT_GRAPH_IRI.to_string();
    }
    if let Some(store) = store {
        if let Some(iri) = store.graph_iri_for_id(g_id) {
            return iri.to_string();
        }
    }
    format!("g:{g_id}")
}

// ============================================================================
// Response builders
// ============================================================================

/// Build the `ledger` block with ledger-wide metadata.
fn build_ledger_block(
    ledger: &LedgerState,
    stats: &IndexStats,
    store: Option<&BinaryIndexStore>,
) -> Ledger {
    let graph_sizes = stats.graphs.as_deref().unwrap_or_default();
    let graph_totals = |g_id: GraphId| -> (u64, u64) {
        graph_sizes
            .iter()
            .find(|g| g.g_id == g_id)
            .map(|g| (g.flakes, g.size))
            .unwrap_or((0, 0))
    };

    // Build the `named-graphs` list from the **live** `GraphRegistry` on the
    // snapshot, not from the binary index store. The registry is updated at
    // commit-apply time, so it includes graphs registered since the last
    // index build (and stays correct for ledgers with no index at all).
    // `flakes` / `size` still come from `IndexStats.graphs` when available
    // and fall back to `0` when no per-graph stats are present.
    //
    // The `"iri"` value is the full graph IRI, usable directly in
    // FROM / FROM NAMED clauses.
    let mut named_graphs = Vec::new();
    // Always include the default graph (g_id=0). The registry does not
    // store an IRI for it, so we synthesize `urn:default` here.
    let (default_flakes, default_size) = graph_totals(0);
    named_graphs.push(NamedGraph {
        iri: DEFAULT_GRAPH_IRI.to_string(),
        g_id: 0,
        flakes: Some(default_flakes as i64),
        size: default_size,
        placement: indexed_placement(store, 0),
    });
    // Then every registered graph (txn-meta at g_id=1, config at g_id=2,
    // user-defined at g_id>=3) but a dropped one, which does not exist until
    // written again. Ordered by g_id, so the response is deterministic.
    for (g_id, iri) in ledger
        .snapshot
        .graph_registry
        .iter_visible_entries(ledger.t())
    {
        let (flakes, size) = graph_totals(g_id);
        named_graphs.push(NamedGraph {
            iri: iri.to_string(),
            g_id,
            flakes: Some(flakes as i64),
            size,
            placement: indexed_placement(store, g_id),
        });
    }

    Ledger {
        alias: ledger.snapshot.ledger_id.clone().to_string(),
        t: Some(ledger.t()),
        // The record saved at load time can lag cached commits or index installs.
        // Describe the state serving this request, not that saved record.
        commit_t: Some(ledger.t()),
        index_t: Some(ledger.index_t()),
        flakes: Some(stats.flakes as i64),
        size: stats.size,
        named_graphs,
        needs_link_reindex: ledger.snapshot.needs_link_reindex,
    }
}

/// Build the graph-scoped `stats` section.
///
/// Extracts the `GraphStatsEntry` for the requested `g_id` and renders
/// its properties and classes with IRI compaction.
///
/// All graphs (including default g_id=0) use their `GraphStatsEntry` for
/// graph-scoped properties and classes.
#[allow(clippy::too_many_arguments)]
fn build_graph_scoped_stats(
    g_id: GraphId,
    stats: &IndexStats,
    compactor: &IriCompactor,
    schema_index: &SchemaIndex,
    store: Option<&BinaryIndexStore>,
    runtime_small_dicts: Option<&RuntimeSmallDicts>,
    include_property_datatypes: bool,
    include_property_estimates: bool,
) -> Result<Stats> {
    // Find the GraphStatsEntry for the requested g_id (works for all graphs including default).
    let graph_entry = stats
        .graphs
        .as_ref()
        .and_then(|gs| gs.iter().find(|g| g.g_id == g_id));

    let (graph_flakes, graph_size) = graph_entry.map(|g| (g.flakes, g.size)).unwrap_or((0, 0));

    // Properties: always from graph-scoped GraphStatsEntry.
    let properties = if let Some(entry) = graph_entry {
        decode_graph_property_stats(
            &entry.properties,
            compactor,
            schema_index,
            store,
            runtime_small_dicts,
            include_property_datatypes,
            include_property_estimates,
        )?
    } else {
        BTreeMap::new()
    };

    // Classes: always from graph-scoped GraphStatsEntry.
    let classes = if let Some(entry) = graph_entry {
        decode_class_stats(
            entry.classes.as_deref().map(Vec::as_slice),
            compactor,
            schema_index,
        )?
    } else {
        BTreeMap::new()
    };

    Ok(Stats {
        flakes: Some(graph_flakes as i64),
        size: graph_size,
        properties,
        classes,
    })
}

// ============================================================================
// Commit / Nameservice JSON-LD helpers
// ============================================================================

/// Build commit JSON-LD block.
async fn build_commit_jsonld<S: Storage + Clone>(
    storage: &S,
    head_id: &fluree_db_core::ContentId,
    alias: &str,
    namespace: &fluree_db_core::StorageNamespace,
) -> Result<JsonValue> {
    let store = fluree_db_core::content_store_for(storage.clone(), namespace);
    let commit = load_commit_by_id(&store, head_id)
        .await
        .map_err(|e| LedgerInfoError::CommitLoad(e.to_string()))?;

    let mut obj = json!({
        "@context": "https://ns.flur.ee/db/v1",
        "type": ["Commit"],
        "id": head_id.to_string(),
        "ledger_id": alias,
    });

    if let Some(id) = &commit.id {
        obj["id"] = json!(id.to_string());
    }

    if let Some(time) = &commit.time {
        obj["time"] = json!(time);
    }

    if !commit.parents.is_empty() {
        let parents: Vec<_> = commit
            .parents
            .iter()
            .map(|r| {
                json!({
                    "type": ["Commit"],
                    "id": r.to_string(),
                })
            })
            .collect();
        obj["parents"] = json!(parents);
    }

    obj["data"] = json!({
        "type": ["DB"],
        "t": commit.t,
    });

    obj["ns"] = json!([{"id": alias}]);

    Ok(obj)
}

/// Convert NsRecord to JSON-LD format for nameservice queries.
pub fn ns_record_to_jsonld(record: &NsRecord) -> JsonValue {
    let ledger_name = split_ledger_id(&record.ledger_id)
        .map(|(ledger, _branch)| ledger)
        .unwrap_or_else(|_| record.name.clone());

    // Use f: prefix so the @id resolves through the @context below, avoiding
    // bare "name:branch" strings that look like unresolved compact IRIs.
    let canonical_id = format!("f:{}", format_ledger_id(&ledger_name, &record.branch));

    let status = if record.retracted {
        "retracted"
    } else {
        "ready"
    };

    let mut obj = json!({
        "@context": { "f": "https://ns.flur.ee/db#" },
        "@id": &canonical_id,
        "@type": ["f:LedgerSource"],
        "f:ledger": { "@id": &ledger_name },
        "f:branch": &record.branch,
        "f:t": record.commit_t,
        "f:status": status,
    });

    if let Some(ref cid) = record.commit_head_id {
        let mut commit_obj = serde_json::Map::new();
        commit_obj.insert("@id".to_string(), json!(cid.to_string()));
        obj["f:ledgerCommit"] = JsonValue::Object(commit_obj);
    }
    if let Some(ref cid) = record.index_head_id {
        let mut index_obj = serde_json::Map::new();
        index_obj.insert("@id".to_string(), json!(cid.to_string()));
        index_obj.insert("f:t".to_string(), json!(record.index_t));
        obj["f:ledgerIndex"] = JsonValue::Object(index_obj);
    }
    if let Some(ref ctx_cid) = record.default_context {
        obj["f:defaultContextCid"] = json!(ctx_cid.to_string());
    }

    obj
}

/// Convert GraphSourceRecord to JSON-LD format for nameservice queries.
pub fn gs_record_to_jsonld(record: &GraphSourceRecord) -> JsonValue {
    let canonical_id = format!("f:{}", format_ledger_id(&record.name, &record.branch));

    let status = if record.retracted {
        "retracted"
    } else {
        "ready"
    };

    let kind_type_str = match record.source_type.kind() {
        fluree_db_nameservice::GraphSourceKind::Index => "f:IndexSource",
        fluree_db_nameservice::GraphSourceKind::Mapped => "f:MappedSource",
        fluree_db_nameservice::GraphSourceKind::Ledger => "f:LedgerSource",
    };

    // Redact any auth/credential leaves before exposing the config verbatim.
    // A graph-source config may carry a resolved OAuth2 client secret / bearer
    // token (an env-var reference is safe, but a literal secret must never reach
    // a client). `redact_graph_source_config` returns the string unchanged when
    // it holds no secrets, so non-secret configs stay byte-identical.
    let redacted_config = redact_graph_source_record_config(&record.source_type, &record.config);
    let mut obj = json!({
        "@context": { "f": "https://ns.flur.ee/db#" },
        "@id": &canonical_id,
        "@type": [kind_type_str, record.source_type.to_type_string()],
        "f:name": &record.name,
        "f:branch": &record.branch,
        "f:status": status,
        "f:graphSourceConfig": { "@value": &redacted_config },
        "f:graphSourceDependencies": &record.dependencies,
    });

    if let Some(ref index_id) = record.index_id {
        obj["f:graphSourceIndex"] = json!(index_id.to_string());
        obj["f:graphSourceIndexT"] = json!(record.index_t);
    }

    obj
}

// ============================================================================
// Graph-source config secret redaction (defense-in-depth)
// ============================================================================

/// Object keys whose values are secrets and must never reach a client.
/// A key is secret when its lowercased name matches this list EXACTLY, or
/// ends in one of the credential-family suffixes `_token` / `_secret` /
/// `_password` / `_certificate` — so an `id_token`, `access_token`, or `bearer_token` added
/// to some config later is redacted by default instead of leaking until
/// someone extends the list. Applies at every depth of a stored config JSON
/// tree. This mirrors the redacting `Debug` impls added at the config secret
/// leaves (`ConfigValue`, `OAuth2Config`, bearer/vended) for the
/// *serialized* form.
///
/// NOTE: `client_id`, `catalog uri`, `warehouse`, `scope`, and `audience` are
/// intentionally NOT secret (they identify, not authenticate) and are
/// preserved — none of them carry a credential-family suffix, and endpoint
/// keys like `token_url` don't either.
const SECRET_CONFIG_KEYS: &[&str] = &[
    "client_secret",
    "token",
    "secret",
    "password",
    "passwd",
    "access_key_id",
    "secret_access_key",
    "session_token",
    "default_val",
    // OAuth refresh tokens (the CLI's `.fluree/config.toml` stores one per
    // remote under `remotes.auth.refresh_token`; `fluree config list` redacts
    // through this same list). Covered by the `_token` suffix rule too; kept
    // for explicitness.
    "refresh_token",
    // An Entra principal's certificate as stored for a Delta lake root
    // (`azure.certificate`, the flat `azure_client_certificate`): the PEM
    // carries its private key. The `_certificate` suffix rule covers the
    // flat spelling; listed for explicitness.
    "certificate",
    "azure_client_certificate",
];

/// A Google service-account credential stores its key file under the generic
/// name `key` (`{"source": "service_account", "key": …}`, in catalog auth and in
/// `io.storage_auth`), which no name rule could mark secret without masking every
/// other `key`. So `key` is secret exactly inside an object that says it is a
/// service account.
fn holds_service_account_key(map: &serde_json::Map<String, JsonValue>) -> bool {
    map.get("source").and_then(JsonValue::as_str) == Some("service_account")
}

/// Whether a graph-source config's read-outs mask the value under `key`
/// (an exact name of the secret list above, or a credential-family suffix),
/// at any depth.
/// For an embedder masking config in its own read-outs, so a key added here
/// reaches it too. A Google service account's `key` is secret only inside
/// the object that says it is one, which a key alone cannot tell.
pub fn is_secret_config_key(key: &str) -> bool {
    let lower = key.to_ascii_lowercase();
    SECRET_CONFIG_KEYS.iter().any(|s| *s == lower)
        || lower.ends_with("_token")
        || lower.ends_with("_secret")
        || lower.ends_with("_password")
        || lower.ends_with("_certificate")
}

/// True iff `v` is EXACTLY `{"secret_ref": "<string>"}` — the wire shape of
/// `ConfigValue::SecretRef`. Strict (a single key named `secret_ref` with a
/// string value) so that any OTHER object shape under a secret key falls through
/// to normal, fail-closed redaction rather than being blanket-preserved.
fn is_secret_ref_object(v: &JsonValue) -> bool {
    match v {
        JsonValue::Object(m) => {
            m.len() == 1 && matches!(m.get("secret_ref"), Some(JsonValue::String(_)))
        }
        _ => false,
    }
}

/// Keys inside a secret-keyed reference object that identify where the secret
/// comes from rather than what it is (the `ConfigValue::Dynamic` wire shape);
/// their string values are preserved during subtree redaction.
const SECRET_REF_SAFE_KEYS: &[&str] = &["env_var", "java_property"];

fn is_secret_ref_safe_key(key: &str) -> bool {
    let lower = key.to_ascii_lowercase();
    SECRET_REF_SAFE_KEYS.iter().any(|s| *s == lower)
}

/// Recursively replace secret-bearing values with `"[redacted]"`.
///
/// A scalar under a secret key is masked outright. A container under a secret
/// key is redacted with inverted strictness by [`redact_secret_subtree`]:
/// every scalar leaf inside is masked except reference-identifier strings
/// (`env_var`, `java_property` — safe, they aid debugging), so a secret held
/// as `{"env_var": "...", "default_val": "..."}` keeps its `env_var` name
/// while the inline `default_val` fallback is masked, and a secret hidden in
/// an unrecognized container shape (`{"token": ["..."]}`) cannot escape. The
/// one container preserved whole is a clean `{"secret_ref": "..."}` reference
/// (see [`is_secret_ref_object`]) — an opaque pointer, not a secret itself.
/// Returns `true` when anything was redacted.
///
/// Value-level form of [`redact_graph_source_config`], for callers that
/// already hold a parsed JSON tree.
pub fn redact_json_secrets(value: &mut JsonValue) -> bool {
    let mut redacted = false;
    match value {
        JsonValue::Object(map) => {
            let service_account = holds_service_account_key(map);
            for (k, v) in map.iter_mut() {
                if is_secret_config_key(k) || (service_account && k == "key") {
                    if is_secret_ref_object(v) {
                        // A secret *reference* is not a secret (same policy as
                        // env-var names, which the redactor deliberately keeps):
                        // the opaque ref stays visible for display and solo
                        // consumes it. Leave it intact and do NOT recurse — its
                        // lone `secret_ref` key is not on the allowlist anyway.
                    } else if v.is_object() || v.is_array() {
                        // Any OTHER container under a secret key (e.g. an
                        // env-var `Dynamic`, or an unrecognized shape) is
                        // redacted fail-closed: every scalar leaf is masked
                        // except reference-identifier strings (`env_var`,
                        // `java_property`).
                        if redact_secret_subtree(v) {
                            redacted = true;
                        }
                    } else if !v.is_null() {
                        // Scalar under a secret key → redact.
                        *v = JsonValue::String("[redacted]".to_string());
                        redacted = true;
                    }
                } else if redact_json_secrets(v) {
                    redacted = true;
                }
            }
        }
        JsonValue::Array(arr) => {
            for v in arr.iter_mut() {
                if redact_json_secrets(v) {
                    redacted = true;
                }
            }
        }
        _ => {}
    }
    redacted
}

/// Redact every scalar leaf beneath a secret-keyed container, keeping only
/// reference-identifier strings ([`SECRET_REF_SAFE_KEYS`]) and nulls.
fn redact_secret_subtree(value: &mut JsonValue) -> bool {
    let mut redacted = false;
    match value {
        JsonValue::Object(map) => {
            for (k, v) in map.iter_mut() {
                if is_secret_ref_safe_key(k) && v.is_string() {
                    continue;
                }
                if redact_secret_subtree(v) {
                    redacted = true;
                }
            }
        }
        JsonValue::Array(arr) => {
            for v in arr.iter_mut() {
                if redact_secret_subtree(v) {
                    redacted = true;
                }
            }
        }
        JsonValue::Null => {}
        _ => {
            *value = JsonValue::String("[redacted]".to_string());
            redacted = true;
        }
    }
    redacted
}

/// Redact a stored graph-source config for a read-out, by its type: every
/// secret the persisted type classifies (bearer tokens, OAuth2 and Azure client
/// secrets, service-account keys, in every auth variant) and every key the
/// type does not know are masked, and then every value under a secret key
/// name, as [`redact_graph_source_config`] masks it. Returns `config`
/// unchanged when nothing is, so secret-free configs stay byte-identical.
///
/// FAILS CLOSED: a config that is not JSON, or that its source type's config
/// cannot read, is replaced wholesale, since nothing in it can be classified.
/// Source types with no auth (BM25, vector, geo) and builds without the
/// type's feature fall back to [`redact_graph_source_config`].
pub fn redact_graph_source_record_config(source_type: &GraphSourceType, config: &str) -> String {
    #[cfg(feature = "iceberg")]
    {
        use crate::graph_source::surface::{redact_stored, Redaction};
        let Ok(mut value) = serde_json::from_str::<JsonValue>(config) else {
            return "\"[redacted:unparseable]\"".to_string();
        };
        // Nothing to classify, and nothing to leak.
        if value.as_object().is_some_and(serde_json::Map::is_empty) {
            return config.to_string();
        }
        match redact_stored(source_type, &mut value) {
            Redaction::Masked(typed) => {
                // The name rule as well: it masks a value the type holds as
                // plain text under a secret-sounding key (a SQL session
                // property named `x_token`), and a secret field a config type
                // gains outside its auth.
                let named = redact_json_secrets(&mut value);
                if !typed && !named {
                    return config.to_string();
                }
                return serde_json::to_string(&value)
                    .unwrap_or_else(|_| "\"[redacted:unserializable]\"".to_string());
            }
            Redaction::Unreadable => return "\"[redacted:unreadable]\"".to_string(),
            Redaction::Untyped => {}
        }
    }
    #[cfg(not(feature = "iceberg"))]
    let _ = source_type;
    redact_graph_source_config(config)
}

/// Redact auth/credential leaves from a stored graph-source config JSON string,
/// by key name, for a config whose type is unknown. A graph-source record's
/// read-out uses [`redact_graph_source_record_config`] instead.
///
/// Returns the original string unchanged when it parses as JSON and contains no
/// secrets, so non-secret configs (e.g. BM25/Vector) stay byte-for-byte
/// identical; otherwise returns a re-serialized, redacted JSON string.
///
/// FAILS CLOSED: input that does not parse as JSON (unreachable today — every
/// stored config is serde-serialized) is replaced wholesale rather than echoed,
/// because a redactor that cannot inspect its input must not forward it.
pub fn redact_graph_source_config(config: &str) -> String {
    match serde_json::from_str::<JsonValue>(config) {
        Ok(mut value) => {
            if redact_json_secrets(&mut value) {
                serde_json::to_string(&value)
                    .unwrap_or_else(|_| "\"[redacted:unserializable]\"".to_string())
            } else {
                config.to_string()
            }
        }
        Err(_) => "\"[redacted:unparseable]\"".to_string(),
    }
}

// ============================================================================
// Virtual (query-in-place) dataset ledger-info
// ============================================================================

/// Human-readable label for a graph-source type (e.g. `"Iceberg"`, `"R2RML"`).
pub fn graph_source_type_label(source_type: &GraphSourceType) -> String {
    match source_type {
        GraphSourceType::Bm25 => "BM25".to_string(),
        GraphSourceType::Vector => "Vector".to_string(),
        GraphSourceType::Geo => "Geo".to_string(),
        GraphSourceType::R2rml => "R2RML".to_string(),
        GraphSourceType::Iceberg => "Iceberg".to_string(),
        GraphSourceType::Sql => "SQL".to_string(),
        GraphSourceType::Delta => "Delta".to_string(),
        GraphSourceType::Unknown(s) => format!("Unknown({s})"),
    }
}

/// Non-secret source metadata for a virtual dataset, resolved from the
/// graph-source record + compiled mapping + Iceberg table metadata.
///
/// This deliberately carries ONLY identifying metadata — never auth/credentials
/// (no client_secret, token, or secret-ref ever lands here).
#[derive(Debug, Clone, Default)]
pub struct VirtualSourceMeta {
    /// Source type label (`"Iceberg"` / `"R2RML"`).
    pub source_type: String,
    /// Catalog type identifier (e.g. `"polaris"`, `"rest"`) for REST catalogs.
    pub catalog_type: Option<String>,
    /// Catalog base URI for REST catalogs.
    pub catalog_uri: Option<String>,
    /// S3 table location for Direct-mode catalogs.
    pub table_location: Option<String>,
    /// Optional warehouse identifier.
    pub warehouse: Option<String>,
    /// Distinct logical tables referenced by the mapping/config.
    pub tables: Vec<String>,
    /// Current Iceberg snapshot id (used as the virtual dataset "version").
    pub snapshot_id: Option<i64>,
    /// Tables whose snapshot carries merge-on-read delete files, so their row count
    /// is an upper bound (see [`Source::mor_approximate_tables`]).
    pub mor_approximate_tables: Vec<String>,
    /// What each table's metadata says about its keys and nulls, which decides
    /// whether a count is exact (see [`build_virtual_ledger_info`]). A table
    /// without an entry has no known key and may hold nulls anywhere.
    pub table_columns: HashMap<String, VirtualTableColumns>,
    /// Model ledger governing the source (`--model`), if any.
    pub model: Option<String>,
    /// The source's `default-allow` for governed requests, if set.
    pub default_allow: Option<bool>,
}

/// Compact a datatype IRI to a short form where possible (`xsd:*`, `@id`).
fn compact_datatype_iri(datatype: &str) -> String {
    if let Some(local) = datatype.strip_prefix("http://www.w3.org/2001/XMLSchema#") {
        format!("xsd:{local}")
    } else if datatype == "http://www.w3.org/1999/02/22-rdf-syntax-ns#langString" {
        "rdf:langString".to_string()
    } else {
        datatype.to_string()
    }
}

fn term_type_datatype(term_type: TermType) -> String {
    match term_type {
        TermType::Iri | TermType::BlankNode => "@id".to_string(),
        TermType::Literal => "xsd:string".to_string(),
    }
}

/// Infer the datatype label an object map produces, from its R2RML term type /
/// declared datatype (metadata only — no data is read).
fn object_map_datatype(object_map: &ObjectMap) -> String {
    use fluree_db_r2rml::mapping::ConstantValue;
    match object_map {
        ObjectMap::Column {
            datatype: Some(dt), ..
        } => compact_datatype_iri(dt),
        ObjectMap::Column { term_type, .. } => term_type_datatype(*term_type),
        ObjectMap::Constant { value } => match value {
            ConstantValue::Iri(_) => "@id".to_string(),
            ConstantValue::Literal {
                datatype: Some(dt), ..
            } => compact_datatype_iri(dt),
            ConstantValue::Literal { .. } => "xsd:string".to_string(),
        },
        ObjectMap::Template {
            datatype: Some(dt), ..
        } => compact_datatype_iri(dt),
        ObjectMap::Template { term_type, .. } => term_type_datatype(*term_type),
        ObjectMap::RefObjectMap(_) => "@id".to_string(),
    }
}

#[derive(Default)]
struct PropertyAgg<'m> {
    count: CountAgg<'m>,
    datatypes: BTreeMap<String, CountAgg<'m>>,
    /// FK relationship targets (`ref-classes`): for a ref (RefObjectMap)
    /// predicate, the parent triples-map's class IRI(s) → accumulated child row
    /// count. Empty for literal-column properties. Only the per-class
    /// aggregation populates this; the flat `stats.properties` view has no
    /// `ref-classes` field and leaves it empty.
    ref_classes: BTreeMap<String, CountAgg<'m>>,
}

/// What one triples map contributes to a virtual count: exactly its table's
/// row count (`Exact`), or at most a number of rows (`AtMost`), or nothing
/// known (`AtMost(None)`: the rows are unknown, or one row can yield more
/// triples than any metadata bounds).
#[derive(Clone, Copy, Debug)]
enum MapRows {
    Exact(i64),
    AtMost(Option<i64>),
}

/// A virtual count summed over the triples maps that contribute to it.
///
/// The count is exact only when every contribution is, and the contributing
/// maps provably mint disjoint subjects
/// ([`TriplesMap::subjects_provably_disjoint`](fluree_db_r2rml::TriplesMap::subjects_provably_disjoint)),
/// so no subject, or triple, is counted by two of them. Otherwise it is
/// `null`, and the sum of every contribution's bound is reported as
/// `count-upper-bound` when every one of them is known.
#[derive(Clone, Debug)]
struct CountAgg<'m> {
    /// Every contribution so far is exact.
    exact: bool,
    /// The sum of the contributions' row counts; `None` once one is unknown.
    sum: Option<i64>,
    /// No contribution yet.
    empty: bool,
    /// The distinct maps that contributed.
    maps: Vec<&'m fluree_db_r2rml::TriplesMap>,
}

impl<'m> CountAgg<'m> {
    fn new() -> Self {
        Self {
            exact: true,
            sum: Some(0),
            empty: true,
            maps: Vec::new(),
        }
    }

    fn add(&mut self, tm: &'m fluree_db_r2rml::TriplesMap, rows: MapRows) {
        let n = match rows {
            MapRows::Exact(n) => Some(n),
            MapRows::AtMost(n) => {
                self.exact = false;
                n
            }
        };
        self.sum = self.sum.zip(n).map(|(a, b)| a + b);
        self.empty = false;
        if !self.maps.iter().any(|m| std::ptr::eq(*m, tm)) {
            self.maps.push(tm);
        }
    }

    /// `(count, count-upper-bound)`.
    fn finish(&self) -> (Option<i64>, Option<i64>) {
        if self.empty {
            return (None, None);
        }
        let disjoint = self.maps.iter().enumerate().all(|(i, a)| {
            self.maps[i + 1..]
                .iter()
                .all(|b| a.subjects_provably_disjoint(b))
        });
        if self.exact && disjoint {
            (self.sum, None)
        } else {
            (None, self.sum)
        }
    }

    /// The count alone, for a map with no bound field (`null` unless exact).
    fn count(&self) -> Option<i64> {
        self.finish().0
    }
}

impl Default for CountAgg<'_> {
    fn default() -> Self {
        Self::new()
    }
}

/// What a virtual table's metadata says about its rows beyond their count,
/// which decides whether a count derived from that count is exact (see
/// [`build_virtual_ledger_info`]). An absent entry knows nothing: no key, and
/// any column may be null.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VirtualTableColumns {
    /// Columns no row holds a null in.
    pub non_null: std::collections::BTreeSet<String>,
    /// Columns whose values can identify a row: flat, and not floating-point
    /// (see [`fluree_db_r2rml::mapping::usable_in_key`]).
    pub key_usable: std::collections::BTreeSet<String>,
    /// Keys the table's metadata reports, each a set of columns no two rows
    /// agree on (an Iceberg table's identifier fields).
    pub keys: Vec<Vec<String>>,
}

/// How a triples map's rows relate to its table, from the mapping alone.
struct MapSource {
    /// The table a virtual source reads: the `rr:tableName`, or the `FROM`
    /// table of an `rr:sqlQuery` in the restricted subset an Iceberg source
    /// evaluates. `None` for a query outside it (one a SQL engine runs), which
    /// names no table the counts know.
    table: Option<String>,
    /// Whether every row of `table` is a row of the map's logical table: no
    /// `WHERE`, and a query the source evaluates.
    whole: bool,
    /// The query's select list, when it has one: the columns its rows carry.
    selected: Option<Vec<String>>,
}

fn map_source(tm: &fluree_db_r2rml::mapping::TriplesMap) -> MapSource {
    match tm.sql_query() {
        None => MapSource {
            table: tm.table_name().map(str::to_string),
            whole: true,
            selected: None,
        },
        Some(sql) => match fluree_db_r2rml::mapping::RestrictedSelect::parse(sql) {
            Ok(select) => MapSource {
                whole: select.conditions.is_empty(),
                table: Some(select.table),
                selected: select.columns,
            },
            Err(_) => MapSource {
                table: None,
                whole: false,
                selected: None,
            },
        },
    }
}

/// The distinct tables a mapping's triples maps read, sorted: an `rr:sqlQuery`
/// map's `FROM` table rather than its query alias.
#[cfg_attr(not(feature = "iceberg"), allow(dead_code))]
pub(crate) fn mapping_source_tables(mapping: &CompiledR2rmlMapping) -> Vec<String> {
    let mut tables: Vec<String> = mapping
        .triples_maps
        .values()
        .filter_map(|tm| map_source(tm).table)
        .collect();
    tables.sort();
    tables.dedup();
    tables
}

/// One triples map's facts for the virtual counts.
struct MapFacts<'a> {
    /// The map's table's row count, when known.
    rows: Option<i64>,
    /// `rows` is exactly the number of rows of the map's logical table: the
    /// map reads its whole table, and the count is not a merge-on-read bound.
    rows_exact: bool,
    /// What the table's metadata says; `None` knows nothing.
    columns: Option<&'a VirtualTableColumns>,
    /// The query's select list, when it has one.
    selected: Option<Vec<String>>,
    /// The keys of the map's logical table: those declared on it (`f:key`)
    /// and those its table reports, each kept only when every column is one
    /// the logical table carries and can identify a row by. A declared key
    /// the table cannot hold is dropped here (a query over it refuses).
    keys: fluree_db_r2rml::TableKeys,
}

impl<'a> MapFacts<'a> {
    fn new(
        mapping: &CompiledR2rmlMapping,
        tm: &fluree_db_r2rml::TriplesMap,
        meta: &'a VirtualSourceMeta,
        table_row_counts: &HashMap<String, i64>,
    ) -> Self {
        let source = map_source(tm);
        let rows = source
            .table
            .as_ref()
            .and_then(|t| table_row_counts.get(t).copied());
        let approximate = source
            .table
            .as_ref()
            .is_some_and(|t| meta.mor_approximate_tables.contains(t));
        let columns = source
            .table
            .as_ref()
            .and_then(|t| meta.table_columns.get(t));
        let mut facts = Self {
            rows,
            rows_exact: source.whole && !approximate,
            columns,
            selected: source.selected,
            keys: fluree_db_r2rml::TableKeys::none(),
        };
        if let Some(columns) = columns {
            let declared = tm
                .table_name()
                .map(|name| mapping.declared_keys(name))
                .unwrap_or_default();
            let usable = |key: &[String]| {
                key.iter()
                    .all(|c| facts.selects(c) && columns.key_usable.contains(c))
            };
            let keys: Vec<Vec<String>> = declared
                .iter()
                .chain(columns.keys.iter().map(Vec::as_slice))
                .filter(|key| usable(key))
                .map(<[String]>::to_vec)
                .collect();
            facts.keys = fluree_db_r2rml::TableKeys::new(keys);
        }
        facts
    }

    fn selects(&self, column: &str) -> bool {
        self.selected
            .as_ref()
            .is_none_or(|selected| selected.iter().any(|c| c == column))
    }

    /// No row of the logical table holds a null in `column`.
    fn non_null(&self, column: &str) -> bool {
        self.selects(column) && self.columns.is_some_and(|c| c.non_null.contains(column))
    }

    /// Every row mints a subject, and no two rows mint the same one: the
    /// logical table's row count is the map's subject count.
    fn one_subject_per_row(&self, tm: &fluree_db_r2rml::TriplesMap) -> bool {
        let sm = &tm.subject_map;
        let minted = if sm.constant.is_some() {
            true
        } else if let Some(column) = &sm.column {
            self.non_null(column)
        } else if let Some(template) = &sm.template {
            fluree_db_r2rml::mapping::extract_template_columns(template)
                .iter()
                .all(|c| self.non_null(c))
        } else {
            false
        };
        minted && tm.subject_unique_under(&self.keys)
    }

    /// The map's subjects, counted: exactly the rows when the rows are the
    /// logical table's and each mints one distinct subject, else at most the
    /// table's rows (each subject needs a row).
    fn subjects(&self, tm: &fluree_db_r2rml::TriplesMap) -> MapRows {
        match self.rows {
            Some(n) if self.rows_exact && self.one_subject_per_row(tm) => MapRows::Exact(n),
            rows => MapRows::AtMost(rows),
        }
    }

    /// The triples one predicate-object map mints for `predicate`.
    ///
    /// Exact when the subjects are, the row never mints one `(predicate,
    /// object)` twice, and the object is never null. A reference is never
    /// exact (a child key without a parent row yields nothing): it is at most
    /// one triple per child row when the parent's join key matches at most one
    /// parent subject, and unbounded when it may match several (fan-out).
    fn triples(
        &self,
        mapping: &CompiledR2rmlMapping,
        meta: &VirtualSourceMeta,
        table_row_counts: &HashMap<String, i64>,
        tm: &fluree_db_r2rml::TriplesMap,
        predicate: &str,
        object_map: &ObjectMap,
    ) -> MapRows {
        let object_non_null = match object_map {
            ObjectMap::Constant { .. } => true,
            ObjectMap::Column { column, .. } => self.non_null(column),
            ObjectMap::Template { template, .. } => {
                fluree_db_r2rml::mapping::extract_template_columns(template)
                    .iter()
                    .all(|c| self.non_null(c))
            }
            ObjectMap::RefObjectMap(rom) => {
                let one_parent = mapping.get(&rom.parent_triples_map).is_some_and(|parent| {
                    MapFacts::new(mapping, parent, meta, table_row_counts)
                        .join_key_matches_one_subject(parent, &rom.parent_columns())
                });
                return MapRows::AtMost(self.rows.filter(|_| one_parent));
            }
        };
        match self.subjects(tm) {
            MapRows::Exact(n) if object_non_null && tm.emits_distinct_per_row(predicate) => {
                MapRows::Exact(n)
            }
            _ => MapRows::AtMost(self.rows),
        }
    }

    /// Whether one value of the parent's join columns matches at most one
    /// subject of this (parent) map: its subject is a function of those
    /// columns, or they contain a key of its logical table.
    fn join_key_matches_one_subject(
        &self,
        tm: &fluree_db_r2rml::TriplesMap,
        join_columns: &[&str],
    ) -> bool {
        if join_columns.is_empty() {
            return tm.subject_map.constant.is_some();
        }
        let sm = &tm.subject_map;
        let subject_of_join = if sm.constant.is_some() {
            true
        } else if let Some(column) = &sm.column {
            join_columns.contains(&column.as_str())
        } else if let Some(template) = &sm.template {
            fluree_db_r2rml::mapping::extract_template_columns(template)
                .iter()
                .all(|c| join_columns.contains(&c.as_str()))
        } else {
            false
        };
        subject_of_join || self.keys.has_key_within(join_columns.iter().copied())
    }
}

/// Build the native-shaped [`LedgerInfo`] for a virtual (query-in-place)
/// dataset, derived entirely from metadata: the compiled R2RML mapping supplies
/// the classes/properties/datatypes, and `table_row_counts` (Iceberg row counts)
/// with `meta.table_columns` (what each table's metadata says about keys and
/// nulls) supply per-class / per-property counts. NEVER reads data, NEVER
/// emits auth/credentials.
///
/// A count is exact or `null`. It is exact when the metadata proves it: every
/// contributing map reads its whole table under a row count that is not a
/// merge-on-read bound, mints one distinct subject per row (its subject is
/// unique under a key of its logical table, and no subject column is ever
/// null), and, for a property, never mints one `(predicate, object)` twice in
/// a row and never has a null object; and the contributing maps provably mint
/// disjoint subjects. Otherwise the count is `null`, with `count-upper-bound`
/// the sum of the contributing maps' table row counts when every one is known
/// and bounds its share. A referencing object map is never exact (a child key
/// without a parent row yields nothing); it is bounded by the child's rows
/// when the parent's join key matches at most one parent subject, and
/// unbounded when it can match several.
///
/// This is the pure derivation; the async orchestration that resolves the
/// mapping + row counts lives in [`build_graph_source_info`].
pub fn build_virtual_ledger_info(
    record: &GraphSourceRecord,
    mapping: Option<&CompiledR2rmlMapping>,
    meta: &VirtualSourceMeta,
    table_row_counts: &HashMap<String, i64>,
) -> LedgerInfo {
    // Per-class aggregation: class IRI -> (row count, its property membership).
    // The native `/info` derives class->property membership from commit history;
    // a virtual dataset has none, so we derive it deterministically from the
    // compiled R2RML mapping — each triples map contributes its class(es) and, to
    // each, the predicates of its predicate-object maps (with datatypes). This is
    // the map the instance view and the data-model / LLM reader need to render a
    // class's properties; without it they saw only @id.
    #[derive(Default)]
    struct ClassAgg<'m> {
        count: CountAgg<'m>,
        properties: BTreeMap<String, PropertyAgg<'m>>,
    }
    let mut classes: BTreeMap<String, ClassAgg> = BTreeMap::new();
    let mut properties: BTreeMap<String, PropertyAgg> = BTreeMap::new();

    if let Some(mapping) = mapping {
        for tm in mapping.triples_maps.values() {
            let facts = MapFacts::new(mapping, tm, meta, table_row_counts);
            let subjects = facts.subjects(tm);

            // The named predicates this triples map contributes (with
            // datatypes), and what each predicate-object map mints. Only
            // constant predicates can be named without reading data.
            let poms: Vec<(String, String, MapRows)> = tm
                .predicate_object_maps
                .iter()
                .filter_map(|pom| {
                    let pred = pom.predicate_map.as_constant()?;
                    let rows =
                        facts.triples(mapping, meta, table_row_counts, tm, pred, &pom.object_map);
                    Some((pred.to_string(), object_map_datatype(&pom.object_map), rows))
                })
                .collect();

            // FK relationship targets (`ref-classes`): for each predicate whose
            // object map is a RefObjectMap (`rr:parentTriplesMap`), the object is
            // the parent map's subject IRI, so the predicate's target class(es)
            // are that parent map's class(es). Resolved from the compiled mapping
            // alone (metadata only) — the same `parentTriplesMap` → parent-map
            // resolution the emitter's round-trip verifier does
            // (`fluree-db-r2rml/src/emit/mod.rs`), keyed here to the parent's
            // `classes()` rather than its `table_name()`. The ref predicate's
            // `@id` datatype already flows through `poms` above; this adds the
            // per-target-class counts the native `/info` carries.
            let ref_targets: Vec<(String, Vec<String>, MapRows)> = tm
                .predicate_object_maps
                .iter()
                .filter_map(|pom| {
                    let ObjectMap::RefObjectMap(rom) = &pom.object_map else {
                        return None;
                    };
                    let pred = pom.predicate_map.as_constant()?;
                    let parent = mapping.get(&rom.parent_triples_map)?;
                    let rows =
                        facts.triples(mapping, meta, table_row_counts, tm, pred, &pom.object_map);
                    Some((pred.to_string(), parent.classes().to_vec(), rows))
                })
                .collect();

            for class in tm.classes() {
                let cls = classes.entry(class.clone()).or_default();
                cls.count.add(tm, subjects);
                // Per-class property membership (mirrors the native class->property map).
                for (pred, datatype, rows) in &poms {
                    let agg = cls.properties.entry(pred.clone()).or_default();
                    agg.count.add(tm, *rows);
                    agg.datatypes
                        .entry(datatype.clone())
                        .or_default()
                        .add(tm, *rows);
                }
                // Per-class FK relationship targets: accumulate the child's
                // contribution onto each ref predicate's target class(es). The
                // predicate entry already exists from the `poms` loop (its `@id`
                // datatype); this fills the `ref-classes` map the native path
                // carries.
                for (pred, targets, rows) in &ref_targets {
                    let agg = cls.properties.entry(pred.clone()).or_default();
                    for target_class in targets {
                        agg.ref_classes
                            .entry(target_class.clone())
                            .or_default()
                            .add(tm, *rows);
                    }
                }
            }

            // Flat, dataset-wide property stats (`stats.properties`).
            for (pred, datatype, rows) in poms {
                let agg = properties.entry(pred).or_default();
                agg.count.add(tm, rows);
                agg.datatypes.entry(datatype).or_default().add(tm, rows);
            }
        }
    }

    // Per-class stats: BOTH builders construct `ClassInfo`/`PropertyInfo`, so
    // the compiler now enforces that this virtual path fills the same per-class
    // `properties` membership the native path does (the field that drifted).
    let classes: BTreeMap<String, ClassInfo> = classes
        .into_iter()
        .map(|(iri, agg)| {
            let props: BTreeMap<String, PropertyInfo> = agg
                .properties
                .into_iter()
                .map(|(piri, pagg)| {
                    // `langs` is empty (a Phase-1 R2RML mapping carries no
                    // language tags). `ref-classes` carries the FK relationship
                    // targets derived from the mapping's RefObjectMaps. A
                    // reference count is never exact (a child key without a
                    // parent row yields nothing), so each entry is `null`, with
                    // its bound in `ref-classes-upper-bound` when it has one: the
                    // target class is the structural signal, and it renders
                    // even when the catalog is offline / row counts time out.
                    let ref_classes_upper_bound: BTreeMap<String, i64> = pagg
                        .ref_classes
                        .iter()
                        .filter_map(|(class, count)| Some((class.clone(), count.finish().1?)))
                        .collect();
                    (
                        piri,
                        PropertyInfo {
                            types: pagg
                                .datatypes
                                .into_iter()
                                .map(|(dt, count)| (dt, count.count()))
                                .collect(),
                            langs: BTreeMap::new(),
                            ref_classes: pagg
                                .ref_classes
                                .into_iter()
                                .map(|(target_class, count)| (target_class, count.count()))
                                .collect(),
                            ref_classes_upper_bound,
                        },
                    )
                })
                .collect();
            let (count, count_upper_bound) = agg.count.finish();
            (
                iri,
                ClassInfo {
                    count,
                    count_upper_bound,
                    subclass_of: Vec::new(),
                    properties: props,
                    // Native emits an ordered `property-list`; a virtual dataset
                    // omits it (the per-class `properties` map is authoritative).
                    property_list: None,
                },
            )
        })
        .collect();

    // Flat, dataset-wide property stats (`stats.properties`).
    let properties: BTreeMap<String, PropertyStat> = properties
        .into_iter()
        .map(|(iri, agg)| {
            let (count, count_upper_bound) = agg.count.finish();
            (
                iri,
                PropertyStat {
                    count,
                    count_upper_bound,
                    last_modified_t: None,
                    datatypes: Some(
                        agg.datatypes
                            .into_iter()
                            .map(|(dt, count)| (dt, count.count()))
                            .collect(),
                    ),
                    ndv_values: None,
                    ndv_subjects: None,
                    selectivity_value: None,
                    selectivity_subject: None,
                    sub_property_of: Vec::new(),
                },
            )
        })
        .collect();

    // Total subjects across the dataset (sum of distinct logical-table rows).
    let total_rows: Option<i64> = if table_row_counts.is_empty() {
        None
    } else {
        Some(table_row_counts.values().sum())
    };

    // Source metadata block (identifying only — no credentials).
    let catalog = if let Some(uri) = &meta.catalog_uri {
        Some(Catalog::Rest {
            catalog_type: meta.catalog_type.clone(),
            uri: uri.clone(),
            warehouse: meta.warehouse.clone(),
        })
    } else {
        meta.table_location
            .as_ref()
            .map(|location| Catalog::Direct {
                table_location: location.clone(),
            })
    };
    let source = Source {
        is_virtual: true,
        source_type: meta.source_type.clone(),
        tables: meta.tables.clone(),
        snapshot: meta.snapshot_id,
        catalog,
        table_row_counts: table_row_counts
            .iter()
            .map(|(t, c)| (t.clone(), *c))
            .collect(),
        mor_approximate_tables: meta.mor_approximate_tables.clone(),
        model: meta.model.clone(),
        default_allow: meta.default_allow,
    };

    LedgerInfo {
        // Top-level parity with the native `/info` response (which the server
        // route stamps `ledger_id`/`t` onto for native ledgers). For a virtual
        // dataset the Iceberg snapshot id serves as the version `t`.
        ledger_id: Some(record.graph_source_id.clone().to_string()),
        t: Some(meta.snapshot_id),
        ledger: Ledger {
            alias: record.graph_source_id.clone().to_string(),
            t: meta.snapshot_id,
            // A virtual dataset has no commit/index chain.
            commit_t: None,
            index_t: None,
            flakes: total_rows,
            size: 0,
            named_graphs: vec![NamedGraph {
                iri: DEFAULT_GRAPH_IRI.to_string(),
                g_id: 0,
                flakes: total_rows,
                size: 0,
                placement: None,
            }],
            needs_link_reindex: false,
        },
        graph: DEFAULT_GRAPH_IRI.to_string(),
        stats: Stats {
            flakes: total_rows,
            size: 0,
            properties,
            classes,
        },
        // A virtual dataset has no commit/index chain.
        commit: JsonValue::Null,
        commit_id: None,
        index_id: None,
        // Redacted nameservice record (config secrets already masked).
        nameservice: Some(gs_record_to_jsonld(record)),
        index: None,
        source: Some(source),
        // A graph source has no config graph.
        config_diagnostics: Vec::new(),
        data_model: None,
    }
}

/// Thin (redacted) metadata view of a graph-source record. Routes the config
/// through [`redact_graph_source_config`] so no secret can leak; the historical
/// `/info` stub shape for sources that are not virtual R2RML/Iceberg datasets
/// (BM25 / Vector / Geo / Unknown).
pub fn build_generic_graph_source_info(record: &GraphSourceRecord) -> JsonValue {
    let mut obj = json!({
        "name": record.name,
        "branch": record.branch,
        "type": graph_source_type_label(&record.source_type),
        "graph_source_id": record.graph_source_id,
        "retracted": record.retracted,
        "index_t": record.index_t,
    });

    if let Some(ref id) = record.index_id {
        obj["index_id"] = JsonValue::String(id.to_string());
    }
    if !record.dependencies.is_empty() {
        obj["dependencies"] = json!(record.dependencies);
    }
    if !record.config.is_empty() {
        let redacted = redact_graph_source_record_config(&record.source_type, &record.config);
        if let Ok(parsed) = serde_json::from_str::<JsonValue>(&redacted) {
            let empty_object = parsed.as_object().is_some_and(serde_json::Map::is_empty);
            if !empty_object {
                obj["config"] = parsed;
            }
        }
    }

    obj
}

/// Build `ledger-info` for a graph source (virtual dataset), resolved from a
/// nameservice [`GraphSourceRecord`].
///
/// For `Iceberg`/`R2RML` sources this returns the SAME JSON shape a native
/// ledger's `info` returns — `classes`, `properties`, per-class counts — derived
/// entirely from the compiled R2RML mapping and Iceberg table **metadata**
/// (row counts from the `loadTable` snapshot summary, else the snapshot's
/// manifest list: metadata-only, NEVER a manifest or Parquet/data scan) — and
/// NEVER includes auth/credentials. `Delta` sources get the same shape, their
/// row counts from each table's log ([`build_delta_virtual_info`]). Other
/// graph-source types get the thin (redacted) record view.
///
/// This is the single shared builder behind the db-server `/info` route, the
/// `LedgerInfoBuilder::execute` path (MCP `get_data_model`), and — by extension —
/// solo's virtual-dataset panels.
pub async fn build_graph_source_info(
    fluree: &crate::Fluree,
    record: &GraphSourceRecord,
) -> crate::Result<JsonValue> {
    match record.source_type {
        GraphSourceType::Iceberg | GraphSourceType::R2rml => {
            #[cfg(feature = "iceberg")]
            {
                build_iceberg_virtual_info(fluree, record).await
            }
            #[cfg(not(feature = "iceberg"))]
            {
                let _ = fluree;
                Ok(build_generic_graph_source_info(record))
            }
        }
        GraphSourceType::Delta => {
            #[cfg(feature = "delta")]
            {
                build_delta_virtual_info(fluree, record).await
            }
            #[cfg(not(feature = "delta"))]
            {
                let _ = fluree;
                Ok(build_generic_graph_source_info(record))
            }
        }
        _ => Ok(build_generic_graph_source_info(record)),
    }
}

/// Max in-flight per-table `loadTable` fetches for the virtual `/info` row-count
/// pass. Each is one REST round trip; sharing a single client, 8 clears a
/// 16-table dataset in two waves. Mirrors the generate path's fan-out width.
#[cfg(feature = "iceberg")]
const INFO_COUNT_FETCH_CONCURRENCY: usize = 8;

/// Default wall-clock budget (ms) for the whole virtual `/info` row-count fetch.
/// The structure (classes/properties) is derived from the mapping and needs no
/// counts, so a step still running at the deadline is abandoned and its table's
/// count is omitted, rather than blowing the caller's (lambda / gateway)
/// deadline; the tables that finished keep theirs. Override with
/// `FLUREE_ICEBERG_INFO_COUNT_BUDGET_MS` (`0` disables the row-count fetch
/// entirely, returning structure-only).
#[cfg(feature = "iceberg")]
const DEFAULT_INFO_COUNT_BUDGET_MS: u64 = 10_000;

#[cfg(feature = "iceberg")]
fn info_count_budget_ms() -> u64 {
    std::env::var("FLUREE_ICEBERG_INFO_COUNT_BUDGET_MS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_INFO_COUNT_BUDGET_MS)
}

/// One table's `loadTable` outcome for the virtual-info fan-out:
/// `(table name, row count if known, snapshot id, MoR-approximate?, what its
/// metadata says about keys and nulls)`.
#[cfg(feature = "iceberg")]
type VirtualTableCount = (String, Option<i64>, i64, bool, Option<VirtualTableColumns>);

/// What a table's current schema says about its keys and nulls, for the
/// virtual counts ([`VirtualTableColumns`]).
///
/// A column is non-null when the schema requires it and the table's format
/// version is 2 or older: from version 3 a required column can be added with
/// an initial default that older data files do not hold, and the reader reads
/// a column a file lacks as null. Identifier fields are a key through format
/// version 3 (version 4 replaces them with table constraints, which its
/// readers must use instead), when every one is a flat column that can
/// identify a row, as the query path reports them.
#[cfg(feature = "iceberg")]
pub(crate) fn virtual_table_columns(
    metadata: &fluree_db_iceberg::metadata::TableMetadata,
) -> Option<VirtualTableColumns> {
    let schema = metadata.current_schema()?;
    let mut columns = VirtualTableColumns::default();
    for field in &schema.fields {
        let flat = crate::graph_source::r2rml::iceberg_flat_type(field);
        if fluree_db_r2rml::mapping::usable_in_key(flat.as_ref()) {
            columns.key_usable.insert(field.name.clone());
        }
        if field.required && metadata.format_version <= 2 {
            columns.non_null.insert(field.name.clone());
        }
    }
    if metadata.format_version <= 3 && !schema.identifier_field_ids.is_empty() {
        let key: Option<Vec<String>> = schema
            .identifier_field_ids
            .iter()
            .map(|id| {
                schema
                    .field(*id)
                    .map(|f| f.name.clone())
                    .filter(|name| columns.key_usable.contains(name))
            })
            .collect();
        columns.keys.extend(key);
    }
    Some(columns)
}

/// Fetch best-effort per-table row counts (and the first table's snapshot id) for
/// a virtual Iceberg dataset, sharing ONE catalog client (REST, AWS Glue, or AWS S3
/// Tables) across a bounded concurrent fan-out.
///
/// The prior path built a fresh client AND OAuth provider (empty token cache) per
/// table inside a SERIAL loop — a redundant token exchange + `loadTable` per
/// table, no keep-alive — which blew the `/info` deadline on a wide dataset. Here
/// the client (and thus its cached OAuth token + HTTPS connection pool) is reused
/// from / warmed into the same process-wide `R2rmlCache` the scan path uses
/// (keyed by the SAME config fingerprint), and the per-table `loadTable`s run with
/// bounded concurrency.
///
/// Time-boxed by `deadline`, applied to each step rather than to the whole
/// fan-out: building the catalog client, each table's `loadTable` and metadata,
/// and each table's manifest-list read (inside [`virtual_table_row_count`]). A
/// step that overruns loses only its own table's count, so a slow manifest-list
/// read never costs a table whose summary had its total. Every step ends by the
/// deadline, so the whole fetch does too.
///
/// Metadata-only: the table metadata comes inline in a REST `loadTable`, else
/// from the query path's caches, else from one read of the metadata file (AWS
/// Glue / S3 Tables return only its location). The count is its snapshot
/// summary's `total-records`, or, for a writer that leaves that out (BigQuery),
/// the snapshot's manifest list, read once per snapshot and cached (see
/// [`virtual_table_row_count`]). No manifest or Parquet/data file is read. Every
/// step is best-effort: a parse / auth / load / metadata failure drops only that
/// table's count (logged at debug), never the whole response. A Direct-catalog
/// source (no catalog) returns no counts.
#[cfg(feature = "iceberg")]
async fn fetch_virtual_table_row_counts(
    fluree: &crate::Fluree,
    record: &GraphSourceRecord,
    cfg: &fluree_db_iceberg::IcebergGsConfig,
    tables: &[String],
    deadline: tokio::time::Instant,
) -> VirtualTableCounts {
    use fluree_db_iceberg::catalog::{parse_table_identifier, SendCatalogClient};
    use futures::StreamExt;
    use std::sync::Arc;

    // Every catalog-backed source (REST, AWS Glue, AWS S3 Tables) is counted
    // through the SAME process-wide client the scan path uses
    // (graph_source::shared_catalog_client, keyed by catalog_client_cache_key), so
    // `/info` and query execution share one OAuth token / SDK client + connection
    // pool, warmed by whichever runs first. A Direct (table-location) source has no
    // catalog to ask. Best-effort: a client that cannot be built just omits counts,
    // like every other failure in this display-only path.
    let catalog = match tokio::time::timeout_at(
        deadline,
        crate::graph_source::shared_catalog_client(
            fluree,
            &record.graph_source_id,
            &record.config,
            cfg,
        ),
    )
    .await
    {
        Ok(Ok(Some(catalog))) => catalog,
        Ok(Ok(None)) => {
            return fetch_direct_table_row_counts(fluree, record, tables, deadline).await
        }
        Ok(Err(e)) => {
            tracing::debug!(error = %e, "virtual ledger-info: catalog client build failed; counts omitted");
            return VirtualTableCounts::default();
        }
        Err(_) => {
            tracing::debug!(graph_source = %record.graph_source_id, "virtual ledger-info: catalog client build exceeded the count budget; counts omitted");
            return VirtualTableCounts::default();
        }
    };

    let vended = cfg.io.vended_credentials;

    // Fan out `loadTable` across tables with bounded concurrency, sharing the one
    // client. `.buffered` (not `buffer_unordered`) preserves request order, so the
    // snapshot pin (first successful table) is deterministic for the sorted
    // `tables`.
    let per_table: Vec<Option<VirtualTableCount>> =
        futures::stream::iter(tables.iter().cloned())
            .map(|table| {
                let catalog = Arc::clone(&catalog);
                async move {
                    let id = parse_table_identifier(&table).ok()?;
                    let api_id = crate::graph_source::TableIdentifier::new(id.namespace, id.table);
                    let catalog_table_id = api_id.to_catalog();
                    let loaded = tokio::time::timeout_at(deadline, async {
                        let mut load = match SendCatalogClient::load_table(
                            &*catalog,
                            &catalog_table_id,
                            vended,
                        )
                        .await
                        {
                            Ok(l) => l,
                            Err(e) => {
                                tracing::debug!(table = %table, error = %e, "virtual ledger-info: loadTable failed; count omitted");
                                return None;
                            }
                        };
                        // Inline (REST), else the caches a query filled, else one read
                        // of the metadata file (Glue / S3 Tables return a location only).
                        match crate::graph_source::catalog_table_metadata(fluree, cfg, &mut load)
                            .await
                        {
                            Ok(metadata) => Some((load, metadata)),
                            Err(e) => {
                                tracing::debug!(table = %table, error = %e, "virtual ledger-info: table metadata unreadable; count omitted");
                                None
                            }
                        }
                    })
                    .await;
                    let (load, metadata) = match loaded {
                        Ok(loaded) => loaded?,
                        Err(_) => {
                            tracing::debug!(table = %table, "virtual ledger-info: loadTable exceeded the count budget; count omitted");
                            return None;
                        }
                    };
                    let metadata = metadata.as_ref();
                    let schema =
                        crate::graph_source::table_schema_from_metadata(&api_id, metadata).ok()?;
                    let grant = crate::graph_source::CatalogGrant::from_load(&load, None);
                    let (row_count, has_deletes) = virtual_table_row_count(
                        fluree.r2rml_cache(),
                        &table,
                        metadata,
                        schema.row_count,
                        deadline,
                        || async {
                            let plan =
                                crate::graph_source::catalog_read_plan(fluree, cfg, &load).await?;
                            let scope = plan.scope().clone();
                            Ok::<_, fluree_db_query::QueryError>((scope, move || async move {
                                crate::graph_source::catalog_read_storage(&plan, &grant).await
                            }))
                        },
                    )
                    .await;
                    Some((
                        table,
                        row_count,
                        schema.snapshot.id,
                        has_deletes,
                        virtual_table_columns(metadata),
                    ))
                }
            })
            .buffered(INFO_COUNT_FETCH_CONCURRENCY)
            .collect()
            .await;

    VirtualTableCounts::collect(per_table)
}

#[cfg(feature = "iceberg")]
impl VirtualTableCounts {
    /// Gather the per-table outcomes, in table order: the first table's
    /// snapshot is the dataset's.
    fn collect(per_table: Vec<Option<VirtualTableCount>>) -> Self {
        let mut counts = HashMap::new();
        let mut snapshot_id = None;
        let mut mor_approximate_tables = Vec::new();
        let mut table_columns = HashMap::new();
        for (table, row_count, snap, has_deletes, columns) in per_table.into_iter().flatten() {
            if has_deletes {
                mor_approximate_tables.push(table.clone());
            }
            if let Some(columns) = columns {
                table_columns.insert(table.clone(), columns);
            }
            if let Some(rc) = row_count {
                counts.insert(table, rc);
            }
            if snapshot_id.is_none() {
                snapshot_id = Some(snap);
            }
        }
        mor_approximate_tables.sort();
        VirtualTableCounts {
            counts,
            snapshot_id,
            mor_approximate_tables,
            table_columns,
        }
    }
}

/// [`fetch_virtual_table_row_counts`] for a Direct (table-location) source,
/// which has no catalog: each table's metadata file is read as a scan reads it
/// (its caches included), and the count is its current snapshot summary's
/// `total-records`, omitted when the writer left it out. No manifest list,
/// manifest or data file is read. Each table's read is bounded by `deadline`,
/// and an overrun or failure omits only that table's count.
#[cfg(feature = "iceberg")]
async fn fetch_direct_table_row_counts(
    fluree: &crate::Fluree,
    record: &GraphSourceRecord,
    tables: &[String],
    deadline: tokio::time::Instant,
) -> VirtualTableCounts {
    use futures::StreamExt;
    let provider = crate::graph_source::FlureeR2rmlProvider::new(fluree);
    let graph_source_id = record.graph_source_id.to_string();
    let per_table: Vec<Option<VirtualTableCount>> = futures::stream::iter(tables.iter().cloned())
        .map(|table| {
            let provider = &provider;
            let graph_source_id = graph_source_id.as_str();
            async move {
                let metadata = match tokio::time::timeout_at(
                    deadline,
                    provider.table_metadata(graph_source_id, &table),
                )
                .await
                {
                    Ok(Ok(metadata)) => metadata,
                    Ok(Err(e)) => {
                        tracing::debug!(table = %table, error = %e, "virtual ledger-info: Direct table metadata unreadable; count omitted");
                        return None;
                    }
                    Err(_) => {
                        tracing::debug!(table = %table, "virtual ledger-info: Direct table metadata exceeded the count budget; count omitted");
                        return None;
                    }
                };
                let snapshot = metadata.current_snapshot();
                Some((
                    table,
                    snapshot.and_then(fluree_db_iceberg::metadata::Snapshot::total_records),
                    snapshot.map_or(0, |s| s.snapshot_id),
                    metadata_indicates_mor_approximate_count(&metadata),
                    virtual_table_columns(&metadata),
                ))
            }
        })
        .buffered(INFO_COUNT_FETCH_CONCURRENCY)
        .collect()
        .await;
    VirtualTableCounts::collect(per_table)
}

/// What the virtual `/info` row-count pass found; see
/// [`fetch_virtual_table_row_counts`].
#[cfg(feature = "iceberg")]
#[derive(Default)]
struct VirtualTableCounts {
    counts: HashMap<String, i64>,
    snapshot_id: Option<i64>,
    mor_approximate_tables: Vec<String>,
    table_columns: HashMap<String, VirtualTableColumns>,
}

/// One virtual table's `/info` row count, and whether it is a merge-on-read
/// upper bound (the table belongs in [`Source::mor_approximate_tables`]).
///
/// The count comes from the first of these that has it:
/// 1. `summary_rows`, the snapshot summary's `total-records` as
///    `table_schema_from_metadata` read it. Zero-I/O, and most writers set it.
/// 2. The manifest-list totals cache, keyed by the snapshot's manifest-list
///    location under the [`StorageScope`] of the source's storage plan.
/// 3. One read of that manifest list ([`ManifestListTotals`]), cached for the
///    next call. `total-records` is optional in the Iceberg spec, and BigQuery
///    writes a summary of only `operation`.
///
/// `plan` decides the source's storage identity (and proves a Google one)
/// before the cache is consulted, as every location-keyed cache is, so a total
/// read under one identity is never served to another. It runs only when the
/// summary has no total. A warm plan makes no remote call: a Google identity's
/// token is cached process-wide. The store it returns is built only on a cache
/// miss, so a warm `/info` builds no storage and reads nothing. A failed plan
/// or read caches nothing and omits the count.
///
/// `deadline` bounds the plan and the manifest-list read (building its store
/// and reading the list), and an overrun omits only this table's count. A
/// count from the summary never waits on anything, and a warm count is served
/// even past the deadline: the plan is polled once before the deadline is
/// consulted, so a plan that is ready at once is used, and the cache is looked
/// up before the read's timer starts.
///
/// [`StorageScope`]: fluree_db_iceberg::StorageScope
///
/// MoR rider (F-AUD-1): neither source subtracts position/equality deletes,
/// which Fluree recognizes but does not yet apply, so both over-count a
/// merge-on-read table. The table is flagged when the summary's delete
/// counters say so (fail-closed: see
/// [`metadata_indicates_mor_approximate_count`]) or, when the manifest list
/// was the source, when it lists any delete manifest.
///
/// [`ManifestListTotals`]: fluree_db_iceberg::ManifestListTotals
#[cfg(feature = "iceberg")]
async fn virtual_table_row_count<S, E, P, PFut, O, OFut>(
    cache: &crate::graph_source::R2rmlCache,
    table: &str,
    metadata: &fluree_db_iceberg::metadata::TableMetadata,
    summary_rows: Option<i64>,
    deadline: tokio::time::Instant,
    plan: P,
) -> (Option<i64>, bool)
where
    S: fluree_db_iceberg::SendIcebergStorage + ?Sized,
    E: std::fmt::Display,
    P: FnOnce() -> PFut,
    PFut:
        std::future::Future<Output = std::result::Result<(fluree_db_iceberg::StorageScope, O), E>>,
    O: FnOnce() -> OFut,
    OFut: std::future::Future<Output = std::result::Result<Arc<S>, E>>,
{
    let summary_mor = metadata_indicates_mor_approximate_count(metadata);
    if summary_rows.is_some() {
        return (summary_rows, summary_mor);
    }
    let Some(snapshot) = metadata.current_snapshot() else {
        return (None, summary_mor);
    };
    let mut plan = std::pin::pin!(plan());
    let planned = match futures::poll!(plan.as_mut()) {
        std::task::Poll::Ready(planned) => Some(planned),
        std::task::Poll::Pending => tokio::time::timeout_at(deadline, plan).await.ok(),
    };
    let (scope, open_storage) = match planned {
        Some(Ok(planned)) => planned,
        Some(Err(e)) => {
            tracing::debug!(table, error = %e, "virtual ledger-info: no storage plan for the manifest list; count omitted");
            return (None, summary_mor);
        }
        None => {
            tracing::debug!(
                table,
                "virtual ledger-info: storage plan exceeded the count budget; count omitted"
            );
            return (None, summary_mor);
        }
    };
    if let Some(totals) =
        crate::graph_source::cached_manifest_list_totals_hit(Some(cache), &scope, snapshot)
    {
        return (
            totals.row_count,
            summary_mor || totals.has_delete_manifests(),
        );
    }
    let read = crate::graph_source::read_manifest_list_totals(
        Some(cache),
        &scope,
        table,
        snapshot,
        open_storage,
    );
    match tokio::time::timeout_at(deadline, read).await {
        Ok(Some(totals)) => (
            totals.row_count,
            summary_mor || totals.has_delete_manifests(),
        ),
        Ok(None) => (None, summary_mor),
        Err(_) => {
            tracing::debug!(
                table,
                "virtual ledger-info: manifest-list read exceeded the count budget; count omitted"
            );
            (None, summary_mor)
        }
    }
}

/// Whether a virtual (Iceberg) table's snapshot-summary row count must be treated
/// as a merge-on-read UPPER BOUND rather than exact — i.e. the table belongs in
/// [`Source::mor_approximate_tables`]. Fail-closed via
/// [`fluree_db_iceberg::mor_guard::summary_indicates_deletes`]: a present delete
/// counter that is non-zero, negative, or unparseable flags the table, so a
/// malformed counter can never let an over-counted total masquerade as exact
/// (audit 1528-W1). Zero-I/O — reads only the current snapshot's in-memory summary.
#[cfg(feature = "iceberg")]
fn metadata_indicates_mor_approximate_count(
    metadata: &fluree_db_iceberg::metadata::TableMetadata,
) -> bool {
    metadata
        .current_snapshot()
        .is_some_and(fluree_db_iceberg::mor_guard::summary_indicates_deletes)
}

/// Async orchestration for the Iceberg/R2RML virtual-info path: resolve the
/// compiled mapping + best-effort per-table row counts, then derive the JSON via
/// [`build_virtual_ledger_info`].
#[cfg(feature = "iceberg")]
async fn build_iceberg_virtual_info(
    fluree: &crate::Fluree,
    record: &GraphSourceRecord,
) -> crate::Result<JsonValue> {
    use fluree_db_iceberg::config::CatalogConfig;
    use fluree_db_iceberg::IcebergGsConfig;
    use fluree_db_query::r2rml::R2rmlProvider;

    // Parse the stored config for source metadata (auth is never emitted).
    let cfg = IcebergGsConfig::from_json(&record.config).ok();

    // Resolve the compiled mapping (best-effort). A plain Iceberg source with no
    // R2RML mapping yields no classes/properties but still lists its table.
    let provider = crate::graph_source::FlureeR2rmlProvider::new(fluree);
    let mapping = provider
        .compiled_mapping(&record.graph_source_id, None)
        .await
        .ok();

    let mut meta = VirtualSourceMeta {
        source_type: graph_source_type_label(&record.source_type),
        ..Default::default()
    };

    // Distinct tables: union of the mapping's tables and the config's own table.
    // An `rr:sqlQuery` map reads its `FROM` table: list (and count) that, never
    // the query's alias.
    let mut tables: Vec<String> = mapping
        .as_deref()
        .map(mapping_source_tables)
        .unwrap_or_default();
    if let Some(cfg) = cfg.as_ref() {
        meta.model = cfg.model.clone();
        meta.default_allow = cfg.default_allow;
        match &cfg.catalog {
            CatalogConfig::Rest {
                catalog_type,
                uri,
                warehouse,
                ..
            } => {
                meta.catalog_type = Some(catalog_type.clone());
                meta.catalog_uri = Some(uri.clone());
                meta.warehouse = warehouse.clone();
            }
            CatalogConfig::Direct { table_location } => {
                meta.table_location = Some(table_location.clone());
            }
            CatalogConfig::Glue { .. } => {
                meta.catalog_type = Some("glue".to_string());
                meta.catalog_uri = Some(cfg.catalog.catalog_label().to_string());
            }
            CatalogConfig::S3Tables { .. } => {
                meta.catalog_type = Some("s3tables".to_string());
                meta.catalog_uri = Some(cfg.catalog.catalog_label().to_string());
            }
        }
        // A mapped source's own `table` may be the placeholder a mapping-defined
        // source records; its tables are the mapping's, so never list (or ask the
        // catalog about) the placeholder.
        let id = cfg.table.identifier();
        let placeholder =
            cfg.mapping.is_some() && id == fluree_db_iceberg::config::MAPPING_DEFINED_TABLE;
        if !id.is_empty() && !placeholder && !tables.contains(&id) {
            tables.push(id);
        }
    }
    tables.sort();
    tables.dedup();
    meta.tables = tables.clone();

    // Best-effort per-table row counts + snapshot id via Iceberg metadata only
    // (loadTable snapshot summary, else the cached manifest-list totals — reads
    // no manifest/Parquet data). A single
    // shared catalog client + bounded concurrency replaces the old serial,
    // client-per-table loop; the fetch is time-boxed so a slow / offline
    // catalog degrades counts to empty (and snapshot to `None`) while the schema
    // (classes/properties, derived from the mapping) still renders on time. The
    // box is one deadline applied to each step, not to the whole fetch, so a
    // step that overruns loses only its own table's count.
    let budget_ms = info_count_budget_ms();
    let fetched = match cfg.as_ref() {
        Some(cfg) if budget_ms > 0 => {
            let deadline =
                tokio::time::Instant::now() + std::time::Duration::from_millis(budget_ms);
            fetch_virtual_table_row_counts(fluree, record, cfg, &tables, deadline).await
        }
        _ => VirtualTableCounts::default(),
    };
    let counts = fetched.counts;
    if meta.snapshot_id.is_none() {
        meta.snapshot_id = fetched.snapshot_id;
    }
    meta.mor_approximate_tables = fetched.mor_approximate_tables;
    meta.table_columns = fetched.table_columns;

    Ok(build_virtual_ledger_info(record, mapping.as_deref(), &meta, &counts).into_json())
}

/// [`build_graph_source_info`] for a Delta source: the structure from its
/// mapping, as for Iceberg, and each table's row count from the log of its
/// latest version (the live files' recorded counts; no data file is read). A
/// table whose files carry deletion vectors reports that count as an upper
/// bound (`mor-approximate-tables`). Each table's fetch is boxed by the same
/// deadline as Iceberg's ([`info_count_budget_ms`]); one that fails or overruns
/// loses only its own count. `snapshot` is the table's version when the source
/// reads one table, and unset otherwise: its tables version independently.
#[cfg(feature = "delta")]
async fn build_delta_virtual_info(
    fluree: &crate::Fluree,
    record: &GraphSourceRecord,
) -> crate::Result<JsonValue> {
    use fluree_db_query::r2rml::R2rmlProvider;
    use futures::StreamExt;

    let cfg = fluree_db_delta::DeltaGsConfig::from_json(&record.config).ok();
    let provider = crate::graph_source::FlureeR2rmlProvider::new(fluree);
    let mapping = provider
        .compiled_mapping(&record.graph_source_id, None)
        .await
        .ok();

    let mut meta = VirtualSourceMeta {
        source_type: graph_source_type_label(&record.source_type),
        ..Default::default()
    };
    if let Some(cfg) = &cfg {
        meta.model = cfg.model.clone();
        meta.default_allow = cfg.default_allow;
        meta.table_location = cfg.root.clone();
    }
    let mut tables: Vec<String> = mapping
        .as_deref()
        .map(mapping_source_tables)
        .unwrap_or_default();
    tables.sort();
    tables.dedup();
    meta.tables = tables.clone();

    let mut counts = HashMap::new();
    let budget_ms = info_count_budget_ms();
    let source = match crate::graph_source::delta::DeltaSource::open(record) {
        Ok(source) => Some(source),
        Err(e) => {
            tracing::debug!(
                graph_source_id = %record.graph_source_id,
                error = %e,
                "info: Delta source config unreadable; omitting row counts"
            );
            None
        }
    };
    if let Some(source) = source.as_ref().filter(|_| budget_ms > 0) {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(budget_ms);
        // Owned names: a stream over borrowed ones makes this future one the
        // server's handlers cannot prove `Send`.
        let facts: Vec<Option<DeltaTableFacts>> = futures::stream::iter(tables.iter().cloned())
            .map(|table| async move { delta_table_facts(fluree, source, &table, deadline).await })
            .buffered(INFO_COUNT_FETCH_CONCURRENCY)
            .collect()
            .await;
        for (table, facts) in tables.iter().zip(facts) {
            let Some(facts) = facts else {
                continue;
            };
            if tables.len() == 1 {
                meta.snapshot_id = i64::try_from(facts.version).ok();
            }
            meta.table_columns.insert(table.clone(), facts.columns);
            let Some(logged) = facts.rows else {
                continue;
            };
            let Ok(rows) = i64::try_from(logged.rows) else {
                continue;
            };
            counts.insert(table.clone(), rows);
            if logged.deletion_vectors {
                meta.mor_approximate_tables.push(table.clone());
            }
        }
    }

    Ok(build_virtual_ledger_info(record, mapping.as_deref(), &meta, &counts).into_json())
}

/// What `info` reads of one Delta table's latest version.
#[cfg(feature = "delta")]
struct DeltaTableFacts {
    version: u64,
    /// `None` when the log records no count, or reading it failed or overran.
    rows: Option<fluree_db_delta::LoggedRows>,
    columns: VirtualTableColumns,
}

/// One table's [`DeltaTableFacts`], or `None` when its latest version could
/// not be read by `deadline`.
#[cfg(feature = "delta")]
async fn delta_table_facts(
    fluree: &crate::Fluree,
    source: &crate::graph_source::delta::DeltaSource,
    table: &str,
    deadline: tokio::time::Instant,
) -> Option<DeltaTableFacts> {
    let snapshot = match tokio::time::timeout_at(deadline, source.latest(fluree, table)).await {
        Ok(Ok(snapshot)) => snapshot,
        Ok(Err(e)) => {
            tracing::debug!(table, error = %e, "info: Delta table unreadable; no row count");
            return None;
        }
        Err(_) => {
            tracing::debug!(
                table,
                "info: Delta table version overran the budget; no row count"
            );
            return None;
        }
    };
    let rows = match tokio::time::timeout_at(deadline, snapshot.logged_rows()).await {
        Ok(Ok(rows)) => rows,
        Ok(Err(e)) => {
            tracing::debug!(table, error = %e, "info: Delta row count unreadable");
            None
        }
        Err(_) => {
            tracing::debug!(table, "info: Delta row count overran the budget");
            None
        }
    };
    Some(DeltaTableFacts {
        version: snapshot.version(),
        rows,
        columns: delta_table_columns(&snapshot.columns()),
    })
}

/// What a Delta table's schema says about its keys and nulls, for the virtual
/// counts ([`VirtualTableColumns`]). A column the schema declares not nullable
/// holds no null: Delta writers enforce it, and the scan path's exact count
/// relies on the same rule ([`fluree_db_delta::DeltaSnapshot::exact_row_count`]).
/// Delta declares no keys.
#[cfg(feature = "delta")]
fn delta_table_columns(
    columns: &[(String, Option<fluree_db_tabular::FieldType>, bool)],
) -> VirtualTableColumns {
    let mut out = VirtualTableColumns::default();
    for (name, field_type, nullable) in columns {
        if fluree_db_r2rml::mapping::usable_in_key(field_type.as_ref()) {
            out.key_usable.insert(name.clone());
        }
        if !nullable {
            out.non_null.insert(name.clone());
        }
    }
    out
}

// ============================================================================
// Stats rendering helpers
// ============================================================================

/// Decode graph-scoped property stats with IRI compaction.
///
/// Uses the `BinaryIndexStore` to resolve p_id -> predicate IRI.
fn decode_graph_property_stats(
    properties: &[GraphPropertyStatEntry],
    compactor: &IriCompactor,
    schema_index: &SchemaIndex,
    store: Option<&BinaryIndexStore>,
    runtime_small_dicts: Option<&RuntimeSmallDicts>,
    include_datatypes: bool,
    include_estimates: bool,
) -> Result<BTreeMap<String, PropertyStat>> {
    let mut result = BTreeMap::new();

    for entry in properties {
        // Resolve p_id to IRI via the binary index store
        let full_iri = store
            .and_then(|store| store.resolve_predicate_iri(entry.p_id))
            .map(str::to_string)
            .or_else(|| {
                runtime_small_dicts
                    .and_then(|dicts| dicts.predicate_sid(RuntimePredicateId::from_u32(entry.p_id)))
                    .and_then(|sid| compactor.decode_sid(sid).ok())
            });
        let Some(full_iri) = full_iri else {
            tracing::debug!(
                p_id = entry.p_id,
                "skipping unknown predicate in graph stats"
            );
            continue;
        };
        let compacted = compactor.compact_vocab_iri(&full_iri);

        // Try to find the SID for schema lookups
        let sid_for_schema = compactor.try_encode_iri(&full_iri);

        // `datatypes` present only when requested (matches historic omit-vs-emit).
        let datatypes = include_datatypes.then(|| {
            entry
                .datatypes
                .iter()
                .map(|(tag, count)| (datatype_display_string(*tag), Some(*count as i64)))
                .collect::<BTreeMap<String, Option<i64>>>()
        });

        let (ndv_values, ndv_subjects, selectivity_value, selectivity_subject) =
            if include_estimates {
                (
                    Some(entry.ndv_values),
                    Some(entry.ndv_subjects),
                    Some(compute_selectivity(entry.count, entry.ndv_values)),
                    Some(compute_selectivity(entry.count, entry.ndv_subjects)),
                )
            } else {
                (None, None, None, None)
            };

        // sub-property-of from schema hierarchy (empty vec is skipped on serialize).
        let sub_property_of = sid_for_schema
            .as_ref()
            .and_then(|sid| schema_index.get(sid))
            .map(|schema_info| {
                schema_info
                    .parent_props
                    .iter()
                    .filter_map(|parent_sid| {
                        compactor
                            .decode_sid(parent_sid)
                            .ok()
                            .map(|iri| compactor.compact_vocab_iri(&iri))
                    })
                    .collect::<Vec<String>>()
            })
            .unwrap_or_default();

        result.insert(
            compacted,
            PropertyStat {
                count: Some(entry.count as i64),
                count_upper_bound: None,
                last_modified_t: Some(entry.last_modified_t),
                datatypes,
                ndv_values,
                ndv_subjects,
                selectivity_value,
                selectivity_subject,
                sub_property_of,
            },
        );
    }

    Ok(result)
}

/// Decode class statistics with IRI compaction, including types/langs/ref-classes.
fn decode_class_stats(
    classes: Option<&[ClassStatEntry]>,
    compactor: &IriCompactor,
    schema_index: &SchemaIndex,
) -> Result<BTreeMap<String, ClassInfo>> {
    let mut result = BTreeMap::new();

    let Some(classes) = classes else {
        return Ok(result);
    };

    for entry in classes {
        let iri = compactor
            .decode_sid(&entry.class_sid)
            .map_err(|e| match e {
                crate::format::FormatError::UnknownNamespace(code) => {
                    LedgerInfoError::UnknownNamespace(code)
                }
                _ => LedgerInfoError::Storage(e.to_string()),
            })?;
        let compacted = compactor.compact_vocab_iri(&iri);

        // subclass-of from schema hierarchy (empty vec is skipped on serialize).
        let subclass_of = schema_index
            .get(&entry.class_sid)
            .map(|schema_info| {
                schema_info
                    .subclass_of
                    .iter()
                    .filter_map(|parent_sid| {
                        compactor
                            .decode_sid(parent_sid)
                            .ok()
                            .map(|iri| compactor.compact_vocab_iri(&iri))
                    })
                    .collect::<Vec<String>>()
            })
            .unwrap_or_default();

        // Decode class->property stats with types/langs/ref-classes.
        let mut properties: BTreeMap<String, PropertyInfo> = BTreeMap::new();
        let mut property_list: Vec<String> = Vec::new();

        for usage in &entry.properties {
            let prop_iri = compactor
                .decode_sid(&usage.property_sid)
                .map_err(|e| match e {
                    crate::format::FormatError::UnknownNamespace(code) => {
                        LedgerInfoError::UnknownNamespace(code)
                    }
                    _ => LedgerInfoError::Storage(e.to_string()),
                })?;
            let prop_compacted = compactor.compact_vocab_iri(&prop_iri);
            property_list.push(prop_compacted.clone());

            // types: per-datatype counts
            let types: BTreeMap<String, Option<i64>> = usage
                .datatypes
                .iter()
                .map(|&(tag, count)| (datatype_display_string(tag), Some(count as i64)))
                .collect();

            // langs: per-language-tag counts
            let langs: BTreeMap<String, i64> = usage
                .langs
                .iter()
                .map(|(lang, count)| (lang.clone(), *count as i64))
                .collect();

            // ref-classes: per-target-class ref counts
            let mut ref_classes: BTreeMap<String, Option<i64>> = BTreeMap::new();
            for rc in &usage.ref_classes {
                let class_iri = compactor.decode_sid(&rc.class_sid).map_err(|e| match e {
                    crate::format::FormatError::UnknownNamespace(code) => {
                        LedgerInfoError::UnknownNamespace(code)
                    }
                    _ => LedgerInfoError::Storage(e.to_string()),
                })?;
                let class_compacted = compactor.compact_vocab_iri(&class_iri);
                ref_classes.insert(class_compacted, Some(rc.count as i64));
            }

            properties.insert(
                prop_compacted,
                PropertyInfo {
                    types,
                    langs,
                    ref_classes,
                    ref_classes_upper_bound: BTreeMap::new(),
                },
            );
        }

        result.insert(
            compacted,
            ClassInfo {
                count: Some(entry.count as i64),
                count_upper_bound: None,
                subclass_of,
                properties,
                // Native always emits `property-list` (possibly empty).
                property_list: Some(property_list),
            },
        );
    }

    Ok(result)
}

// ============================================================================
// Utility helpers
// ============================================================================

/// Convert a ValueTypeTag raw u8 to a display string suitable for JSON keys.
///
/// Special-cases `JSON_LD_ID` (16) -> `"@id"`. All others use the standard
/// `ValueTypeTag::Display` implementation (e.g., `"xsd:string"`).
fn datatype_display_string(tag: u8) -> String {
    if tag == ValueTypeTag::JSON_LD_ID.as_u8() {
        "@id".to_string()
    } else if tag == ValueTypeTag::VECTOR.as_u8() {
        "@vector".to_string()
    } else if tag == ValueTypeTag::FULL_TEXT.as_u8() {
        "@fulltext".to_string()
    } else {
        ValueTypeTag::from_u8(tag).to_string()
    }
}

/// Compute selectivity: ceil(count/ndv), minimum 1, as INTEGER.
fn compute_selectivity(count: u64, ndv: u64) -> u64 {
    if ndv == 0 {
        1
    } else {
        ((count as f64 / ndv as f64).ceil() as u64).max(1)
    }
}

/// Parse a pre-index stats manifest (JSON) into `GraphStatsEntry` entries.
pub fn parse_pre_index_manifest(bytes: &[u8]) -> std::result::Result<Vec<GraphStatsEntry>, String> {
    let json: JsonValue =
        serde_json::from_slice(bytes).map_err(|e| format!("invalid JSON: {e}"))?;

    let graphs_arr = json
        .get("graphs")
        .and_then(|v| v.as_array())
        .ok_or_else(|| "missing 'graphs' array".to_string())?;

    let mut entries = Vec::with_capacity(graphs_arr.len());
    for g in graphs_arr {
        let g_id = g
            .get("g_id")
            .and_then(serde_json::Value::as_u64)
            .ok_or_else(|| "missing g_id".to_string())? as GraphId;
        let flakes = g
            .get("flakes")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0);
        let size = g
            .get("size")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0);

        let props_arr = g
            .get("properties")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();

        let mut properties = Vec::with_capacity(props_arr.len());
        for p in &props_arr {
            let p_id = p
                .get("p_id")
                .and_then(serde_json::Value::as_u64)
                .ok_or_else(|| "missing p_id".to_string())? as u32;
            let count = p
                .get("count")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(0);
            let ndv_values = p
                .get("ndv_values")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(0);
            let ndv_subjects = p
                .get("ndv_subjects")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(0);
            let last_modified_t = p
                .get("last_modified_t")
                .and_then(serde_json::Value::as_i64)
                .unwrap_or(0);

            let dt_arr = p
                .get("datatypes")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            let datatypes: Vec<(u8, u64)> = dt_arr
                .iter()
                .filter_map(|pair| {
                    let arr = pair.as_array()?;
                    if arr.len() == 2 {
                        Some((arr[0].as_u64()? as u8, arr[1].as_u64()?))
                    } else {
                        None
                    }
                })
                .collect();

            properties.push(GraphPropertyStatEntry {
                p_id,
                count,
                ndv_values,
                ndv_subjects,
                last_modified_t,
                observed_datatypes: fluree_db_core::PropertyStatEntry::tags_of(&datatypes),
                historical_datatypes: Vec::new(),
                integers: None,
                values: None,
                datatypes,
            });
        }

        entries.push(GraphStatsEntry {
            g_id,
            flakes,
            size,
            properties: properties.into(),
            classes: None,
        });
    }

    Ok(entries)
}

// ============================================================================
// LedgerInfoBuilder
// ============================================================================

use crate::{ApiError, Fluree};

/// Builder for retrieving comprehensive ledger metadata.
///
/// Created via [`Fluree::ledger_info()`]. Provides a fluent API for configuring
/// and executing ledger info requests.
///
/// # Example
///
/// ```ignore
/// let info = fluree.ledger_info("mydb:main")
///     .with_context(&context)
///     .for_graph("default")
///     .execute()
///     .await?;
/// ```
pub struct LedgerInfoBuilder<'a> {
    fluree: &'a Fluree,
    ledger_id: String,
    context: Option<&'a JsonValue>,
    options: LedgerInfoOptions,
}

/// T1.2 routing decision (pure): serve `/info` stats from the metadata-only
/// graph-source path — not native full-stats — iff the id resolves to an **empty
/// genesis ledger shell** (`ledger_t == 0`) **AND** a graph source is registered
/// under it. That is the shape of a virtual (query-in-place) Iceberg/R2RML
/// dataset: an empty native shell whose data lives in the backing tables. Native
/// full-stats over such a shell federates into a full-table scan of every backing
/// table — the `get_data_model` 900s runaway. The empty-shell gate keeps a real
/// native ledger (`t > 0`), a non-graph-source id, and the exotic hybrid that has
/// BOTH committed flakes AND graph sources all on the complete native path, so
/// nothing is under-reported.
const fn serve_virtual_stats_from_metadata(ledger_t: i64, graph_source_registered: bool) -> bool {
    ledger_t == 0 && graph_source_registered
}

/// Env switch for per-member `/info` routing (item 14, C1 residual). Default ON.
/// With it on, a graph-source-registered ledger serves its virtual (manifest-
/// backed) stats regardless of the native ledger's `t`: an empty shell (`t == 0`)
/// serves virtual-only (`serve_virtual_stats_from_metadata`, unchanged), and a
/// **hybrid** (`t > 0` with a registered graph source) MERGES the native members
/// with the graph-source member instead of taking the native-only path — so
/// `get_data_model` no longer loses the virtual model the moment the shell crosses
/// `t > 0`. Set to a falsy value (`0`/`false`/`off`/`no`) to restore the strict
/// `t == 0`-only reroute (a hybrid then takes the native path, the prior behavior).
const INFO_MEMBER_ROUTING_ENV: &str = "FLUREE_R2RML_INFO_MEMBER_ROUTING";

fn info_member_routing_enabled() -> bool {
    info_member_routing_from_env(std::env::var(INFO_MEMBER_ROUTING_ENV).ok().as_deref())
}

/// Pure default-ON parse (split out from [`info_member_routing_enabled`] so it is
/// unit-testable without mutating the shared process environment): absent or any
/// non-falsy value is ON; `0`/`false`/`off`/`no` (case-insensitive, trimmed) is OFF.
fn info_member_routing_from_env(value: Option<&str>) -> bool {
    !matches!(
        value.map(|v| v.trim().to_ascii_lowercase()).as_deref(),
        Some("0" | "false" | "off" | "no")
    )
}

/// Merge a graph-source (virtual) `LedgerInfo` into the native one for a **hybrid**
/// ledger — committed native data (`t > 0`) that ALSO has a registered graph
/// source. The native ledger/commit/index/`t` metadata is authoritative and kept;
/// the graph-source member's `classes`/`properties` are overlaid by (compacted)
/// IRI — the graph source is authoritative for the classes it maps, so it wins a
/// key collision — while native-only classes/properties are preserved (a union,
/// never a sum, so a shared IRI is never double-counted). The virtual `source`
/// block (snapshot id + per-table counts) is attached so the hybrid is marked
/// virtual-backed while still reporting its native members. Top-level
/// `stats.flakes`/`size` stay native (the native ledger's own totals; per-class
/// virtual counts carry the graph-source detail).
fn merge_virtual_into_native(mut native: LedgerInfo, virt: LedgerInfo) -> LedgerInfo {
    for (iri, class) in virt.stats.classes {
        native.stats.classes.insert(iri, class);
    }
    for (iri, prop) in virt.stats.properties {
        native.stats.properties.insert(iri, prop);
    }
    native.source = virt.source;
    native
}

impl<'a> LedgerInfoBuilder<'a> {
    /// Create a new builder (called by `Fluree::ledger_info()`).
    pub(crate) fn new(fluree: &'a Fluree, ledger_id: String) -> Self {
        Self {
            fluree,
            ledger_id,
            context: None,
            options: LedgerInfoOptions::default(),
        }
    }

    /// Set the JSON-LD context for IRI compaction in stats.
    pub fn with_context(mut self, context: &'a JsonValue) -> Self {
        self.context = Some(context);
        self
    }

    /// Include datatype breakdowns under `stats.properties[*]`.
    pub fn with_property_datatypes(mut self, enabled: bool) -> Self {
        self.options.include_property_datatypes = enabled;
        self
    }

    /// Include index-derived NDV/selectivity estimates under `stats.properties[*]`.
    ///
    /// These estimates are only as current as the last index refresh.
    pub fn with_property_estimates(mut self, enabled: bool) -> Self {
        self.options.include_property_estimates = enabled;
        self
    }

    /// Toggle the heavier full novelty-aware property/class detail path.
    ///
    /// Enabled by default for `ledger_info()`. Disable this only when you
    /// explicitly want the lighter fast novelty-aware merge.
    ///
    /// Note: this does NOT override `include_property_datatypes` — set that
    /// independently via [`with_property_datatypes`](Self::with_property_datatypes).
    pub fn with_realtime_property_details(mut self, enabled: bool) -> Self {
        self.options.realtime_property_details = enabled;
        self
    }

    /// Select which graph to scope stats to by well-known name.
    ///
    /// - `"default"` -> default graph (g_id = 0)
    /// - `"txn-meta"` -> transaction metadata graph (g_id = 1)
    /// - `"config"` -> ledger config graph (g_id = 2)
    /// - Any other string is tried as a graph IRI
    pub fn for_graph(mut self, name: &str) -> Self {
        self.options.graph = GraphSelector::ByName(name.to_string());
        self
    }

    /// Select which graph to scope stats to by IRI.
    pub fn for_graph_iri(mut self, iri: &str) -> Self {
        self.options.graph = GraphSelector::ByIri(iri.to_string());
        self
    }

    /// Select which graph to scope stats to by numeric graph ID.
    pub fn for_g_id(mut self, g_id: GraphId) -> Self {
        self.options.graph = GraphSelector::ById(g_id);
        self
    }

    /// Execute the ledger info request.
    pub async fn execute(self) -> crate::Result<JsonValue> {
        // A committed ledger takes the native path (shape/value-identical output;
        // the typed refactor re-emits nested stats-map keys in sorted order —
        // same keys/values, no consumer parses positionally). When
        // the id is not a committed ledger, fall back to a graph-source lookup so
        // a virtual (query-in-place) R2RML/Iceberg dataset returns real
        // classes/properties/counts derived from metadata rather than a stub.
        let ledger = match self.fluree.ledger(&self.ledger_id).await {
            Ok(ledger) => ledger,
            Err(e) if e.is_not_found() => {
                if let Ok(Some(gs)) = self
                    .fluree
                    .nameservice()
                    .lookup_graph_source(&self.ledger_id)
                    .await
                {
                    // NOTE(perf, PR-8 catalog floor): this virtual branch
                    // bypasses the leaflet-cache response memoization below, so
                    // every call (e.g. MCP `get_data_model`) redoes the budgeted
                    // loadTable count fan-out. Bounded + low-traffic today;
                    // fold into the response cache keyed on the graph-source
                    // fingerprint + snapshot when the catalog floor lands.
                    return build_graph_source_info(self.fluree, &gs).await;
                }
                return Err(e);
            }
            Err(e) => return Err(e),
        };

        // Per-member routing (item 14, C1 residual). A graph-source-registered
        // ledger serves its virtual (manifest-backed) stats regardless of the native
        // `t`, so `/info` (e.g. MCP `get_data_model`) reads counts from Iceberg
        // manifests + the mapping instead of scanning every backing table (the 900s
        // runaway) — and no longer loses that model the moment an empty shell crosses
        // `t > 0`. T1.2 (`t == 0`) serves virtual-only; a HYBRID (`t > 0` + a graph
        // source) MERGES the native members with the graph-source member. The lookup
        // runs only when it can change the result — `t == 0`, OR member routing is on
        // — so the pure native hot path is untouched; any lookup/build failure falls
        // through to native (fail-safe). Gated by `FLUREE_R2RML_INFO_MEMBER_ROUTING`
        // (default on): with it off, only the `t == 0` reroute fires (prior behavior).
        let member_routing = info_member_routing_enabled();
        let graph_source = if ledger.t() == 0 || member_routing {
            self.fluree
                .nameservice()
                .lookup_graph_source(&self.ledger_id)
                .await
                .ok()
                .flatten()
        } else {
            None
        };
        if let Some(gs) = graph_source {
            if serve_virtual_stats_from_metadata(ledger.t(), true) {
                // Empty shell: the graph source IS the dataset (no native members).
                return build_graph_source_info(self.fluree, &gs).await;
            }
            if member_routing {
                // Hybrid (t > 0 + a graph source): build both members and merge, so
                // the native members keep the native path and the graph-source member
                // is served from manifest-backed counts. Bypasses the response cache
                // (hybrids are rare); reuses the same native builder the cache path
                // uses below.
                let storage = self
                    .fluree
                    .backend()
                    .admin_storage_cloned()
                    .ok_or_else(|| {
                        ApiError::config("ledger_info requires a managed storage backend")
                    })?;
                let native_json = build_ledger_info_with_options(
                    &ledger,
                    &storage,
                    self.context,
                    self.options.clone(),
                )
                .await
                .map_err(|e| ApiError::internal(format!("ledger_info failed: {e}")))?;
                let virtual_json = build_graph_source_info(self.fluree, &gs).await?;
                // Best-effort typed merge; on any deserialize failure prefer the
                // virtual model (it carries the authoritative graph-source classes
                // item 14 needs — the native-only response was the bug being fixed).
                return Ok(
                    match (
                        serde_json::from_value::<LedgerInfo>(native_json),
                        serde_json::from_value::<LedgerInfo>(virtual_json.clone()),
                    ) {
                        (Ok(native), Ok(virt)) => {
                            merge_virtual_into_native(native, virt).into_json()
                        }
                        _ => virtual_json,
                    },
                );
            }
        }

        // Optional API-level cache: when ledger caching is enabled, a global LeafletCache
        // exists with a single memory budget (TinyLFU). We store ledger-info response
        // blobs there keyed by (ledger_id, commit_t, index_t, opts, context-hash).
        if let Some(cache) = self
            .fluree
            .ledger_manager()
            .and_then(|mgr| mgr.leaflet_cache())
        {
            let commit_t = ledger.t();
            let index_t = ledger.snapshot.t;
            let index_id = ledger
                .head_index_id
                .as_ref()
                .map(std::string::ToString::to_string)
                .or_else(|| {
                    ledger
                        .ns_record
                        .as_ref()
                        .and_then(|r| r.index_head_id.as_ref())
                        .map(std::string::ToString::to_string)
                })
                .unwrap_or_default();

            let ctx_hash: u64 = match self.context {
                Some(ctx) => {
                    // Stable key across calls: hash the canonical JSON bytes.
                    // This is cheap relative to the novelty merge work we’re caching.
                    let bytes = serde_json::to_vec(ctx).unwrap_or_default();
                    let mut h = std::collections::hash_map::DefaultHasher::new();
                    use std::hash::Hasher;
                    h.write(&bytes);
                    h.finish()
                }
                None => 0,
            };

            let graph_key = match &self.options.graph {
                GraphSelector::Default => "default".to_string(),
                GraphSelector::ById(id) => format!("gid:{id}"),
                GraphSelector::ByIri(iri) => format!("iri:{iri}"),
                GraphSelector::ByName(name) => format!("name:{name}"),
            };

            let key_str = format!(
                "ledger-info:{}:{}:{}:{}:{}:{}:{}:{}:{}",
                self.ledger_id,
                commit_t,
                index_t,
                index_id,
                self.options.realtime_property_details as u8,
                self.options.include_property_datatypes as u8,
                self.options.include_property_estimates as u8,
                graph_key,
                ctx_hash
            );
            let cache_key = xxh3_128(key_str.as_bytes());

            if let Some(bytes) = cache.get_ledger_info(cache_key) {
                if let Ok(json) = serde_json::from_slice::<JsonValue>(&bytes) {
                    return Ok(json);
                }
            }

            let storage = self
                .fluree
                .backend()
                .admin_storage_cloned()
                .ok_or_else(|| {
                    ApiError::config("ledger_info requires a managed storage backend")
                })?;
            let json =
                build_ledger_info_with_options(&ledger, &storage, self.context, self.options)
                    .await
                    .map_err(|e| ApiError::internal(format!("ledger_info failed: {e}")))?;

            if let Ok(vec) = serde_json::to_vec(&json) {
                cache.insert_ledger_info(cache_key, vec.into());
            }

            return Ok(json);
        }

        let storage = self
            .fluree
            .backend()
            .admin_storage_cloned()
            .ok_or_else(|| ApiError::config("ledger_info requires a managed storage backend"))?;
        build_ledger_info_with_options(&ledger, &storage, self.context, self.options)
            .await
            .map_err(|e| ApiError::internal(format!("ledger_info failed: {e}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pins redaction of every secret-bearing key the CLI writes into
    /// `.fluree/config.toml` (`RemoteAuth` in fluree-db-nameservice-sync) —
    /// that struct and `SECRET_CONFIG_KEYS` live in different crates with
    /// nothing else tying them together, so this test is the tie: a new
    /// credential field on `RemoteAuth` must be added to the list AND here,
    /// or `fluree config list` leaks it on the next release.
    #[test]
    fn redacts_every_cli_config_credential_key() {
        let mut config = serde_json::json!({
            "remotes": [{
                "name": "origin",
                "auth": {
                    "type": "oidc_device",
                    "token": "live-access-token",
                    "refresh_token": "live-refresh-token",
                    "issuer": "https://stack.example",
                    "client_id": "cli-client"
                }
            }]
        });
        assert!(redact_json_secrets(&mut config));
        let rendered = config.to_string();
        assert!(!rendered.contains("live-access-token"));
        assert!(!rendered.contains("live-refresh-token"));
        // Identifying (non-authenticating) fields survive.
        assert!(rendered.contains("https://stack.example"));
        assert!(rendered.contains("cli-client"));
        assert!(rendered.contains("[redacted]"));
    }

    /// An Entra principal's certificate is stored with its private key, so a
    /// literal one is masked in either spelling; its reference stays readable.
    #[test]
    fn an_azure_client_certificate_is_redacted_and_its_reference_kept() {
        let mut config = serde_json::json!({
            "io": {
                "azure": {
                    "type": "client_certificate",
                    "tenant_id": "tenant",
                    "client_id": "app",
                    "certificate": "pem-with-private-key"
                }
            },
            "azure_client_certificate": "flat-pem-with-private-key",
            "other": { "certificate": { "secret_ref": "fsec:v1:sm:u:c:cert" } }
        });
        assert!(redact_json_secrets(&mut config));
        let rendered = config.to_string();
        assert!(!rendered.contains("pem-with-private-key"));
        assert!(rendered.contains("fsec:v1:sm:u:c:cert"));
        assert!(rendered.contains("\"client_id\":\"app\""));
    }

    /// A certificate under a name of no list, such as a flat
    /// `client_certificate`, is masked by its suffix alone.
    #[test]
    fn a_certificate_key_is_secret_by_its_suffix() {
        assert!(crate::is_secret_config_key("client_certificate"));
        assert!(crate::is_secret_config_key("Signing_Certificate"));
        assert!(!crate::is_secret_config_key("certificate_url"));
        let mut config = serde_json::json!({"client_certificate": "pem-with-private-key"});
        assert!(redact_json_secrets(&mut config));
        assert!(!config.to_string().contains("pem-with-private-key"));
    }

    /// The credential-family suffix rule: token-ish keys nobody thought to
    /// enumerate must redact by default, while identifying keys that merely
    /// *mention* tokens (endpoints) survive.
    #[test]
    fn credential_family_suffixes_redact_by_default() {
        let mut config = serde_json::json!({
            "id_token": "leak-1",
            "access_token": "leak-2",
            "bearer_token": "leak-3",
            "api_secret": "leak-4",
            "admin_password": "leak-5",
            "token_url": "https://idp.example/oauth2/token"
        });
        assert!(redact_json_secrets(&mut config));
        let rendered = config.to_string();
        for leak in ["leak-1", "leak-2", "leak-3", "leak-4", "leak-5"] {
            assert!(!rendered.contains(leak), "{leak} survived redaction");
        }
        assert!(rendered.contains("https://idp.example/oauth2/token"));
    }

    /// T1.2 routing predicate — the empty-shell gate that decides native
    /// full-stats vs the metadata-only graph-source path. Covers the team-lead's
    /// (a)/(b)/(e) cases as a truth table (the wiring in `execute` then does the
    /// async graph-source lookup only when the shell qualifies).
    #[test]
    fn serve_virtual_stats_only_for_empty_shell_graph_source() {
        // (a) empty genesis shell (t==0) + a registered graph source = a virtual
        // dataset → metadata path (fixes the get_data_model runaway).
        assert!(serve_virtual_stats_from_metadata(0, true));
        // (b) pure native ledger (no graph source) → native full-stats, unchanged.
        assert!(!serve_virtual_stats_from_metadata(0, false));
        assert!(!serve_virtual_stats_from_metadata(42, false));
        // (e) hybrid: a ledger with committed native data (t>0) that ALSO has a
        // graph source registered. This predicate stays `false` (it gates the
        // virtual-ONLY reroute); item 14's `execute` routing now handles the hybrid
        // separately when `info_member_routing_enabled()` — see
        // `merge_virtual_into_native_unions_classes_graph_source_wins`.
        assert!(!serve_virtual_stats_from_metadata(42, true));
    }

    /// Item 14 switch: default ON, only explicit falsy values turn it off (so a
    /// hybrid keeps serving its virtual model by default; an operator can revert to
    /// the strict `t == 0` reroute with `FLUREE_R2RML_INFO_MEMBER_ROUTING=0`).
    #[test]
    fn info_member_routing_default_on_and_falsy_off() {
        assert!(info_member_routing_from_env(None), "absent → default on");
        for on in ["1", "true", "on", "yes", "whatever"] {
            assert!(info_member_routing_from_env(Some(on)), "{on:?} → on");
        }
        for off in ["0", "false", "OFF", " no ", "No"] {
            assert!(!info_member_routing_from_env(Some(off)), "{off:?} → off");
        }
    }

    /// Item 14 hybrid merge: native members keep the native path (native-only
    /// classes/properties + native ledger/commit metadata preserved) while the
    /// graph-source member's classes are overlaid by IRI — the graph source wins a
    /// shared IRI (a UNION, never a SUM, so no double-count) and its `source` block
    /// (snapshot + counts) is attached.
    #[test]
    fn merge_virtual_into_native_unions_classes_graph_source_wins() {
        use serde_json::json;
        let native: LedgerInfo = serde_json::from_value(json!({
            "ledger": {"alias":"ds","t":7,"commit-t":7,"index-t":7,"flakes":10,"size":0,
                       "named-graphs":[{"iri":"urn:default","g-id":0,"flakes":10,"size":0}]},
            "graph": "default",
            "stats": {"flakes":10,"size":0,
                      "classes":{"A":{"count":5},"C":{"count":5}},
                      "properties":{"p1":{"count":5}}},
            "commit": null,
            "commitId": "nativecommit"
        }))
        .unwrap();
        let virt: LedgerInfo = serde_json::from_value(json!({
            "ledger_id":"ds","t":42,
            "ledger": {"alias":"ds","t":42,"commit-t":null,"index-t":null,"flakes":300,"size":0,
                       "named-graphs":[{"iri":"urn:default","g-id":0,"flakes":300,"size":0}]},
            "graph": "default",
            "stats": {"flakes":300,"size":0,
                      "classes":{"B":{"count":200},"C":{"count":100}},
                      "properties":{"p2":{"count":200}}},
            "commit": null,
            "source": {"virtual":true,"type":"Iceberg","tables":["t"],"snapshot":42,
                       "table-row-counts":{"t":300}}
        }))
        .unwrap();

        let merged = merge_virtual_into_native(native, virt);
        assert_eq!(
            merged.stats.classes.get("A").and_then(|c| c.count),
            Some(5),
            "native-only class preserved"
        );
        assert_eq!(
            merged.stats.classes.get("B").and_then(|c| c.count),
            Some(200),
            "virtual-only class added"
        );
        assert_eq!(
            merged.stats.classes.get("C").and_then(|c| c.count),
            Some(100),
            "graph source wins the shared IRI (union, not sum — no double-count)"
        );
        assert!(merged.stats.properties.contains_key("p1"));
        assert!(merged.stats.properties.contains_key("p2"));
        assert_eq!(
            merged.commit_id.as_deref(),
            Some("nativecommit"),
            "native ledger metadata authoritative"
        );
        assert_eq!(merged.ledger.t, Some(7), "native ledger t kept");
        assert_eq!(
            merged.source.as_ref().and_then(|s| s.snapshot),
            Some(42),
            "virtual source block attached"
        );
    }

    /// Item 14 MoR rider: a table whose snapshot carries merge-on-read deletes keeps
    /// its (upper-bound) row count but is flagged in `mor-approximate-tables`, so the
    /// `/info` payload is honest rather than silently over-reporting. Consumers that
    /// ignore the new key (all null-safe) are unaffected.
    #[test]
    fn mor_approximate_tables_flag_surfaces_in_source() {
        use serde_json::json;
        let record = virtual_record(&secret_bearing_config());
        let mapping = two_table_mapping();
        let mut counts = HashMap::new();
        counts.insert("openflights.airlines".to_string(), 100);
        let mut meta = iceberg_meta();
        meta.mor_approximate_tables = vec!["openflights.airlines".to_string()];
        let info = serde_json::to_value(build_virtual_ledger_info(
            &record,
            Some(&mapping),
            &meta,
            &counts,
        ))
        .unwrap();
        let source = &info["source"];
        assert_eq!(
            source["table-row-counts"]["openflights.airlines"], 100,
            "the upper-bound count is still reported (flagged, not dropped)"
        );
        assert_eq!(
            source["mor-approximate-tables"],
            json!(["openflights.airlines"]),
            "the MoR table is flagged approximate"
        );
        // A count over a merge-on-read table's rows is only a bound.
        let airline = &info["stats"]["classes"]["http://ex.org/Airline"];
        assert_eq!(airline["count"], JsonValue::Null, "{airline}");
        assert_eq!(airline["count-upper-bound"], 100, "{airline}");
    }

    /// 1528-W1 (/info side): the fail-closed summary classifier must make a table
    /// whose current-snapshot summary carries a garbled or negative delete counter
    /// land in `mor-approximate-tables` (its row count reported as an upper bound),
    /// never silently counted as exact. A clean append snapshot is not flagged.
    /// Exercises the exact predicate `fetch_virtual_table_row_counts` uses.
    #[cfg(feature = "iceberg")]
    #[test]
    fn mor_approximate_count_flags_malformed_summary_counter() {
        fn metadata_with_summary(summary_json: &str) -> fluree_db_iceberg::metadata::TableMetadata {
            let json = format!(
                r#"{{
                  "format-version": 2,
                  "location": "s3://b/t",
                  "last-updated-ms": 0,
                  "last-column-id": 1,
                  "current-snapshot-id": 1,
                  "snapshots": [
                    {{
                      "snapshot-id": 1,
                      "timestamp-ms": 0,
                      "summary": {summary_json}
                    }}
                  ]
                }}"#
            );
            fluree_db_iceberg::metadata::TableMetadata::from_json_str(&json)
                .expect("valid test metadata")
        }

        // Present-but-unparseable counter → flagged (upper bound), not exact.
        let garbled = metadata_with_summary(r#"{"total-delete-files": "garbage"}"#);
        assert!(
            metadata_indicates_mor_approximate_count(&garbled),
            "a malformed delete counter must flag the table as mor-approximate"
        );
        // A negative counter is likewise flagged (fail-closed, not clamp-to-zero).
        let negative = metadata_with_summary(r#"{"total-position-deletes": "-1"}"#);
        assert!(metadata_indicates_mor_approximate_count(&negative));
        // A clean append snapshot (no delete counters) is NOT flagged → exact count.
        let clean = metadata_with_summary(r#"{"total-records": "1000", "operation": "append"}"#);
        assert!(!metadata_indicates_mor_approximate_count(&clean));
    }

    // ------------------------------------------------------------------
    // virtual_table_row_count: summary first, else the manifest list, cached.
    // ------------------------------------------------------------------

    /// A BigQuery-written table: its snapshot summary is only
    /// `{"operation": "overwrite"}`; its manifest list states 2,000,000 rows.
    #[cfg(feature = "iceberg")]
    const BQ_METADATA: &[u8] =
        include_bytes!("../../fluree-db-iceberg/tests/fixtures/bigquery/big.metadata.json");
    #[cfg(feature = "iceberg")]
    const BQ_MANIFEST_LIST: &[u8] =
        include_bytes!("../../fluree-db-iceberg/tests/fixtures/bigquery/big.manifest-list.avro");
    #[cfg(feature = "iceberg")]
    const BQ_ROWS: i64 = 2_000_000;

    /// In-memory storage that counts every read.
    #[cfg(feature = "iceberg")]
    #[derive(Debug, Default)]
    struct CountingStorage {
        files: HashMap<String, bytes::Bytes>,
        reads: std::sync::atomic::AtomicUsize,
    }

    #[cfg(feature = "iceberg")]
    impl CountingStorage {
        fn with_file(path: &str, data: &'static [u8]) -> Arc<Self> {
            let mut files = HashMap::new();
            files.insert(path.to_string(), bytes::Bytes::from_static(data));
            Arc::new(Self {
                files,
                ..Default::default()
            })
        }
        fn reads(&self) -> usize {
            self.reads.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    #[cfg(feature = "iceberg")]
    #[async_trait]
    impl fluree_db_iceberg::SendIcebergStorage for CountingStorage {
        async fn read(&self, path: &str) -> fluree_db_iceberg::Result<bytes::Bytes> {
            self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.files
                .get(path)
                .cloned()
                .ok_or_else(|| fluree_db_iceberg::IcebergError::storage(format!("no {path}")))
        }
        async fn read_range(
            &self,
            path: &str,
            range: std::ops::Range<u64>,
        ) -> fluree_db_iceberg::Result<bytes::Bytes> {
            let data = self.read(path).await?;
            Ok(data.slice(range.start as usize..range.end as usize))
        }
        async fn file_size(&self, path: &str) -> fluree_db_iceberg::Result<u64> {
            Ok(self.read(path).await?.len() as u64)
        }
    }

    #[cfg(feature = "iceberg")]
    fn bq_metadata() -> fluree_db_iceberg::metadata::TableMetadata {
        fluree_db_iceberg::metadata::TableMetadata::from_json(BQ_METADATA).unwrap()
    }

    #[cfg(feature = "iceberg")]
    fn bq_manifest_list_path(metadata: &fluree_db_iceberg::metadata::TableMetadata) -> String {
        metadata
            .current_snapshot()
            .and_then(|s| s.manifest_list_location())
            .unwrap()
            .to_string()
    }

    /// The count `/info` reports for a table, opening `storage` only when the
    /// resolver asks for it; also returns how many times it asked.
    #[cfg(feature = "iceberg")]
    async fn count_with(
        cache: &crate::graph_source::R2rmlCache,
        metadata: &fluree_db_iceberg::metadata::TableMetadata,
        storage: &Arc<CountingStorage>,
    ) -> ((Option<i64>, bool), usize) {
        let opened = std::sync::atomic::AtomicUsize::new(0);
        let summary_rows = crate::graph_source::table_schema_from_metadata(
            &TableIdentifier::new("ns", "t"),
            metadata,
        )
        .unwrap()
        .row_count;
        let out = count_under(
            cache,
            &fluree_db_iceberg::StorageScope::shared(),
            metadata,
            summary_rows,
            storage,
            &opened,
        )
        .await;
        (out, opened.into_inner())
    }

    /// [`count_with`], with the storage plan reading under `scope`.
    #[cfg(feature = "iceberg")]
    async fn count_under(
        cache: &crate::graph_source::R2rmlCache,
        scope: &fluree_db_iceberg::StorageScope,
        metadata: &fluree_db_iceberg::metadata::TableMetadata,
        summary_rows: Option<i64>,
        storage: &Arc<CountingStorage>,
        opened: &std::sync::atomic::AtomicUsize,
    ) -> (Option<i64>, bool) {
        virtual_table_row_count(
            cache,
            "ns.t",
            metadata,
            summary_rows,
            far_deadline(),
            || {
                std::future::ready(Ok::<_, String>((scope.clone(), || {
                    opened.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    std::future::ready(Ok::<_, String>(Arc::clone(storage)))
                })))
            },
        )
        .await
    }

    /// A total read under one storage identity is not served to another: the
    /// cache is keyed by (scope, manifest-list location), as every
    /// location-keyed cache is.
    #[cfg(feature = "iceberg")]
    #[tokio::test]
    async fn virtual_count_cached_under_one_scope_is_not_served_to_another() {
        let metadata = bq_metadata();
        let storage =
            CountingStorage::with_file(&bq_manifest_list_path(&metadata), BQ_MANIFEST_LIST);
        let cache = crate::graph_source::R2rmlCache::with_defaults();
        let opened = std::sync::atomic::AtomicUsize::new(0);
        let a = fluree_db_iceberg::StorageScope::of(&[("kind", "google"), ("principal", "a")]);
        let b = fluree_db_iceberg::StorageScope::of(&[("kind", "google"), ("principal", "b")]);

        let (rows, _) = count_under(&cache, &a, &metadata, None, &storage, &opened).await;
        assert_eq!(rows, Some(BQ_ROWS));
        let (rows, _) = count_under(&cache, &a, &metadata, None, &storage, &opened).await;
        assert_eq!(rows, Some(BQ_ROWS));
        assert_eq!(
            storage.reads(),
            1,
            "the same scope is served from the cache"
        );

        let (rows, _) = count_under(&cache, &b, &metadata, None, &storage, &opened).await;
        assert_eq!(rows, Some(BQ_ROWS));
        assert_eq!(storage.reads(), 2, "another scope reads the list itself");
        assert_eq!(
            opened.into_inner(),
            2,
            "each scope built its own store once"
        );
    }

    /// A count budget no test reaches.
    #[cfg(feature = "iceberg")]
    fn far_deadline() -> tokio::time::Instant {
        tokio::time::Instant::now() + std::time::Duration::from_secs(3600)
    }

    /// A storage plan that is ready at once, whose store never comes: its open
    /// never completes.
    #[cfg(feature = "iceberg")]
    #[allow(clippy::type_complexity)]
    fn never_opens() -> std::future::Ready<
        std::result::Result<
            (
                fluree_db_iceberg::StorageScope,
                fn() -> std::future::Pending<std::result::Result<Arc<CountingStorage>, String>>,
            ),
            String,
        >,
    > {
        std::future::ready(Ok((
            fluree_db_iceberg::StorageScope::shared(),
            std::future::pending,
        )))
    }

    /// A storage plan that never decides (a Google identity proof that hangs).
    #[cfg(feature = "iceberg")]
    #[allow(clippy::type_complexity)]
    fn never_plans() -> std::future::Pending<
        std::result::Result<
            (
                fluree_db_iceberg::StorageScope,
                fn() -> std::future::Pending<std::result::Result<Arc<CountingStorage>, String>>,
            ),
            String,
        >,
    > {
        std::future::pending()
    }

    /// The count budget bounds the storage plan too: a plan that never decides
    /// costs only this table's count, and returns by the deadline.
    #[cfg(feature = "iceberg")]
    #[tokio::test]
    async fn virtual_count_budget_bounds_the_storage_plan() {
        let metadata = bq_metadata();
        let cache = crate::graph_source::R2rmlCache::with_defaults();
        let budget = std::time::Duration::from_millis(50);

        let started = std::time::Instant::now();
        let deadline = tokio::time::Instant::now() + budget;
        let out = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            virtual_table_row_count(&cache, "ns.t", &metadata, None, deadline, never_plans),
        )
        .await
        .expect("the storage plan is bounded by the deadline");
        assert_eq!(out, (None, false), "the overrun omits this table's count");
        let took = started.elapsed();
        assert!(
            took >= budget && took < std::time::Duration::from_secs(5),
            "returned at the deadline, not before it and not long after: {took:?}"
        );
    }

    /// The count budget bounds the manifest-list read and nothing else: a read
    /// that never finishes costs only this table's count, and returns by the
    /// deadline; a count from the summary is kept with the deadline long past.
    #[cfg(feature = "iceberg")]
    #[tokio::test]
    async fn virtual_count_budget_bounds_only_the_manifest_list_read() {
        let metadata = bq_metadata();
        let cache = crate::graph_source::R2rmlCache::with_defaults();
        let budget = std::time::Duration::from_millis(50);

        let started = std::time::Instant::now();
        let deadline = tokio::time::Instant::now() + budget;
        // Bounded here too, so an unbounded read fails this test instead of
        // hanging it.
        let out = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            virtual_table_row_count(&cache, "ns.t", &metadata, None, deadline, never_opens),
        )
        .await
        .expect("the manifest-list read is bounded by the deadline");
        assert_eq!(out, (None, false), "the overrun omits this table's count");
        let took = started.elapsed();
        assert!(
            took >= budget && took < std::time::Duration::from_secs(5),
            "returned at the deadline, not before it and not long after: {took:?}"
        );

        let passed = tokio::time::Instant::now();
        let out =
            virtual_table_row_count(&cache, "ns.t", &metadata, Some(1234), passed, never_opens)
                .await;
        assert_eq!(out, (Some(1234), false), "a summary count never waits");
    }

    /// A warm `/info` is never cut by the budget: the cache is looked up before
    /// the deadline is consulted, so a hit is served with the deadline already
    /// past.
    #[cfg(feature = "iceberg")]
    #[tokio::test]
    async fn virtual_count_cache_hit_is_served_past_the_deadline() {
        let metadata = bq_metadata();
        let storage =
            CountingStorage::with_file(&bq_manifest_list_path(&metadata), BQ_MANIFEST_LIST);
        let cache = crate::graph_source::R2rmlCache::with_defaults();
        let _ = count_with(&cache, &metadata, &storage).await;
        assert_eq!(storage.reads(), 1, "warmed");

        let passed = tokio::time::Instant::now();
        let out =
            virtual_table_row_count(&cache, "ns.t", &metadata, None, passed, never_opens).await;
        assert_eq!(out, (Some(BQ_ROWS), false));
        assert_eq!(storage.reads(), 1, "no read");
    }

    #[cfg(feature = "iceberg")]
    use crate::graph_source::TableIdentifier;

    #[cfg(feature = "iceberg")]
    #[tokio::test]
    async fn virtual_count_falls_back_to_the_manifest_list_when_the_summary_has_no_total() {
        let metadata = bq_metadata();
        let storage =
            CountingStorage::with_file(&bq_manifest_list_path(&metadata), BQ_MANIFEST_LIST);
        let cache = crate::graph_source::R2rmlCache::with_defaults();

        let ((rows, approximate), opened) = count_with(&cache, &metadata, &storage).await;

        assert_eq!(rows, Some(BQ_ROWS));
        assert!(
            !approximate,
            "no delete manifest, no summary delete counter"
        );
        assert_eq!(opened, 1);
        assert_eq!(storage.reads(), 1, "one read: the manifest list");
    }

    #[cfg(feature = "iceberg")]
    #[tokio::test]
    async fn virtual_count_second_call_is_served_from_the_cache_without_io() {
        let metadata = bq_metadata();
        let storage =
            CountingStorage::with_file(&bq_manifest_list_path(&metadata), BQ_MANIFEST_LIST);
        let cache = crate::graph_source::R2rmlCache::with_defaults();

        let (first, _) = count_with(&cache, &metadata, &storage).await;
        let (second, opened) = count_with(&cache, &metadata, &storage).await;

        assert_eq!(second, first);
        assert_eq!(second.0, Some(BQ_ROWS));
        assert_eq!(opened, 0, "a warm call builds no storage");
        assert_eq!(
            storage.reads(),
            1,
            "the manifest list was read once, by the first call"
        );
    }

    #[cfg(feature = "iceberg")]
    #[tokio::test]
    async fn virtual_count_prefers_the_summary_and_reads_nothing() {
        let mut metadata = bq_metadata();
        let snapshot = metadata.snapshots.last_mut().unwrap();
        snapshot
            .summary
            .insert("total-records".to_string(), "1234".to_string());
        let storage =
            CountingStorage::with_file(&bq_manifest_list_path(&metadata), BQ_MANIFEST_LIST);
        let cache = crate::graph_source::R2rmlCache::with_defaults();

        let ((rows, approximate), opened) = count_with(&cache, &metadata, &storage).await;

        assert_eq!(
            rows,
            Some(1234),
            "the summary's count, not the manifest list's"
        );
        assert!(!approximate);
        assert_eq!(opened, 0);
        assert_eq!(storage.reads(), 0);
    }

    /// The MoR rule on the manifest-list rung: totals that list a delete
    /// manifest make the count an upper bound, though the summary has no
    /// delete counter to say so. (That a `content = 1` entry is counted as a
    /// delete manifest, and its rows left out, is pinned in fluree-db-iceberg.)
    #[cfg(feature = "iceberg")]
    #[tokio::test]
    async fn virtual_count_from_a_manifest_list_with_delete_manifests_is_approximate() {
        let metadata = bq_metadata();
        let list = bq_manifest_list_path(&metadata);
        let storage = CountingStorage::with_file(&list, BQ_MANIFEST_LIST);
        let cache = crate::graph_source::R2rmlCache::with_defaults();
        cache.put_manifest_list_totals(
            &fluree_db_iceberg::StorageScope::shared(),
            &list,
            fluree_db_iceberg::ManifestListTotals {
                row_count: Some(1000),
                data_file_count: Some(1),
                delete_manifests: 1,
            },
        );

        let ((rows, approximate), _) = count_with(&cache, &metadata, &storage).await;

        assert_eq!(rows, Some(1000));
        assert!(
            approximate,
            "a delete manifest makes the count an upper bound"
        );
        assert!(
            !metadata_indicates_mor_approximate_count(&metadata),
            "precondition"
        );
    }

    #[cfg(feature = "iceberg")]
    #[tokio::test]
    async fn virtual_count_failed_read_omits_the_count_and_caches_nothing() {
        let metadata = bq_metadata();
        let empty = Arc::new(CountingStorage::default());
        let cache = crate::graph_source::R2rmlCache::with_defaults();

        let ((rows, _), _) = count_with(&cache, &metadata, &empty).await;
        assert_eq!(rows, None);

        // The failure was not cached: once the file is readable, it is read.
        let storage =
            CountingStorage::with_file(&bq_manifest_list_path(&metadata), BQ_MANIFEST_LIST);
        let ((rows, _), _) = count_with(&cache, &metadata, &storage).await;
        assert_eq!(rows, Some(BQ_ROWS));
    }

    /// A writer that records both (pyiceberg): the manifest list's live totals
    /// equal the summary's `total-records` / `total-data-files`, so the
    /// fallback reports what the summary would have.
    #[cfg(feature = "iceberg")]
    #[test]
    fn manifest_list_totals_agree_with_a_summary_that_has_them() {
        let metadata = fluree_db_iceberg::metadata::TableMetadata::from_json(include_bytes!(
            "../tests/fixtures/iceberg/silver/people/metadata/00002-0cd2711a-f4be-4249-b237-67c0d02c3c5a.metadata.json"
        ))
        .unwrap();
        let snapshot = metadata.current_snapshot().unwrap();
        let totals = fluree_db_iceberg::ManifestListTotals::from_manifest_list(
            &bytes::Bytes::from_static(include_bytes!(
                "../tests/fixtures/iceberg/silver/people/metadata/snap-6806124999863420423-0-c2852ed8-7594-407b-9b93-20238dcdfef2.avro"
            )),
        )
        .unwrap();
        assert_eq!(snapshot.total_records(), Some(5));
        assert_eq!(totals.row_count, snapshot.total_records());
        assert_eq!(totals.data_file_count, snapshot.total_data_files());
        assert_eq!(totals.delete_manifests, 0);
    }

    #[test]
    fn test_compute_selectivity() {
        assert_eq!(compute_selectivity(100, 50), 2);
        assert_eq!(compute_selectivity(100, 100), 1);
        assert_eq!(compute_selectivity(100, 0), 1);
        assert_eq!(compute_selectivity(0, 0), 1);
        assert_eq!(compute_selectivity(3, 2), 2); // ceil(1.5) = 2
        assert_eq!(compute_selectivity(1, 100), 1); // ceil(0.01) = 1, but min is 1
    }

    #[test]
    fn test_datatype_display_string() {
        assert_eq!(datatype_display_string(0), "xsd:string");
        assert_eq!(datatype_display_string(16), "@id");
        assert_eq!(datatype_display_string(7), "xsd:double");
        assert_eq!(datatype_display_string(14), "rdf:langString");
        assert_eq!(datatype_display_string(38), "@vector");
        assert_eq!(datatype_display_string(39), "@fulltext");
    }

    #[test]
    fn ledger_block_uses_live_watermarks_instead_of_saved_nameservice_record() {
        let mut snapshot = fluree_db_core::LedgerSnapshot::genesis("info-watermarks:main");
        snapshot.t = 1;
        let mut novelty = fluree_db_novelty::Novelty::new(1);
        novelty.t = 2;
        let mut ledger = LedgerState::new(snapshot, novelty);
        ledger.ns_record = Some(NsRecord::new("info-watermarks:main"));

        let block = build_ledger_block(&ledger, &IndexStats::default(), None);
        assert_eq!(block.t, Some(2));
        assert_eq!(block.commit_t, Some(2));
        assert_eq!(block.index_t, Some(1));
    }

    #[test]
    fn test_ns_record_to_jsonld() {
        use fluree_db_core::{ContentId, ContentKind};
        let commit_cid = ContentId::new(ContentKind::Commit, b"abc");
        let index_cid = ContentId::new(ContentKind::IndexRoot, b"def");
        let record = NsRecord {
            ledger_id: fluree_db_core::LedgerId::parse("mydb:main").unwrap(),
            name: "mydb:main".to_string(),
            branch: "main".to_string(),
            commit_head_id: Some(commit_cid.clone()),
            config_id: None,
            commit_t: 42,
            index_head_id: Some(index_cid),
            index_t: 40,
            index_seq: 0,
            default_context: None,
            retracted: false,
            source_branch: None,
            branches: 0,
            storage_root: None,
            fence: None,
            frozen: false,
            erasure_generation: 0,
            config_version: None,
        };

        let json = ns_record_to_jsonld(&record);

        assert_eq!(json["@id"], "f:mydb:main");
        assert_eq!(json["@type"], json!(["f:LedgerSource"]));
        assert_eq!(json["f:ledger"]["@id"], "mydb");
        assert_eq!(json["f:branch"], "main");
        assert_eq!(json["f:t"], 42);
        assert_eq!(json["f:status"], "ready");
        assert_eq!(json["f:ledgerCommit"]["@id"], commit_cid.to_string());
        assert_eq!(json["f:ledgerIndex"]["f:t"], 40);
    }

    #[test]
    fn test_ns_record_to_jsonld_retracted() {
        use fluree_db_core::{ContentId, ContentKind};
        let commit_cid = ContentId::new(ContentKind::Commit, b"commit-data");
        let record = NsRecord {
            ledger_id: fluree_db_core::LedgerId::parse("mydb:main").unwrap(),
            name: "mydb:main".to_string(),
            branch: "main".to_string(),
            commit_head_id: Some(commit_cid),
            config_id: None,
            commit_t: 10,
            index_head_id: None,
            index_t: 0,
            index_seq: 0,
            default_context: None,
            retracted: true,
            source_branch: None,
            branches: 0,
            storage_root: None,
            fence: None,
            frozen: false,
            erasure_generation: 0,
            config_version: None,
        };

        let json = ns_record_to_jsonld(&record);
        assert_eq!(json["f:status"], "retracted");
    }

    #[test]
    fn test_gs_record_to_jsonld() {
        use fluree_db_core::{ContentId, ContentKind};
        let index_cid = ContentId::new(ContentKind::IndexRoot, b"snapshot-data");
        let record = GraphSourceRecord {
            graph_source_id: fluree_db_core::LedgerId::parse("my-search:main").unwrap(),
            name: "my-search".to_string(),
            branch: "main".to_string(),
            source_type: fluree_db_nameservice::GraphSourceType::Bm25,
            config: r#"{"k1":1.2,"b":0.75}"#.to_string(),
            dependencies: vec!["source-ledger:main".to_string()],
            index_id: Some(index_cid.clone()),
            index_t: 42,
            retracted: false,
        };

        let json = gs_record_to_jsonld(&record);

        assert_eq!(json["@id"], "f:my-search:main");
        assert_eq!(json["@type"], json!(["f:IndexSource", "f:Bm25Index"]));
        assert_eq!(json["f:name"], "my-search");
        assert_eq!(json["f:branch"], "main");
        assert_eq!(json["f:status"], "ready");
        assert_eq!(
            json["f:graphSourceConfig"]["@value"],
            r#"{"k1":1.2,"b":0.75}"#
        );
        assert_eq!(
            json["f:graphSourceDependencies"],
            json!(["source-ledger:main"])
        );
        assert_eq!(json["f:graphSourceIndex"], index_cid.to_string());
        assert_eq!(json["f:graphSourceIndexT"], 42);
    }

    const SEL_LEDGER: &str = "books:main";

    #[test]
    fn test_graph_selector_default() {
        assert_eq!(
            resolve_graph_selector(&GraphSelector::Default, SEL_LEDGER, None).unwrap(),
            0
        );
    }

    #[test]
    fn test_graph_selector_by_id() {
        assert_eq!(
            resolve_graph_selector(&GraphSelector::ById(3), SEL_LEDGER, None).unwrap(),
            3
        );
    }

    #[test]
    fn test_graph_selector_by_name_default() {
        let sel = GraphSelector::ByName("default".to_string());
        assert_eq!(resolve_graph_selector(&sel, SEL_LEDGER, None).unwrap(), 0);
    }

    #[test]
    fn test_graph_selector_by_name_txn_meta() {
        let sel = GraphSelector::ByName("txn-meta".to_string());
        assert_eq!(resolve_graph_selector(&sel, SEL_LEDGER, None).unwrap(), 1);
    }

    #[test]
    fn test_graph_selector_by_name_config() {
        let sel = GraphSelector::ByName("config".to_string());
        assert_eq!(resolve_graph_selector(&sel, SEL_LEDGER, None).unwrap(), 2);
    }

    /// This ledger's own reserved IRIs resolve to their fixed slots with no
    /// binary store, so `ledger-info` works pre-index.
    #[test]
    fn graph_selector_by_iri_resolves_this_ledgers_reserved_graphs() {
        let txn_meta = GraphSelector::ByIri(fluree_db_core::txn_meta_graph_iri(SEL_LEDGER));
        assert_eq!(
            resolve_graph_selector(&txn_meta, SEL_LEDGER, None).unwrap(),
            1
        );
        let config = GraphSelector::ByIri(fluree_db_core::config_graph_iri(SEL_LEDGER));
        assert_eq!(
            resolve_graph_selector(&config, SEL_LEDGER, None).unwrap(),
            2
        );
    }

    /// Shipping bug, present since the v4 baseline (`5985d0f01`): the reserved
    /// IRIs were matched with `ends_with`, so ANY graph IRI ending `#config` /
    /// `#txn-meta` resolved to this ledger's g_id 2 / 1. A user graph named
    /// `http://evil.example/x#config` reported the governance graph's stats
    /// instead of its own, and another ledger's reserved IRI silently resolved
    /// to this one's.
    ///
    /// Without a store these must now be UNRESOLVED, not misresolved.
    #[test]
    fn graph_selector_by_iri_does_not_suffix_match_reserved_graphs() {
        for iri in [
            "http://evil.example/x#config",
            "http://evil.example/x#txn-meta",
            // another ledger's reserved IRIs are not this ledger's graphs
            &fluree_db_core::config_graph_iri("other:main"),
            &fluree_db_core::txn_meta_graph_iri("other:main"),
            // a near-miss on this ledger's own IRI
            &format!("{}x", fluree_db_core::config_graph_iri(SEL_LEDGER)),
        ] {
            let sel = GraphSelector::ByIri(iri.to_string());
            let resolved = resolve_graph_selector(&sel, SEL_LEDGER, None);
            assert!(
                resolved.is_err(),
                "'{iri}' must not resolve to a reserved slot by suffix; got {resolved:?}"
            );
        }
    }

    // ── Virtual (R2RML/Iceberg) dataset ledger-info + secret redaction ──

    const SECRET_PAT: &str = "SUPER_SECRET_PAT_do_not_leak";

    /// An Iceberg/R2RML graph-source config carrying a literal OAuth2 secret —
    /// exactly the shape whose verbatim emission was the P0 leak.
    fn secret_bearing_config() -> String {
        format!(
            r#"{{"catalog":{{"type":"rest","uri":"https://polaris.example.com",
               "auth":{{"type":"oauth2_client_credentials",
               "token_url":"https://polaris.example.com/tokens",
               "client_id":"svc-client","client_secret":"{SECRET_PAT}"}}}},
               "table":"openflights.airlines"}}"#
        )
    }

    fn virtual_record(config: &str) -> GraphSourceRecord {
        GraphSourceRecord {
            graph_source_id: fluree_db_core::LedgerId::parse("sales:main").unwrap(),
            name: "sales".to_string(),
            branch: "main".to_string(),
            source_type: GraphSourceType::Iceberg,
            config: config.to_string(),
            dependencies: vec![],
            index_id: None,
            index_t: 0,
            retracted: false,
        }
    }

    fn two_table_mapping() -> CompiledR2rmlMapping {
        use fluree_db_r2rml::{PredicateMap, PredicateObjectMap, RefObjectMap, TriplesMap};
        let airline = TriplesMap::new("#Airline", "openflights.airlines")
            .with_subject_template("http://ex.org/airline/{id}")
            .with_class("http://ex.org/Airline")
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant("http://ex.org/name"),
                object_map: ObjectMap::column("name"),
            })
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant("http://ex.org/founded"),
                object_map: ObjectMap::column_typed(
                    "founded",
                    "http://www.w3.org/2001/XMLSchema#integer",
                ),
            });
        let route = TriplesMap::new("#Route", "openflights.routes")
            .with_subject_template("http://ex.org/route/{id}")
            .with_class("http://ex.org/Route")
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant("http://ex.org/distance"),
                object_map: ObjectMap::column("distance"),
            })
            // FK reference: each route points at an airline (parent map `#Airline`),
            // so `ex:airline`'s object is an Airline subject IRI. Drives the
            // per-class `ref-classes` derivation.
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant("http://ex.org/airline"),
                object_map: ObjectMap::RefObjectMap(RefObjectMap::new(
                    "#Airline",
                    "airline_id",
                    "id",
                )),
            });
        CompiledR2rmlMapping::new(vec![airline, route])
    }

    fn iceberg_meta() -> VirtualSourceMeta {
        VirtualSourceMeta {
            source_type: "Iceberg".to_string(),
            catalog_type: Some("rest".to_string()),
            catalog_uri: Some("https://polaris.example.com".to_string()),
            table_location: None,
            warehouse: Some("wh1".to_string()),
            tables: vec![
                "openflights.airlines".to_string(),
                "openflights.routes".to_string(),
            ],
            snapshot_id: Some(42),
            mor_approximate_tables: Vec::new(),
            table_columns: [
                (
                    "openflights.airlines",
                    table_columns(&[&["id"]], &["id", "name", "founded"]),
                ),
                (
                    "openflights.routes",
                    table_columns(&[&["id"]], &["id", "distance", "airline_id"]),
                ),
            ]
            .into_iter()
            .map(|(t, c)| (t.to_string(), c))
            .collect(),
            model: None,
            default_allow: None,
        }
    }

    /// A table whose metadata reports `keys` and declares `non_null` columns
    /// required; every column named is one a key can use.
    fn table_columns(keys: &[&[&str]], non_null: &[&str]) -> VirtualTableColumns {
        let names = |cols: &[&str]| cols.iter().map(ToString::to_string).collect::<Vec<_>>();
        VirtualTableColumns {
            non_null: non_null.iter().map(ToString::to_string).collect(),
            key_usable: keys
                .iter()
                .flat_map(|k| names(k))
                .chain(names(non_null))
                .collect(),
            keys: keys.iter().map(|k| names(k)).collect(),
        }
    }

    #[test]
    fn test_build_virtual_ledger_info_classes_and_counts() {
        let record = virtual_record(&secret_bearing_config());
        let mapping = two_table_mapping();
        let mut counts = HashMap::new();
        counts.insert("openflights.airlines".to_string(), 100);
        counts.insert("openflights.routes".to_string(), 50);

        let info = serde_json::to_value(build_virtual_ledger_info(
            &record,
            Some(&mapping),
            &iceberg_meta(),
            &counts,
        ))
        .unwrap();

        // Non-empty classes with per-class counts = logical-table row counts.
        assert_eq!(
            info["stats"]["classes"]["http://ex.org/Airline"]["count"],
            100
        );
        assert_eq!(info["stats"]["classes"]["http://ex.org/Route"]["count"], 50);

        // Properties with inferred datatypes.
        assert_eq!(
            info["stats"]["properties"]["http://ex.org/name"]["count"],
            100
        );
        assert_eq!(
            info["stats"]["properties"]["http://ex.org/name"]["datatypes"]["xsd:string"],
            100
        );
        assert_eq!(
            info["stats"]["properties"]["http://ex.org/founded"]["datatypes"]["xsd:integer"],
            100
        );

        // Per-class property membership (the map the instance view + the
        // data-model / LLM reader consume; previously absent for virtual
        // datasets, which left classes showing only @id). Mirrors the native
        // class shape: classes[c].properties[p].types[<datatype>] = count.
        assert_eq!(
            info["stats"]["classes"]["http://ex.org/Airline"]["properties"]["http://ex.org/name"]
                ["types"]["xsd:string"],
            100
        );
        assert_eq!(
            info["stats"]["classes"]["http://ex.org/Airline"]["properties"]
                ["http://ex.org/founded"]["types"]["xsd:integer"],
            100
        );
        // Membership is class-scoped: Airline's `founded` is not attributed to Route.
        assert!(
            info["stats"]["classes"]["http://ex.org/Route"]["properties"]
                .get("http://ex.org/founded")
                .is_none(),
            "founded leaked onto Route: {}",
            info["stats"]["classes"]["http://ex.org/Route"]
        );

        // FK relationship targets: Route's `airline` ref property carries a
        // populated `ref-classes` mapping to the parent Airline class, with the
        // child (Route) row count. Derived from the RefObjectMap's
        // `parentTriplesMap` — the relationship the native `/info` exposes.
        // A reference is never counted exactly (a route whose airline has no
        // row yields no triple): its ref-classes entry is null, bounded by the
        // route rows (an airline id names at most one airline).
        let airline_ref =
            &info["stats"]["classes"]["http://ex.org/Route"]["properties"]["http://ex.org/airline"];
        assert_eq!(
            airline_ref["ref-classes"]["http://ex.org/Airline"],
            JsonValue::Null,
            "{airline_ref}"
        );
        assert_eq!(
            airline_ref["ref-classes-upper-bound"]["http://ex.org/Airline"], 50,
            "{airline_ref}"
        );
        // The ref property still carries its `@id` datatype in `types`, its
        // count unknown; the flat property is bounded by the route rows, since
        // an airline id names at most one airline.
        assert_eq!(
            info["stats"]["classes"]["http://ex.org/Route"]["properties"]["http://ex.org/airline"]
                ["types"]["@id"],
            JsonValue::Null
        );
        assert_eq!(
            info["stats"]["properties"]["http://ex.org/airline"]["count"],
            JsonValue::Null
        );
        assert_eq!(
            info["stats"]["properties"]["http://ex.org/airline"]["count-upper-bound"],
            50
        );
        // A literal property has NO ref-classes (empty), so the relationship
        // signal is unambiguous.
        assert_eq!(
            info["stats"]["classes"]["http://ex.org/Route"]["properties"]["http://ex.org/distance"]
                ["ref-classes"],
            json!({})
        );

        // Totals + Iceberg snapshot as the version `t`.
        assert_eq!(info["stats"]["flakes"], 150);
        assert_eq!(info["ledger"]["flakes"], 150);
        assert_eq!(info["t"], 42);
        assert_eq!(info["ledger"]["t"], 42);

        // Source metadata block (identifying only).
        assert_eq!(info["source"]["type"], "Iceberg");
        assert_eq!(info["source"]["snapshot"], 42);
        assert_eq!(
            info["source"]["catalog"]["uri"],
            "https://polaris.example.com"
        );
        assert_eq!(info["source"]["virtual"], true);
        assert_eq!(info["graph"], "urn:default");
        assert_eq!(info["commit"], JsonValue::Null);

        // The whole response — including the nameservice block that echoes the
        // stored config — must carry NO secret.
        let serialized = serde_json::to_string(&info).unwrap();
        assert!(
            !serialized.contains(SECRET_PAT),
            "virtual ledger-info leaked the secret: {serialized}"
        );
    }

    #[test]
    fn test_build_virtual_ledger_info_unknown_counts_are_null() {
        let record = virtual_record("{}");
        let mapping = two_table_mapping();
        let empty = HashMap::new();
        let info = serde_json::to_value(build_virtual_ledger_info(
            &record,
            Some(&mapping),
            &iceberg_meta(),
            &empty,
        ))
        .unwrap();

        // Schema still renders (class present) but counts are null (no scan).
        assert!(info["stats"]["classes"]
            .get("http://ex.org/Airline")
            .is_some());
        assert_eq!(
            info["stats"]["classes"]["http://ex.org/Airline"]["count"],
            JsonValue::Null
        );
        assert_eq!(info["stats"]["flakes"], JsonValue::Null);
    }

    // ── Golden byte-for-value fidelity: the typed `LedgerInfo` must serialize to
    //    EXACTLY the JsonValue the pre-refactor hand-built `json!` output did.
    //    Captured from the `482bca261` (pre-refactor) builder for the same two
    //    representative fixtures (full shape w/ counts; null-count shape).
    //    `serde_json::Value` equality is order-insensitive, so this pins the
    //    value shape (null-vs-absent, kebab keys, nested per-class properties).

    /// Golden: full virtual Iceberg dataset — classes + per-class properties +
    /// datatypes + counts + REST catalog + table-row-counts, secret redacted.
    #[test]
    fn test_virtual_ledger_info_golden_full() {
        let record = virtual_record(&secret_bearing_config());
        let mapping = two_table_mapping();
        let mut counts = HashMap::new();
        counts.insert("openflights.airlines".to_string(), 100);
        counts.insert("openflights.routes".to_string(), 50);

        let got = serde_json::to_value(build_virtual_ledger_info(
            &record,
            Some(&mapping),
            &iceberg_meta(),
            &counts,
        ))
        .unwrap();

        let golden: JsonValue = serde_json::from_str(GOLDEN_VIRTUAL_FULL).unwrap();
        assert_eq!(got, golden, "typed LedgerInfo drifted from golden (full)");
    }

    /// Golden: same mapping with NO row counts — schema still renders, every
    /// count is an explicit `null`, `table-row-counts` is `{}`. This is the
    /// shape for counts that are genuinely unknown (catalog unreachable, budget
    /// spent, or neither the summary nor the manifest list states them), not
    /// for a table whose writer merely omits the summary's `total-records`.
    #[test]
    fn test_virtual_ledger_info_golden_null_counts() {
        let record = virtual_record("{}");
        let mapping = two_table_mapping();
        let empty = HashMap::new();

        let got = serde_json::to_value(build_virtual_ledger_info(
            &record,
            Some(&mapping),
            &iceberg_meta(),
            &empty,
        ))
        .unwrap();

        let golden: JsonValue = serde_json::from_str(GOLDEN_VIRTUAL_NULL).unwrap();
        assert_eq!(got, golden, "typed LedgerInfo drifted from golden (null)");
    }

    /// A filtered map (an `rr:sqlQuery` with a `WHERE`) keeps only some of its
    /// table's rows, so no metadata knows its count: every count it contributes
    /// to is `null`, with `count-upper-bound` the sum of the contributing maps'
    /// table row counts. A reference into a filtered parent is bounded by the
    /// child's rows when the parent's subject columns are among its join
    /// columns (one parent subject per child key), and not bounded at all when
    /// they are not (two kept parent rows can share a child key). Unfiltered
    /// counts keep their value and carry no bound.
    #[test]
    fn test_virtual_ledger_info_filtered_map_counts_are_bounds() {
        let ttl = r#"
            @base <http://ex.org/map/> .
            @prefix rr: <http://www.w3.org/ns/r2rml#> .
            @prefix ex: <http://ex.org/> .
            <#Current> a rr:TriplesMap ;
                rr:logicalTable [ rr:sqlQuery "SELECT * FROM crm.customers_history WHERE is_current = 1" ] ;
                rr:subjectMap [ rr:template "http://ex.org/customer/{customer_id}" ; rr:class ex:Customer ] ;
                rr:predicateObjectMap [ rr:predicate ex:name ; rr:objectMap [ rr:column "name" ] ] .
            <#Archived> a rr:TriplesMap ;
                rr:logicalTable [ rr:tableName "crm.customers_archive" ] ;
                rr:subjectMap [ rr:template "http://ex.org/archived/{customer_id}" ; rr:class ex:Customer ] ;
                rr:predicateObjectMap [ rr:predicate ex:name ; rr:objectMap [ rr:column "name" ] ] .
            <#Order> a rr:TriplesMap ;
                rr:logicalTable [ rr:tableName "crm.orders" ] ;
                rr:subjectMap [ rr:template "http://ex.org/order/{order_id}" ; rr:class ex:Order ] ;
                rr:predicateObjectMap [ rr:predicate ex:total ; rr:objectMap [ rr:column "total" ] ] ;
                rr:predicateObjectMap [ rr:predicate ex:customer ; rr:objectMap [
                    rr:parentTriplesMap <#Current> ;
                    rr:joinCondition [ rr:child "customer_id" ; rr:parent "customer_id" ] ] ] ;
                rr:predicateObjectMap [ rr:predicate ex:customerVersion ; rr:objectMap [
                    rr:parentTriplesMap <#CurrentVersion> ;
                    rr:joinCondition [ rr:child "customer_id" ; rr:parent "customer_id" ] ] ] .
            <#CurrentVersion> a rr:TriplesMap ;
                rr:logicalTable [ rr:sqlQuery "SELECT * FROM crm.customers_history WHERE is_current = 1" ] ;
                rr:subjectMap [ rr:template "http://ex.org/version/{customer_id}/{valid_from}" ;
                                rr:class ex:CustomerVersion ] .
        "#;
        let mapping = fluree_db_r2rml::R2rmlLoader::from_turtle(ttl)
            .unwrap()
            .compile()
            .unwrap();
        assert_eq!(
            mapping_source_tables(&mapping),
            [
                "crm.customers_archive",
                "crm.customers_history",
                "crm.orders"
            ],
            "a query map lists its FROM table, never its alias"
        );
        let counts: HashMap<String, i64> = [
            ("crm.customers_history", 10),
            ("crm.customers_archive", 3),
            ("crm.orders", 7),
        ]
        .into_iter()
        .map(|(t, n)| (t.to_string(), n))
        .collect();
        let record = virtual_record("{}");
        // Keyed tables with no nulls, so the unfiltered maps count exactly.
        let mut meta = iceberg_meta();
        meta.table_columns = [
            (
                "crm.customers_history",
                table_columns(&[], &["customer_id", "name"]),
            ),
            (
                "crm.customers_archive",
                table_columns(&[&["customer_id"]], &["customer_id", "name"]),
            ),
            (
                "crm.orders",
                table_columns(&[&["order_id"]], &["order_id", "customer_id", "total"]),
            ),
        ]
        .into_iter()
        .map(|(t, c)| (t.to_string(), c))
        .collect();
        let info = serde_json::to_value(build_virtual_ledger_info(
            &record,
            Some(&mapping),
            &meta,
            &counts,
        ))
        .unwrap();
        let stats = &info["stats"];
        let customer = &stats["classes"]["http://ex.org/Customer"];
        assert_eq!(customer["count"], JsonValue::Null, "{customer}");
        assert_eq!(customer["count-upper-bound"], 13, "{customer}");
        assert_eq!(
            customer["properties"]["http://ex.org/name"]["types"]["xsd:string"],
            JsonValue::Null
        );
        let order = &stats["classes"]["http://ex.org/Order"];
        assert_eq!(
            order["count"], 7,
            "an unfiltered child keeps its exact count"
        );
        assert!(order.get("count-upper-bound").is_none(), "{order}");
        let customer_ref = &order["properties"]["http://ex.org/customer"];
        assert_eq!(
            customer_ref["types"]["@id"],
            JsonValue::Null,
            "{customer_ref}"
        );
        assert_eq!(
            order["properties"]["http://ex.org/total"]["types"]["xsd:string"],
            7
        );
        let props = &stats["properties"];
        assert_eq!(props["http://ex.org/customer"]["count"], JsonValue::Null);
        assert_eq!(props["http://ex.org/customer"]["count-upper-bound"], 7);
        // The version subject is keyed by (customer_id, valid_from) and joined
        // on customer_id alone: two kept versions of one customer give one
        // order two references, so the order count bounds nothing.
        let version = &props["http://ex.org/customerVersion"];
        assert_eq!(version["count"], JsonValue::Null, "{version}");
        assert!(version.get("count-upper-bound").is_none(), "{version}");
        let version_ref = &order["properties"]["http://ex.org/customerVersion"];
        assert_eq!(
            version_ref["types"]["@id"],
            JsonValue::Null,
            "{version_ref}"
        );
        assert_eq!(props["http://ex.org/name"]["count"], JsonValue::Null);
        assert_eq!(props["http://ex.org/name"]["count-upper-bound"], 13);
        assert_eq!(props["http://ex.org/total"]["count"], 7);
        assert!(props["http://ex.org/total"]
            .get("count-upper-bound")
            .is_none());

        // A bound needs every contributing table's count.
        let mut partial = counts.clone();
        partial.remove("crm.customers_archive");
        let info = serde_json::to_value(build_virtual_ledger_info(
            &record,
            Some(&mapping),
            &meta,
            &partial,
        ))
        .unwrap();
        let customer = &info["stats"]["classes"]["http://ex.org/Customer"];
        assert_eq!(customer["count"], JsonValue::Null, "{customer}");
        assert!(customer.get("count-upper-bound").is_none(), "{customer}");

        // Merged into a native ledger's `/info`, the graph source's entry
        // (bound included) replaces the native one.
        let native: LedgerInfo = serde_json::from_value(serde_json::json!({
            "ledger": {"alias":"ds","t":7,"commit-t":7,"index-t":7,"flakes":10,"size":0,
                       "named-graphs":[{"iri":"urn:default","g-id":0,"flakes":10,"size":0}]},
            "graph": "default",
            "stats": {"flakes":10,"size":0,
                      "classes":{"http://ex.org/Customer":{"count":5}},
                      "properties":{}},
            "commit": null
        }))
        .unwrap();
        let virt = build_virtual_ledger_info(&record, Some(&mapping), &meta, &counts);
        let merged = merge_virtual_into_native(native, virt);
        let merged_customer = &merged.stats.classes["http://ex.org/Customer"];
        assert_eq!(merged_customer.count, None);
        assert_eq!(merged_customer.count_upper_bound, Some(13));
        assert_eq!(
            merged.stats.properties["http://ex.org/name"].count_upper_bound,
            Some(13)
        );
    }

    /// Build `/info` for a Turtle mapping (`ex:` = `http://ex.org/`) over
    /// tables with the given row counts and metadata.
    fn info_for(
        ttl_maps: &str,
        tables: &[(&str, i64, Option<VirtualTableColumns>)],
        mor: &[&str],
    ) -> JsonValue {
        let ttl = format!(
            "@base <http://ex.org/map/> .\n\
             @prefix rr: <http://www.w3.org/ns/r2rml#> .\n\
             @prefix ex: <http://ex.org/> .\n\
             @prefix f: <https://ns.flur.ee/db#> .\n{ttl_maps}"
        );
        let mapping = fluree_db_r2rml::R2rmlLoader::from_turtle(&ttl)
            .unwrap()
            .compile()
            .unwrap();
        let mut meta = iceberg_meta();
        meta.mor_approximate_tables = mor.iter().map(ToString::to_string).collect();
        meta.table_columns = tables
            .iter()
            .filter_map(|(t, _, c)| c.clone().map(|c| (t.to_string(), c)))
            .collect();
        let counts: HashMap<String, i64> =
            tables.iter().map(|(t, n, _)| (t.to_string(), *n)).collect();
        serde_json::to_value(build_virtual_ledger_info(
            &virtual_record("{}"),
            Some(&mapping),
            &meta,
            &counts,
        ))
        .unwrap()
    }

    /// `(count, count-upper-bound)` of a stats entry, `None` for an absent or
    /// null field.
    fn count_and_bound(entry: &JsonValue) -> (Option<i64>, Option<i64>) {
        (
            entry["count"].as_i64(),
            entry.get("count-upper-bound").and_then(JsonValue::as_i64),
        )
    }

    const CUSTOMER_MAP: &str = r#"
        <#Customer> a rr:TriplesMap ;
            rr:logicalTable [ rr:tableName "crm.customers" ] ;
            rr:subjectMap [ rr:template "http://ex.org/customer/{id}" ; rr:class ex:Customer ] ;
            rr:predicateObjectMap [ rr:predicate ex:name ; rr:objectMap [ rr:column "name" ] ] ;
            rr:predicateObjectMap [ rr:predicate ex:email ; rr:objectMap [ rr:column "email" ] ] .
    "#;

    /// A keyed table whose subject and object columns are never null counts
    /// exactly; without a key, or with a nullable column, the count is only a
    /// bound, and a nullable object column leaves the class exact.
    #[test]
    fn virtual_counts_are_exact_only_for_keyed_non_null_rows() {
        let classes = |info: &JsonValue| info["stats"]["classes"]["http://ex.org/Customer"].clone();
        let prop = |info: &JsonValue, p: &str| info["stats"]["properties"][p].clone();

        // Keyed (an identifier field), nothing nullable: exact everywhere.
        let keyed = Some(table_columns(&[&["id"]], &["id", "name", "email"]));
        let info = info_for(CUSTOMER_MAP, &[("crm.customers", 10, keyed)], &[]);
        assert_eq!(count_and_bound(&classes(&info)), (Some(10), None));
        assert_eq!(
            count_and_bound(&prop(&info, "http://ex.org/name")),
            (Some(10), None)
        );
        assert_eq!(
            classes(&info)["properties"]["http://ex.org/name"]["types"]["xsd:string"],
            10
        );

        // No key known: a row may repeat a subject.
        let keyless = Some(table_columns(&[], &["id", "name", "email"]));
        let info = info_for(CUSTOMER_MAP, &[("crm.customers", 10, keyless)], &[]);
        assert_eq!(count_and_bound(&classes(&info)), (None, Some(10)));
        assert_eq!(
            count_and_bound(&prop(&info, "http://ex.org/name")),
            (None, Some(10))
        );
        assert_eq!(
            classes(&info)["properties"]["http://ex.org/name"]["types"]["xsd:string"],
            JsonValue::Null
        );

        // No metadata at all: nothing is known but the row count.
        let info = info_for(CUSTOMER_MAP, &[("crm.customers", 10, None)], &[]);
        assert_eq!(count_and_bound(&classes(&info)), (None, Some(10)));

        // A nullable object column: that property is a bound, the class and
        // the other property stay exact.
        let email_nullable = Some(table_columns(&[&["id"]], &["id", "name"]));
        let info = info_for(CUSTOMER_MAP, &[("crm.customers", 10, email_nullable)], &[]);
        assert_eq!(count_and_bound(&classes(&info)), (Some(10), None));
        assert_eq!(
            count_and_bound(&prop(&info, "http://ex.org/name")),
            (Some(10), None)
        );
        assert_eq!(
            count_and_bound(&prop(&info, "http://ex.org/email")),
            (None, Some(10))
        );

        // A nullable subject column: a row may mint no subject.
        let id_nullable = Some(table_columns(&[&["id"]], &["name", "email"]));
        let info = info_for(CUSTOMER_MAP, &[("crm.customers", 10, id_nullable)], &[]);
        assert_eq!(count_and_bound(&classes(&info)), (None, Some(10)));
        assert_eq!(
            count_and_bound(&prop(&info, "http://ex.org/name")),
            (None, Some(10))
        );

        // A merge-on-read table's count is a bound on its live rows.
        let keyed = Some(table_columns(&[&["id"]], &["id", "name", "email"]));
        let info = info_for(
            CUSTOMER_MAP,
            &[("crm.customers", 10, keyed)],
            &["crm.customers"],
        );
        assert_eq!(count_and_bound(&classes(&info)), (None, Some(10)));
    }

    /// A key the mapping declares (`f:key`) is a key /info uses, when the
    /// table can hold it; one over a column that cannot identify a row (a
    /// float, say) is not.
    #[test]
    fn virtual_counts_use_a_declared_key_the_table_can_hold() {
        let map = |key: &str| {
            CUSTOMER_MAP.replace(
                r#"rr:tableName "crm.customers" ]"#,
                &format!(r#"rr:tableName "crm.customers" ; f:key ( "{key}" ) ]"#),
            )
        };
        let columns = |usable: &[&str]| {
            let mut c = table_columns(&[], &["id", "name", "email"]);
            c.key_usable = usable.iter().map(ToString::to_string).collect();
            Some(c)
        };
        let customer =
            |info: &JsonValue| count_and_bound(&info["stats"]["classes"]["http://ex.org/Customer"]);
        let info = info_for(&map("id"), &[("crm.customers", 10, columns(&["id"]))], &[]);
        assert_eq!(customer(&info), (Some(10), None));
        let info = info_for(&map("id"), &[("crm.customers", 10, columns(&[]))], &[]);
        assert_eq!(
            customer(&info),
            (None, Some(10)),
            "a key over an unusable column"
        );
    }

    /// An `rr:sqlQuery` without a `WHERE` reads its whole table, and the
    /// table's identifier field is a key of its rows only when the query
    /// selects that column.
    #[test]
    fn virtual_counts_over_a_query_use_the_keys_it_selects() {
        let map = |select: &str| {
            format!(
                r#"
                <#Customer> a rr:TriplesMap ;
                    rr:logicalTable [ rr:sqlQuery "SELECT {select} FROM crm.customers" ] ;
                    rr:subjectMap [ rr:template "http://ex.org/customer/{{id}}" ; rr:class ex:Customer ] .
                "#
            )
        };
        let tables = || {
            vec![(
                "crm.customers",
                10,
                Some(table_columns(&[&["id"]], &["id", "name"])),
            )]
        };
        let customer =
            |info: &JsonValue| count_and_bound(&info["stats"]["classes"]["http://ex.org/Customer"]);
        assert_eq!(
            customer(&info_for(&map("*"), &tables(), &[])),
            (Some(10), None)
        );
        assert_eq!(
            customer(&info_for(&map("id, name"), &tables(), &[])),
            (Some(10), None)
        );
        assert_eq!(
            customer(&info_for(&map("name"), &tables(), &[])),
            (None, Some(10)),
            "the identifier column is not selected"
        );

        // The same holds for a parent's join key: a key the query does not
        // select does not bound a reference into it.
        let refs = |select: &str| {
            format!(
                r#"
                <#Parent> a rr:TriplesMap ;
                    rr:logicalTable [ rr:sqlQuery "SELECT {select} FROM crm.parents" ] ;
                    rr:subjectMap [ rr:template "http://ex.org/parent/{{id}}" ] .
                <#Child> a rr:TriplesMap ;
                    rr:logicalTable [ rr:tableName "crm.children" ] ;
                    rr:subjectMap [ rr:template "http://ex.org/child/{{id}}" ] ;
                    rr:predicateObjectMap [ rr:predicate ex:parent ; rr:objectMap [
                        rr:parentTriplesMap <#Parent> ;
                        rr:joinCondition [ rr:child "parent_code" ; rr:parent "code" ] ] ] .
                "#
            )
        };
        let tables = || {
            vec![
                (
                    "crm.parents",
                    5,
                    Some(table_columns(&[&["code"]], &["id", "code"])),
                ),
                ("crm.children", 8, Some(table_columns(&[&["id"]], &["id"]))),
            ]
        };
        let parent = |info: &JsonValue| {
            count_and_bound(&info["stats"]["properties"]["http://ex.org/parent"])
        };
        assert_eq!(
            parent(&info_for(&refs("id, code"), &tables(), &[])),
            (None, Some(8))
        );
        assert_eq!(parent(&info_for(&refs("id"), &tables(), &[])), (None, None));
    }

    /// Two maps minting one class count exactly only when their subjects are
    /// provably disjoint; maps that may mint one subject sum to a bound.
    #[test]
    fn virtual_counts_across_maps_need_disjoint_subjects() {
        let two_maps = |second_template: &str| {
            format!(
                r#"
                <#Current> a rr:TriplesMap ;
                    rr:logicalTable [ rr:tableName "crm.customers" ] ;
                    rr:subjectMap [ rr:template "http://ex.org/customer/{{id}}" ; rr:class ex:Customer ] .
                <#Archived> a rr:TriplesMap ;
                    rr:logicalTable [ rr:tableName "crm.archive" ] ;
                    rr:subjectMap [ rr:template "{second_template}" ; rr:class ex:Customer ] .
                "#
            )
        };
        let tables = || {
            vec![
                (
                    "crm.customers",
                    10,
                    Some(table_columns(&[&["id"]], &["id"])),
                ),
                ("crm.archive", 4, Some(table_columns(&[&["id"]], &["id"]))),
            ]
        };
        let customer =
            |info: &JsonValue| count_and_bound(&info["stats"]["classes"]["http://ex.org/Customer"]);
        let info = info_for(&two_maps("http://ex.org/archived/{id}"), &tables(), &[]);
        assert_eq!(customer(&info), (Some(14), None), "disjoint templates");
        let info = info_for(&two_maps("http://ex.org/customer/{id}"), &tables(), &[]);
        assert_eq!(
            customer(&info),
            (None, Some(14)),
            "one template, possibly one subject"
        );
        // A count that is unknown for one map leaves the class unknown, with
        // no bound: a partial sum is neither.
        let partial = vec![(
            "crm.customers",
            10,
            Some(table_columns(&[&["id"]], &["id"])),
        )];
        let info = info_for(&two_maps("http://ex.org/archived/{id}"), &partial, &[]);
        assert_eq!(customer(&info), (None, None));
    }

    /// One row can mint a predicate twice: the triples are at most twice the
    /// rows, never counted exactly.
    #[test]
    fn virtual_counts_bound_a_predicate_a_row_mints_twice() {
        let maps = r#"
            <#Customer> a rr:TriplesMap ;
                rr:logicalTable [ rr:tableName "crm.customers" ] ;
                rr:subjectMap [ rr:template "http://ex.org/customer/{id}" ] ;
                rr:predicateObjectMap [ rr:predicate ex:label ; rr:objectMap [ rr:column "name" ] ] ;
                rr:predicateObjectMap [ rr:predicate ex:label ; rr:objectMap [ rr:column "email" ] ] .
        "#;
        let columns = Some(table_columns(&[&["id"]], &["id", "name", "email"]));
        let info = info_for(maps, &[("crm.customers", 10, columns)], &[]);
        assert_eq!(
            count_and_bound(&info["stats"]["properties"]["http://ex.org/label"]),
            (None, Some(20))
        );
    }

    /// A reference is never counted exactly. It is bounded by the child's rows
    /// when the parent's join key matches at most one parent subject (the
    /// subject is a function of the join columns, or they hold a key of the
    /// parent's table), and unbounded when it can match several (fan-out).
    #[test]
    fn virtual_reference_counts_are_bounded_only_without_fan_out() {
        let maps = |parent_template: &str, parent_column: &str| {
            format!(
                r#"
                <#Parent> a rr:TriplesMap ;
                    rr:logicalTable [ rr:tableName "crm.parents" ] ;
                    rr:subjectMap [ rr:template "{parent_template}" ; rr:class ex:Parent ] .
                <#Child> a rr:TriplesMap ;
                    rr:logicalTable [ rr:tableName "crm.children" ] ;
                    rr:subjectMap [ rr:template "http://ex.org/child/{{id}}" ; rr:class ex:Child ] ;
                    rr:predicateObjectMap [ rr:predicate ex:parent ; rr:objectMap [
                        rr:parentTriplesMap <#Parent> ;
                        rr:joinCondition [ rr:child "parent_code" ; rr:parent "{parent_column}" ] ] ] .
                "#
            )
        };
        let tables = |parent_keys: &[&[&str]]| {
            vec![
                (
                    "crm.parents",
                    5,
                    Some(table_columns(parent_keys, &["id", "code"])),
                ),
                (
                    "crm.children",
                    8,
                    Some(table_columns(&[&["id"]], &["id", "parent_code"])),
                ),
            ]
        };
        let parent_ref = |info: &JsonValue| {
            let class_scoped = &info["stats"]["classes"]["http://ex.org/Child"]["properties"]
                ["http://ex.org/parent"];
            assert_eq!(
                class_scoped["ref-classes"]["http://ex.org/Parent"],
                JsonValue::Null,
                "{class_scoped}"
            );
            (
                count_and_bound(&info["stats"]["properties"]["http://ex.org/parent"]),
                class_scoped
                    .get("ref-classes-upper-bound")
                    .map(|b| b["http://ex.org/Parent"].clone()),
            )
        };
        // The parent's subject is minted from the join column: one subject per
        // key value, however many parent rows share it (a history table).
        let info = info_for(
            &maps("http://ex.org/parent/{code}", "code"),
            &tables(&[]),
            &[],
        );
        assert_eq!(parent_ref(&info), ((None, Some(8)), Some(json!(8))));
        // The join column is a key of the parent's table.
        let info = info_for(
            &maps("http://ex.org/parent/{id}", "code"),
            &tables(&[&["code"]]),
            &[],
        );
        assert_eq!(parent_ref(&info), ((None, Some(8)), Some(json!(8))));
        // Neither: one code can match several parents.
        let info = info_for(
            &maps("http://ex.org/parent/{id}", "code"),
            &tables(&[&["id"]]),
            &[],
        );
        assert_eq!(parent_ref(&info), ((None, None), None));
        // The child's class is unaffected.
        assert_eq!(
            count_and_bound(&info["stats"]["classes"]["http://ex.org/Child"]),
            (Some(8), None)
        );
    }

    /// A key declared on a filtered logical table (an `rr:sqlQuery` with a
    /// `WHERE`) does not make its count exact: no metadata knows how many rows
    /// the filter keeps, so the table's row count is the bound.
    #[test]
    fn virtual_counts_over_a_keyed_filtered_table_are_bounds() {
        let maps = r#"
            <#Current> a rr:TriplesMap ;
                rr:logicalTable [
                    rr:sqlQuery "SELECT * FROM crm.history WHERE is_current = 1" ;
                    f:key ( "id" ) ] ;
                rr:subjectMap [ rr:template "http://ex.org/customer/{id}" ; rr:class ex:Customer ] ;
                rr:predicateObjectMap [ rr:predicate ex:name ; rr:objectMap [ rr:column "name" ] ] .
        "#;
        let columns = Some(table_columns(&[], &["id", "name", "is_current"]));
        let info = info_for(maps, &[("crm.history", 30, columns)], &[]);
        assert_eq!(
            count_and_bound(&info["stats"]["classes"]["http://ex.org/Customer"]),
            (None, Some(30))
        );
        assert_eq!(
            count_and_bound(&info["stats"]["properties"]["http://ex.org/name"]),
            (None, Some(30))
        );
    }

    /// The metadata facts: a required column is non-null only through format
    /// version 2, and identifier fields are a key through version 3.
    #[cfg(feature = "iceberg")]
    #[test]
    fn virtual_table_columns_read_required_and_identifier_fields() {
        let metadata = |version: i32| {
            let json = format!(
                r#"{{"format-version":{version},"table-uuid":"00000000-0000-0000-0000-000000000000",
                "location":"file:///t","last-sequence-number":0,"last-updated-ms":0,"last-column-id":3,
                "current-schema-id":0,"schemas":[{{"type":"struct","schema-id":0,"identifier-field-ids":[1],
                "fields":[{{"id":1,"name":"id","required":true,"type":"long"}},
                          {{"id":2,"name":"name","required":false,"type":"string"}},
                          {{"id":3,"name":"score","required":true,"type":"double"}}]}}],
                "default-spec-id":0,"partition-specs":[{{"spec-id":0,"fields":[]}}],"last-partition-id":999,
                "default-sort-order-id":0,"sort-orders":[{{"order-id":0,"fields":[]}}],"properties":{{}},
                "current-snapshot-id":null,"snapshots":[],"snapshot-log":[],"metadata-log":[]}}"#
            );
            fluree_db_iceberg::metadata::TableMetadata::from_json(json.as_bytes())
                .expect("metadata")
        };
        let set = |names: &[&str]| -> std::collections::BTreeSet<String> {
            names.iter().map(ToString::to_string).collect()
        };
        let v2 = virtual_table_columns(&metadata(2)).expect("a schema");
        assert_eq!(v2.non_null, set(&["id", "score"]));
        assert_eq!(v2.key_usable, set(&["id", "name"]), "a double is no key");
        assert_eq!(v2.keys, vec![vec!["id".to_string()]]);
        let v3 = virtual_table_columns(&metadata(3)).expect("a schema");
        assert!(v3.non_null.is_empty(), "{v3:?}");
        assert_eq!(v3.keys, vec![vec!["id".to_string()]]);
        let v4 = virtual_table_columns(&metadata(4)).expect("a schema");
        assert!(v4.keys.is_empty(), "{v4:?}");
    }

    /// The typed `LedgerInfo` round-trips through JSON (so solo / conformance can
    /// `Deserialize` the wire response back into the shared type).
    #[test]
    fn test_ledger_info_json_roundtrips() {
        let record = virtual_record(&secret_bearing_config());
        let mapping = two_table_mapping();
        let mut counts = HashMap::new();
        counts.insert("openflights.airlines".to_string(), 100);
        counts.insert("openflights.routes".to_string(), 50);

        let built = build_virtual_ledger_info(&record, Some(&mapping), &iceberg_meta(), &counts);
        let as_value = serde_json::to_value(&built).unwrap();
        let back: LedgerInfo = serde_json::from_value(as_value.clone()).unwrap();
        assert_eq!(
            serde_json::to_value(&back).unwrap(),
            as_value,
            "LedgerInfo did not survive a JSON round-trip"
        );
    }

    const GOLDEN_VIRTUAL_FULL: &str = r#"{"ledger_id":"sales:main","t":42,"ledger":{"alias":"sales:main","t":42,"commit-t":null,"index-t":null,"flakes":150,"size":0,"named-graphs":[{"iri":"urn:default","g-id":0,"flakes":150,"size":0}]},"graph":"urn:default","stats":{"flakes":150,"size":0,"properties":{"http://ex.org/airline":{"count":null,"count-upper-bound":50,"datatypes":{"@id":null}},"http://ex.org/distance":{"count":50,"datatypes":{"xsd:string":50}},"http://ex.org/founded":{"count":100,"datatypes":{"xsd:integer":100}},"http://ex.org/name":{"count":100,"datatypes":{"xsd:string":100}}},"classes":{"http://ex.org/Airline":{"count":100,"properties":{"http://ex.org/founded":{"types":{"xsd:integer":100},"langs":{},"ref-classes":{}},"http://ex.org/name":{"types":{"xsd:string":100},"langs":{},"ref-classes":{}}}},"http://ex.org/Route":{"count":50,"properties":{"http://ex.org/airline":{"types":{"@id":null},"langs":{},"ref-classes":{"http://ex.org/Airline":null},"ref-classes-upper-bound":{"http://ex.org/Airline":50}},"http://ex.org/distance":{"types":{"xsd:string":50},"langs":{},"ref-classes":{}}}}}},"commit":null,"nameservice":{"@context":{"f":"https://ns.flur.ee/db#"},"@id":"f:sales:main","@type":["f:MappedSource","f:IcebergMapping"],"f:name":"sales","f:branch":"main","f:status":"ready","f:graphSourceConfig":{"@value":"{\"catalog\":{\"type\":\"rest\",\"uri\":\"https://polaris.example.com\",\"auth\":{\"type\":\"oauth2_client_credentials\",\"token_url\":\"https://polaris.example.com/tokens\",\"client_id\":\"svc-client\",\"client_secret\":\"[redacted]\"}},\"table\":\"openflights.airlines\"}"},"f:graphSourceDependencies":[]},"source":{"virtual":true,"type":"Iceberg","tables":["openflights.airlines","openflights.routes"],"snapshot":42,"catalog":{"type":"rest","uri":"https://polaris.example.com","warehouse":"wh1"},"table-row-counts":{"openflights.airlines":100,"openflights.routes":50}}}"#;

    const GOLDEN_VIRTUAL_NULL: &str = r#"{"ledger_id":"sales:main","t":42,"ledger":{"alias":"sales:main","t":42,"commit-t":null,"index-t":null,"flakes":null,"size":0,"named-graphs":[{"iri":"urn:default","g-id":0,"flakes":null,"size":0}]},"graph":"urn:default","stats":{"flakes":null,"size":0,"properties":{"http://ex.org/airline":{"count":null,"datatypes":{"@id":null}},"http://ex.org/distance":{"count":null,"datatypes":{"xsd:string":null}},"http://ex.org/founded":{"count":null,"datatypes":{"xsd:integer":null}},"http://ex.org/name":{"count":null,"datatypes":{"xsd:string":null}}},"classes":{"http://ex.org/Airline":{"count":null,"properties":{"http://ex.org/founded":{"types":{"xsd:integer":null},"langs":{},"ref-classes":{}},"http://ex.org/name":{"types":{"xsd:string":null},"langs":{},"ref-classes":{}}}},"http://ex.org/Route":{"count":null,"properties":{"http://ex.org/airline":{"types":{"@id":null},"langs":{},"ref-classes":{"http://ex.org/Airline":null}},"http://ex.org/distance":{"types":{"xsd:string":null},"langs":{},"ref-classes":{}}}}}},"commit":null,"nameservice":{"@context":{"f":"https://ns.flur.ee/db#"},"@id":"f:sales:main","@type":["f:MappedSource","f:IcebergMapping"],"f:name":"sales","f:branch":"main","f:status":"ready","f:graphSourceConfig":{"@value":"{}"},"f:graphSourceDependencies":[]},"source":{"virtual":true,"type":"Iceberg","tables":["openflights.airlines","openflights.routes"],"snapshot":42,"catalog":{"type":"rest","uri":"https://polaris.example.com","warehouse":"wh1"},"table-row-counts":{}}}"#;

    #[test]
    fn test_redact_graph_source_config_masks_oauth_secret() {
        let redacted = redact_graph_source_config(&secret_bearing_config());
        assert!(!redacted.contains(SECRET_PAT), "secret leaked: {redacted}");
        // Non-secret identifying fields survive.
        assert!(redacted.contains("https://polaris.example.com"));
        assert!(redacted.contains("svc-client"));
        assert!(redacted.contains("[redacted]"));
    }

    #[test]
    fn test_redact_graph_source_config_masks_env_default_but_keeps_var_name() {
        let config = r#"{"catalog":{"type":"rest","uri":"https://c.example.com",
            "auth":{"type":"bearer","token":{"env_var":"POLARIS_TOKEN",
            "default_val":"fallback-secret-value"}}},"table":"ns.t"}"#;
        let redacted = redact_graph_source_config(config);
        assert!(
            redacted.contains("POLARIS_TOKEN"),
            "env var name should survive: {redacted}"
        );
        assert!(
            !redacted.contains("fallback-secret-value"),
            "inline default secret leaked: {redacted}"
        );
    }

    #[test]
    fn test_redact_graph_source_config_masks_secret_keyed_array() {
        let config = r#"{"auth":{"token":["tok-1","tok-2"]},"table":"ns.t"}"#;
        let redacted = redact_graph_source_config(config);
        assert!(
            !redacted.contains("tok-1"),
            "array secret leaked: {redacted}"
        );
        assert!(
            !redacted.contains("tok-2"),
            "array secret leaked: {redacted}"
        );
        assert!(redacted.contains("[redacted]"));
        assert!(redacted.contains("ns.t"));
    }

    #[test]
    fn test_redact_graph_source_config_masks_unrecognized_secret_object_shape() {
        let config = r#"{"auth":{"client_secret":{"value":"s3cret-inner",
            "env_var":"POLARIS_SECRET","nested":{"deep":"s3cret-deep"}}}}"#;
        let redacted = redact_graph_source_config(config);
        assert!(
            !redacted.contains("s3cret-inner"),
            "object-wrapped secret leaked: {redacted}"
        );
        assert!(
            !redacted.contains("s3cret-deep"),
            "nested object secret leaked: {redacted}"
        );
        assert!(
            redacted.contains("POLARIS_SECRET"),
            "env var name should survive: {redacted}"
        );
    }

    #[test]
    fn test_generic_gs_info_omits_empty_config_regardless_of_whitespace() {
        for empty in ["", "{}", "{ }", "{\n}"] {
            let info = build_generic_graph_source_info(&virtual_record(empty));
            assert!(
                info.get("config").is_none(),
                "empty config {empty:?} should be omitted: {info}"
            );
        }
    }

    #[test]
    fn test_redact_graph_source_config_noop_for_nonsecret_is_byte_identical() {
        // A BM25 config has no secret keys -> returned unchanged (preserves the
        // exact `gs_record_to_jsonld` output the existing test locks in).
        let bm25 = r#"{"k1":1.2,"b":0.75}"#;
        assert_eq!(redact_graph_source_config(bm25), bm25);
    }

    #[test]
    fn test_gs_record_to_jsonld_redacts_secret_config() {
        let record = virtual_record(&secret_bearing_config());
        let json = gs_record_to_jsonld(&record);
        let serialized = serde_json::to_string(&json).unwrap();
        assert!(
            !serialized.contains(SECRET_PAT),
            "gs_record_to_jsonld leaked the secret: {serialized}"
        );
    }

    /// The lossless storage serialization of a real `IcebergGsConfig` DOES carry
    /// the secret (required for query-time catalog auth), but the redacted
    /// emission MUST NOT — the exact invariant a client-facing response needs.
    #[cfg(feature = "iceberg")]
    #[test]
    fn test_real_iceberg_config_redacts_on_emit() {
        use fluree_db_iceberg::auth::AuthConfig;
        use fluree_db_iceberg::config::{CatalogConfig, IoConfig, TableConfig};
        use fluree_db_iceberg::{ConfigValue, IcebergGsConfig};

        let cfg = IcebergGsConfig {
            catalog: CatalogConfig::Rest {
                catalog_type: "rest".to_string(),
                uri: "https://polaris.example.com".to_string(),
                auth: AuthConfig::OAuth2ClientCredentials {
                    token_url: "https://polaris.example.com/tokens".to_string(),
                    client_id: ConfigValue::literal("svc-client"),
                    client_secret: ConfigValue::literal(SECRET_PAT),
                    scope: Some("PRINCIPAL_ROLE:ALL".to_string()),
                    audience: None,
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
        };

        let stored = cfg.to_json().unwrap();
        assert!(
            stored.contains(SECRET_PAT),
            "storage serialization must be lossless"
        );

        let redacted = redact_graph_source_config(&stored);
        assert!(
            !redacted.contains(SECRET_PAT),
            "secret leaked on emit: {redacted}"
        );
        assert!(redacted.contains("https://polaris.example.com"));
        assert!(redacted.contains("svc-client"));
    }

    /// The redactor FAILS CLOSED: input it cannot parse as JSON (unreachable
    /// today — every stored config is serde-serialized) is replaced wholesale,
    /// never echoed. A redactor that cannot inspect its input must not forward it.
    #[test]
    fn test_redact_graph_source_config_fails_closed_on_non_json() {
        let out = redact_graph_source_config("client_secret=oops-not-json");
        assert!(
            !out.contains("oops-not-json"),
            "non-JSON input must not be echoed: {out}"
        );
        assert!(out.contains("redacted"), "placeholder expected: {out}");
    }

    /// VALUE-PATTERN BACKSTOP over EVERY `AuthConfig` variant: serialize each
    /// through the real storage path (`IcebergGsConfig::to_json`) with sentinel
    /// secrets in every secret-capable field (literal AND env-var-default
    /// `ConfigValue` forms) and assert redaction strips every sentinel. The
    /// wildcard-free `match` below is deliberate: adding a new `AuthConfig`
    /// variant stops this test compiling, forcing an explicit redaction
    /// decision (allowlist entry + a case here) before the variant can ship —
    /// the compile-time guard `is_secret_config_key`'s exact-match allowlist
    /// otherwise lacks.
    #[cfg(feature = "iceberg")]
    #[test]
    fn test_every_auth_config_variant_redacts_on_emit() {
        use fluree_db_iceberg::auth::{AuthConfig, ExternalAccountConfig, GoogleCredentials};
        use fluree_db_iceberg::config::{CatalogConfig, IoConfig, TableConfig};
        use fluree_db_iceberg::{ConfigValue, IcebergGsConfig};

        const SENTINEL_A: &str = "sentinel-secret-value-AAAA";
        const SENTINEL_B: &str = "sentinel-secret-value-BBBB";
        // A secret REFERENCE is not a secret; it must stay visible after redaction
        // (same policy as env-var names). Chosen so it shares no substring with the
        // sentinels above.
        const VISIBLE_REF: &str = "vault://team/ref-ID-VISIBLE";

        let auths: Vec<AuthConfig> = vec![
            AuthConfig::None,
            AuthConfig::Bearer {
                token: ConfigValue::literal(SENTINEL_A),
            },
            AuthConfig::Bearer {
                token: ConfigValue::Dynamic {
                    env_var: Some("MY_TOKEN".to_string()),
                    java_property: None,
                    default_val: Some(SENTINEL_B.to_string()),
                },
            },
            AuthConfig::OAuth2ClientCredentials {
                token_url: "https://c.example.com/tokens".to_string(),
                client_id: ConfigValue::literal("svc-client"),
                client_secret: ConfigValue::Dynamic {
                    env_var: Some("MY_SECRET".to_string()),
                    java_property: None,
                    default_val: Some(SENTINEL_A.to_string()),
                },
                scope: Some("PRINCIPAL_ROLE:ALL".to_string()),
                audience: None,
            },
            // SecretRef under the `client_secret` secret key: the opaque ref must
            // survive redaction (a reference is not a secret).
            AuthConfig::OAuth2ClientCredentials {
                token_url: "https://c.example.com/tokens".to_string(),
                client_id: ConfigValue::literal("svc-client"),
                client_secret: ConfigValue::SecretRef {
                    secret_ref: VISIBLE_REF.to_string(),
                },
                scope: None,
                audience: None,
            },
            // Metadata-server auth carries no secret (tokens are fetched at
            // runtime), so there is nothing to redact — but the canary below
            // still requires it to be covered.
            AuthConfig::GoogleMetadata {
                scopes: None,
                metadata_url: None,
            },
            // A service-account key file (stored under the generic name `key`),
            // as a literal and as an env var with an inline default; and as a
            // secret reference, which stays visible.
            AuthConfig::Google {
                credentials: GoogleCredentials::ServiceAccount {
                    key: ConfigValue::literal(format!(
                        r#"{{"type":"service_account","private_key":"{SENTINEL_A}"}}"#
                    )),
                },
                scopes: None,
                quota_project: Some("lake-project".to_string()),
            },
            AuthConfig::Google {
                credentials: GoogleCredentials::ServiceAccount {
                    key: ConfigValue::Dynamic {
                        env_var: Some("MY_TOKEN".to_string()),
                        java_property: None,
                        default_val: Some(SENTINEL_B.to_string()),
                    },
                },
                scopes: None,
                quota_project: None,
            },
            AuthConfig::Google {
                credentials: GoogleCredentials::ServiceAccount {
                    key: ConfigValue::SecretRef {
                        secret_ref: VISIBLE_REF.to_string(),
                    },
                },
                scopes: None,
                quota_project: None,
            },
            // A WIF configuration is not secret; the other sources carry none.
            AuthConfig::Google {
                credentials: GoogleCredentials::ExternalAccount {
                    config: ExternalAccountConfig::Inline(serde_json::Map::new()),
                },
                scopes: None,
                quota_project: None,
            },
        ];

        // Exhaustiveness canary — NO wildcard arm. A new AuthConfig variant
        // fails compilation here until it is covered above and its secret
        // fields earn allowlist entries.
        for auth in &auths {
            match auth {
                AuthConfig::None
                | AuthConfig::Bearer { .. }
                | AuthConfig::OAuth2ClientCredentials { .. }
                | AuthConfig::GoogleMetadata { .. }
                | AuthConfig::Google { .. } => {}
            }
        }

        for auth in auths {
            let cfg = IcebergGsConfig {
                catalog: CatalogConfig::Rest {
                    catalog_type: "rest".to_string(),
                    uri: "https://polaris.example.com".to_string(),
                    auth,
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
            };
            let stored = cfg.to_json().unwrap();
            let redacted = redact_graph_source_config(&stored);
            assert!(
                !redacted.contains(SENTINEL_A) && !redacted.contains(SENTINEL_B),
                "sentinel secret survived redaction: {redacted}"
            );
            // Env-var NAMES survive (they identify, not authenticate).
            if stored.contains("MY_TOKEN") {
                assert!(
                    redacted.contains("MY_TOKEN"),
                    "env var name lost: {redacted}"
                );
            }
            if stored.contains("MY_SECRET") {
                assert!(
                    redacted.contains("MY_SECRET"),
                    "env var name lost: {redacted}"
                );
            }
            // A SecretRef's opaque reference survives (it is not a secret).
            if stored.contains(VISIBLE_REF) {
                assert!(
                    redacted.contains(VISIBLE_REF),
                    "secret ref must stay visible on redaction: {redacted}"
                );
            }
        }
    }
}
