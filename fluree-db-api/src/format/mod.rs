//! Query result formatting
//!
//! This module provides formatters for converting `QueryResult` to various output formats:
//!
//! **JSON formats** (produce `serde_json::Value`):
//! - **JSON-LD Query** (`OutputFormat::JsonLd`): Simple JSON with compact IRIs
//! - **SPARQL JSON** (`OutputFormat::SparqlJson`): W3C SPARQL 1.1 Query Results JSON
//! - **TypedJson** (`OutputFormat::TypedJson`): Always includes explicit datatypes
//!
//! **Delimited-text formats** (produce `String` / `Vec<u8>` directly):
//! - **TSV** (`OutputFormat::Tsv`): Tab-separated values
//! - **CSV** (`OutputFormat::Csv`): Comma-separated values (RFC 4180)
//!
//! # Sync vs Async Formatting
//!
//! Most queries can use the synchronous `format_results()` function. However, **hydration
//! queries** require async database access for property expansion and must use
//! `format_results_async()` instead.
//!
//! # Delimited-Text Fast Path
//!
//! TSV and CSV bypass JSON DOM construction and JSON serialization.
//! Use `format_results_string()` or `QueryResult::to_tsv()` / `to_csv()` —
//! **not** `format_results()` (which returns `JsonValue`).
//!
//! # Example
//!
//! ```ignore
//! use fluree_db_api::format::{format_results, format_results_async, FormatterConfig};
//!
//! // For regular SELECT queries (sync)
//! let json = format_results(&result, &parsed.context, &ledger.snapshot, &FormatterConfig::jsonld())?;
//!
//! // For hydration queries (async)
//! let json = format_results_async(&result, &parsed.context, &ledger.snapshot, &FormatterConfig::jsonld()).await?;
//!
//! // For TSV/CSV (high-performance)
//! let tsv = result.to_tsv(&ledger.snapshot)?;
//! let csv = result.to_csv(&ledger.snapshot)?;
//! ```

mod agent_json;
mod answer;
pub mod config;
mod construct;
mod cypher;
pub mod cypher_typed;
pub mod datatype;
pub mod delimited;
mod graph_text;
mod hydration;
pub mod iri;
mod json_write;
mod jsonld;
mod materialize;
pub mod ndjson_stream;
mod rdf_xml;
mod service_description;
pub(crate) mod sparql;
mod sparql_xml;
mod typed;

/// A language-tagged string as a JSON-LD value object: `@language`, and
/// `@direction` when the tag carries an RDF 1.2 base direction (`ar--rtl`).
pub(crate) fn language_tagged(value: serde_json::Value, tag: &str) -> serde_json::Value {
    let mut obj = serde_json::Map::new();
    obj.insert("@value".to_string(), value);
    insert_language(&mut obj, tag);
    serde_json::Value::Object(obj)
}

/// `tag` into a JSON-LD value object as `@language`, and `@direction` when
/// it carries a base direction.
pub(crate) fn insert_language(obj: &mut serde_json::Map<String, serde_json::Value>, tag: &str) {
    let (language, direction) = fluree_vocab::rdf::split_base_direction(tag);
    obj.insert("@language".to_string(), language.into());
    if let Some(direction) = direction {
        obj.insert("@direction".to_string(), direction.into());
    }
}

/// `tag` as the `@language` entry of a value object being written, and its
/// `@direction` entry when it carries a base direction.
pub(crate) fn push_language(out: &mut String, tag: &str) {
    let (language, direction) = fluree_vocab::rdf::split_base_direction(tag);
    out.push_str(r#","@language":"#);
    json_write::push_json_string(out, language);
    if let Some(direction) = direction {
        out.push_str(r#","@direction":"#);
        json_write::push_json_string(out, direction);
    }
}

/// A triple term's subject, predicate and object as the bindings a formatter
/// renders: nodes, or an object literal with its datatype or language tag (a
/// nested term among them, which the formatter renders recursively).
pub(crate) fn triple_term_components(
    term: &fluree_db_core::TripleTermValue,
) -> [fluree_db_query::binding::Binding; 3] {
    use fluree_db_query::binding::Binding;
    [
        Binding::sid(term.s.clone()),
        Binding::sid(term.p.clone()),
        Binding::term_object(term),
    ]
}

/// `{"@id": iri}`, moving the IRI into the value. `json!` would serialize it by
/// reference, copying the string a second time.
///
/// The map is not pre-sized: a one-entry `with_capacity` map shifted glibc's
/// allocation pattern into returning and refaulting heap pages on every row.
pub(crate) fn id_object(iri: std::borrow::Cow<'_, str>) -> JsonValue {
    let mut node = serde_json::Map::new();
    node.insert("@id".to_string(), JsonValue::String(iri.into_owned()));
    JsonValue::Object(node)
}

/// A triple term as a JSON-LD-star embedded node, `{"@id": {"@id": s, p: o}}`
/// (JSON-LD 1.1 has no triple terms). `object` renders a literal object, or a
/// nested term, as the calling formatter renders that value anywhere else.
pub(crate) fn triple_term_node(
    term: &fluree_db_core::TripleTermValue,
    compactor: &IriCompactor,
    object: impl FnOnce(&fluree_db_query::binding::Binding) -> Result<JsonValue>,
) -> Result<JsonValue> {
    let [_, _, o] = triple_term_components(term);
    let o = match &term.o {
        fluree_db_core::FlakeValue::Ref(sid) => {
            id_object(compactor.compact_node(NodeRef::Sid(sid))?)
        }
        _ => object(&o)?,
    };
    let mut node = serde_json::Map::with_capacity(2);
    node.insert(
        "@id".to_string(),
        JsonValue::String(compactor.compact_node(NodeRef::Sid(&term.s))?.into_owned()),
    );
    node.insert(compactor.compact_sid(&term.p)?, o);
    Ok(json!({ "@id": node }))
}

// Every wildcard formatter (SPARQL JSON, SPARQL XML, JSON-LD, typed,
// agent-JSON, delimited) routes through this predicate so the rule stays
// consistent across output shapes.
pub(crate) use fluree_db_query::var_registry::is_internal_var_name;
mod xml_escape;

pub use answer::JsonParts;
pub(crate) use answer::{tree_text, ByteLimit, PartsWriter, Render, Rendered};
pub use config::{AgentJsonContext, FormatterConfig, OutputFormat, QueryOutput};
pub use iri::{IriCompactor, NodeRef};
pub use service_description::sparql_service_description;
pub use sparql::compute_head as sparql_head;

use crate::QueryResult;
use fluree_db_core::LedgerSnapshot;
use fluree_db_core::{FuelExceededError, GraphDbRef, Tracker};
#[cfg(feature = "iceberg")]
use fluree_db_query::binding::Binding;
use fluree_graph_json_ld::ParsedContext;
use serde_json::{json, Value as JsonValue};

/// Serialize a graph-source subgraph-crawl's OBJECT-position binding as a
/// JSON-LD node-document value, at parity with native hydration
/// ([`hydration`]), for the crawl expander ([`crate::graph_source::crawl`]).
///
/// This is the node-document-aware facade that replaces the two flat-select
/// `jsonld::format_binding_with_result` call sites in the crawl. Unlike that
/// flat formatter, it treats the value as a node-document object slot:
///
/// - an object-position IRI / reference (`Binding::Iri`, and defensively `Sid` /
///   `IriMatch`) becomes a JSON-LD node reference `{"@id": <compacted>}` — NOT a
///   bare string — compacted with the SAME id-compactor the crawl uses for the
///   subject `@id` (`compact_id_iri` / `compact_id_sid`, never the `@vocab`
///   predicate compactor), so a foreign-key ref's `@id` is byte-identical to the
///   target subject's own `@id` and forward navigation resolves (defect D1);
/// - a literal is shaped per `config.format`, so a `typed-json` crawl reaches the
///   typed value-object formatter (`{"@value","@type"}`) instead of silently
///   getting default JSON-LD shaping (defect D2), and a boolean the R2RML
///   operator left as a string is coerced back to a real JSON boolean in BOTH
///   formats, matching native (`true`, not `"true"` — defect D3).
///
/// The crawl shapes the root `@id` and `@type` itself; those never reach here.
#[cfg(feature = "iceberg")]
pub(crate) fn format_node_object_binding(
    result: &QueryResult,
    binding: &Binding,
    compactor: &IriCompactor,
    config: &FormatterConfig,
) -> Result<JsonValue> {
    // Encoded bindings can't be branched on structurally; materialize first
    // (the underlying formatters would do this too).
    if binding.is_encoded() {
        let materialized = materialize::materialize_binding(result, binding)?;
        return format_node_object_binding(result, &materialized, compactor, config);
    }
    // Object-position node reference → `{"@id": <compacted>}`, compacted as
    // the subject `@id` is so the two match; native hydration does the same at
    // the object position (`hydration.rs` ref arm).
    if let Some(node) = NodeRef::of(binding) {
        return Ok(id_object(compactor.compact_node(node)?));
    }
    match binding {
        // Literal: coerce a stringly boolean to a real bool (D3), then shape per
        // the requested format (D2).
        Binding::Lit { .. } => {
            let coerced = coerce_bool_literal(binding, compactor);
            format_scalar_binding(
                result,
                coerced.as_ref().unwrap_or(binding),
                compactor,
                config,
            )
        }
        // Grouped / List / Map / Path / Rel / Unbound are not node-document object
        // shapes on the crawl path, but route them through the same
        // format-appropriate path for completeness rather than a silent default.
        _ => format_scalar_binding(result, binding, compactor, config),
    }
}

/// Shape a non-reference binding per `config.format`: `typed-json` reaches the
/// typed value-object formatter; every other format keeps the default JSON-LD
/// shaping (byte-identical to the crawl's prior behavior for the default path).
#[cfg(feature = "iceberg")]
fn format_scalar_binding(
    result: &QueryResult,
    binding: &Binding,
    compactor: &IriCompactor,
    config: &FormatterConfig,
) -> Result<JsonValue> {
    match config.format {
        OutputFormat::TypedJson => typed::format_binding_with_result(result, binding, compactor),
        _ => jsonld::format_binding_with_result(result, binding, compactor),
    }
}

/// The R2RML operator's `encode` coerces numeric literals to typed `FlakeValue`s
/// but leaves an `xsd:boolean` object as a `FlakeValue::String` (`"true"` /
/// `"false"`); native hydration stores and emits a real boolean. Coerce the
/// string back so BOTH the default and typed formatters emit a JSON boolean, not
/// a string. Returns `None` — keep the original binding — for every non-boolean
/// literal: numerics are already typed by `encode`, and strings / temporals keep
/// their operator-produced lexical form.
#[cfg(feature = "iceberg")]
fn coerce_bool_literal(binding: &Binding, compactor: &IriCompactor) -> Option<Binding> {
    use fluree_db_core::{coerce_value, FlakeValue};
    let Binding::Lit {
        val: FlakeValue::String(s),
        dtc,
        ..
    } = binding
    else {
        return None;
    };
    let dt_sid = dtc.datatype();
    if compactor.decode_sid(dt_sid).ok()? != fluree_vocab::xsd::BOOLEAN {
        return None;
    }
    match coerce_value(FlakeValue::String(s.clone()), fluree_vocab::xsd::BOOLEAN) {
        Ok(coerced @ FlakeValue::Boolean(_)) => Some(Binding::lit(coerced, dt_sid.clone())),
        _ => None,
    }
}

/// The snapshot `result` was read from: its read view's
/// ([`QueryResult::read_view`]) when it carries one, else `snapshot`. Every
/// formatter renders from it, so a result formats the same whichever view
/// the caller passes.
pub(crate) fn read_snapshot<'a>(
    result: &'a QueryResult,
    snapshot: &'a LedgerSnapshot,
) -> &'a LedgerSnapshot {
    result
        .read_view
        .as_ref()
        .map_or(snapshot, |v| v.snapshot.as_ref())
}

/// [`read_snapshot`] for a [`GraphDbRef`]: the state `result` was read from,
/// else `db`.
pub(crate) fn read_db<'a>(result: &'a QueryResult, db: GraphDbRef<'a>) -> GraphDbRef<'a> {
    result
        .read_view
        .as_ref()
        .map_or(db, crate::view::ReadView::as_graph_db_ref)
}

/// Error type for formatting operations
#[derive(Debug, thiserror::Error)]
pub enum FormatError {
    /// JSON serialization error
    #[error("JSON serialization error: {0}")]
    Json(#[from] serde_json::Error),

    /// Unknown namespace code (Sid could not be decoded to IRI)
    #[error("Unknown namespace code: {0}")]
    UnknownNamespace(u16),

    /// Invalid binding state encountered
    #[error("Invalid binding state: {0}")]
    InvalidBinding(String),

    /// Fuel limit exceeded during formatting (expansion)
    #[error(transparent)]
    FuelExceeded(#[from] FuelExceededError),

    /// A read the ledger's index cannot answer
    #[error(transparent)]
    Query(#[from] fluree_db_query::QueryError),

    /// A residency FETCH failed while recovering a formatting-time miss
    /// (wasm32 / the `residency` feature). Distinct from
    /// [`InvalidBinding`](Self::InvalidBinding) on purpose: the bindings are
    /// fine and the request is fine — the bytes needed to materialize them
    /// could not be retrieved. Folding it into `InvalidBinding` made the
    /// shell's mapping read a network failure as "your data is malformed"
    /// and answer 400 to something a retry can fix.
    #[error("Residency fetch failed: {0}")]
    ResidencyFetch(String),

    /// The answer passed the response size limit (see
    /// [`QueryExecutionOptions::with_max_response_bytes`](crate::QueryExecutionOptions::with_max_response_bytes))
    /// while it was being written, and was dropped unfinished.
    #[error(
        "the query answer passed the response size limit of {limit} bytes while it was being \
         written; page through it with LIMIT and OFFSET, or read it from the streaming query \
         endpoint, which this limit does not apply to"
    )]
    ResponseTooLarge {
        /// The limit, in bytes.
        limit: usize,
    },
}

/// Result type for formatting operations
pub type Result<T> = std::result::Result<T, FormatError>;

/// The Cypher tabular result (columns + rows) with **RDF-faithful** cell
/// values — `{"@value":…,"@type":…}` literals and `{"@id":…}` refs survive,
/// unlike the flattened Cypher-JSON envelope. Transports with richer type
/// systems (Bolt/PackStream) consume this so each maps datatypes once,
/// sharing the per-binding conversion with the JSON formatter.
pub fn format_cypher_table(
    result: &QueryResult,
    context: &ParsedContext,
    snapshot: &LedgerSnapshot,
) -> Result<(Vec<String>, Vec<Vec<JsonValue>>)> {
    let compactor = IriCompactor::new(snapshot.shared_namespaces(), context);
    cypher::table(result, &compactor)
}

/// The typed counterpart of [`format_cypher_table`]: node refs hydrate into
/// [`cypher_typed::CypherNode`], relationships/paths/temporals stay typed.
/// Async (per-node property fetch); errors under a view policy.
pub async fn format_cypher_typed_table(
    result: &QueryResult,
    context: &ParsedContext,
    view: &crate::view::GraphDb,
) -> Result<(Vec<String>, Vec<Vec<cypher_typed::CypherCell>>)> {
    let compactor = IriCompactor::new(view.snapshot.shared_namespaces(), context);
    cypher_typed::typed_table(result, &compactor, view).await
}

/// Format query results to JSON using the specified configuration
///
/// This is the main entry point for formatting. It dispatches to the appropriate
/// formatter based on `config.format`.
///
/// # Arguments
///
/// * `result` - Query result to format
/// * `context` - Parsed @context from the query (for IRI compaction)
/// * `snapshot` - Database snapshot (for namespace code lookup)
/// * `config` - Formatting configuration
///
/// # Returns
///
/// A `serde_json::Value` containing the formatted results
pub fn format_results(
    result: &QueryResult,
    context: &ParsedContext,
    snapshot: &LedgerSnapshot,
    config: &FormatterConfig,
) -> Result<JsonValue> {
    let snapshot = read_snapshot(result, snapshot);
    // Delimited-text formats produce bytes/String, not JsonValue. Reject early.
    if matches!(
        config.format,
        OutputFormat::Tsv | OutputFormat::Csv | OutputFormat::SparqlXml
    ) || config.is_graph_text()
    {
        return Err(FormatError::InvalidBinding(format!(
            "{:?} format produces bytes/String, not JsonValue. \
             Use format_results_string() or QueryResult::to_tsv()/to_csv() instead \
             (or, on a query builder, execute_formatted_string() / execute_tracked_string()).",
            config.format
        )));
    }

    let compactor = IriCompactor::new(snapshot.shared_namespaces(), context)
        .with_absolute_iris(config.absolute_iris);

    // CONSTRUCT / DESCRIBE produce a graph, not a binding table, so the only
    // sensible JSON rendering is JSON-LD. Any JSON-producing format request
    // (including the SPARQL default `SparqlJson`) is coerced to JSON-LD rather
    // than rejected — a graph has no SPARQL-results-JSON / TypedJson / AgentJson
    // form. The graph text formats and the delimited formats never reach here:
    // they are bytes formats handled (or rejected) earlier on the string path.
    // See issue #1274.
    if result.output.construct_template().is_some() {
        return construct::format(result, &compactor);
    }

    // ASK queries: return boolean based on solution existence
    if let Some(result) = format_ask(result, config) {
        return result;
    }

    // Hydration queries require async formatting for database access
    if result.output.has_hydration() {
        return Err(FormatError::InvalidBinding(
            "Hydration queries require async database access for property expansion. \
             Use format_results_async() instead of format_results()."
                .to_string(),
        ));
    }

    // SELECT query dispatch
    let _units = fluree_db_binary_index::UnitMemoScope::enter();
    match config.format {
        OutputFormat::JsonLd => jsonld::format(result, &compactor, config),
        OutputFormat::SparqlJson => sparql::format(result, &compactor, config),
        OutputFormat::TypedJson => typed::format(result, &compactor, config),
        OutputFormat::AgentJson => agent_json::format(result, &compactor, config),
        OutputFormat::CypherJson => cypher::format(result, &compactor, config),
        OutputFormat::SparqlXml => Err(FormatError::InvalidBinding(
            "SPARQL XML produces String, not JsonValue. Use format_results_string() instead."
                .to_string(),
        )),
        OutputFormat::RdfXml
        | OutputFormat::Turtle
        | OutputFormat::NTriples
        | OutputFormat::TriG
        | OutputFormat::NQuads => Err(FormatError::InvalidBinding(format!(
            "{:?} produces String, not JsonValue. Use format_results_string() instead.",
            config.format
        ))),
        OutputFormat::Tsv | OutputFormat::Csv => {
            unreachable!("Delimited formats rejected before dispatch")
        }
    }
}

/// True when the JSON **string** output for this result can be produced by the
/// allocation-light streaming serializers instead of building (and then
/// re-serializing) a `serde_json::Value` DOM.
///
/// The DOM path handles every excluded case identically and remains the
/// reference implementation:
/// - `pretty` — uses serde's pretty-printer
/// - `select_one` — single-row output; per-format shaping quirks, and the win
///   from streaming is negligible for one row
/// - ASK — tiny boolean envelope
/// - CONSTRUCT/DESCRIBE — coerced to a JSON-LD graph (`construct::format`)
/// - hydration — async DB expansion during formatting
fn json_stream_eligible(result: &QueryResult, config: &FormatterConfig) -> bool {
    !config.pretty
        && matches!(
            config.format,
            OutputFormat::JsonLd
                | OutputFormat::SparqlJson
                | OutputFormat::TypedJson
                | OutputFormat::AgentJson
        )
        && !result.output.is_select_one()
        && !result.output.is_ask()
        && result.output.construct_template().is_none()
        && !result.output.has_hydration()
}

/// Dispatch a stream-eligible result to the matching streaming JSON serializer.
/// Each `format_string` is parity-tested to be byte-identical to
/// `serde_json::to_string(&<dom format>(...))`. Each stops as soon as its text
/// passes `limit`.
fn stream_json(
    result: &QueryResult,
    compactor: &IriCompactor,
    config: &FormatterConfig,
    limit: ByteLimit,
) -> Result<String> {
    let _units = fluree_db_binary_index::UnitMemoScope::enter();
    match config.format {
        OutputFormat::JsonLd => jsonld::format_string(result, compactor, config, limit),
        OutputFormat::SparqlJson => sparql::format_string(result, compactor, config, limit),
        OutputFormat::TypedJson => typed::format_string(result, compactor, config, limit),
        OutputFormat::AgentJson => agent_json::format_string(result, compactor, config, limit),
        _ => unreachable!("stream_json only called for JSON formats (see json_stream_eligible)"),
    }
}

/// Format query results to a JSON string
///
/// Convenience function that formats and serializes in one step.
/// Respects `config.pretty` for formatting.
///
/// Note: For hydration queries, use `format_results_string_async()` instead.
pub fn format_results_string(
    result: &QueryResult,
    context: &ParsedContext,
    snapshot: &LedgerSnapshot,
    config: &FormatterConfig,
) -> Result<String> {
    // The state the query read, as `format_results` reads it.
    let snapshot = read_snapshot(result, snapshot);
    // Delimited, XML and graph text: no JSON DOM, no JSON serialization.
    if let Some(text) = format_text_without_tree(result, context, snapshot, config, ByteLimit::NONE)
    {
        return text;
    }

    // Stream JSON straight to a String for the common SELECT case, skipping the
    // serde_json::Value DOM and its second serialization pass.
    if json_stream_eligible(result, config) {
        let compactor = IriCompactor::new(snapshot.shared_namespaces(), context)
            .with_absolute_iris(config.absolute_iris);
        return stream_json(result, &compactor, config, ByteLimit::NONE);
    }

    let value = format_results(result, context, snapshot, config)?;

    if config.pretty {
        Ok(serde_json::to_string_pretty(&value)?)
    } else {
        Ok(serde_json::to_string(&value)?)
    }
}

// ============================================================================
// ASK formatting
// ============================================================================

/// If this is an ASK query, produce the result directly.
/// Returns `None` for non-ASK queries (caller continues to normal dispatch).
fn format_ask(result: &QueryResult, config: &FormatterConfig) -> Option<Result<JsonValue>> {
    if !result.output.is_ask() {
        return None;
    }
    let has_solution = result.batches.iter().any(|b| !b.is_empty());
    Some(match config.format {
        OutputFormat::SparqlJson => Ok(json!({"head": {}, "boolean": has_solution})),
        _ => Ok(JsonValue::Bool(has_solution)),
    })
}

// ============================================================================
// Async formatting (required for hydration)
// ============================================================================

/// Format query results to JSON using async database access
///
/// This is the async entry point for formatting. It supports all query types including
/// **hydration queries** which require database access during formatting for property
/// expansion.
///
/// For non-hydration queries, this delegates to the sync formatters internally.
///
/// # Arguments
///
/// * `result` - Query result to format
/// * `context` - Parsed @context from the query (for IRI compaction)
/// * `snapshot` - Database snapshot (for namespace code lookup and property fetching)
/// * `config` - Formatting configuration
///
/// # Returns
///
/// A `serde_json::Value` containing the formatted results
///
/// # The state and policy a crawl renders from
///
/// A result a view query produced carries the state it read
/// ([`QueryResult::read_view`]), and is formatted from that state under the
/// policy that judged its rows, in place of `db` and `policy`: a crawl cannot
/// show what the query's own policy hid, whichever view the caller passes.
/// `policy` decides only for a result whose query ran under none, where
/// `Some` filters the flakes hydration fetches and `None` filters nothing.
pub async fn format_results_async(
    result: &QueryResult,
    context: &ParsedContext,
    db: GraphDbRef<'_>,
    config: &FormatterConfig,
    policy: Option<&fluree_db_policy::PolicyContext>,
    tracker: Option<&Tracker>,
) -> Result<JsonValue> {
    let db = read_db(result, db);
    let policy = result
        .read_view
        .as_ref()
        .and_then(|v| v.policy())
        .or(policy);

    // Residency mode (wasm32 / the `residency` feature): formatting is the
    // SECOND frame that can take a residency miss. Execution emits
    // `Binding::Encoded*` for late materialization, and those ids are only
    // resolved to IRIs and literals here — through forward packs the
    // execution round often never touched. So a query whose execution
    // succeeded still needs the drain/fetch/re-run loop around formatting,
    // or the first peer query dies with "content not resident: forward-pack
    // … (fetch and retry)". Formatting is a pure function of resident state,
    // so re-running it is always safe; the in-flight guard pins what earlier
    // rounds made resident, which is what makes progress monotone.
    #[cfg(any(target_arch = "wasm32", feature = "residency"))]
    if let Some(cs) = crate::residency::content_store(db.snapshot) {
        let _guard = cs.query_guard();
        let mut budget = fluree_db_binary_index::read::need_fetch::RetryBudget::default();
        // Formatting is pure and a failed round's work is discarded, so N
        // retry rounds must charge the fuel of ONE round, not N — otherwise a
        // query near its budget fails `FuelExceeded` merely for missing
        // residency N times, and on a peer, misses are the NORMAL first-query
        // path. Snapshot once, roll back before each retry; the successful
        // round's charge stands. Sound here because execution has already
        // finished — this frame is the tracker's sole fuel writer.
        let fuel_snapshot = tracker.and_then(Tracker::current_micro_fuel);
        loop {
            match format_results_async_inner(result, context, db, config, policy, tracker).await {
                Ok(v) => return Ok(v),
                Err(e) => {
                    let retried = budget
                        .after_error(
                            cs.as_ref(),
                            fluree_db_binary_index::read::need_fetch::DEFAULT_FETCH_WIDTH,
                        )
                        .await
                        .map_err(|re| FormatError::ResidencyFetch(re.to_string()))?;
                    if retried {
                        if let (Some(t), Some(snap)) = (tracker, fuel_snapshot) {
                            t.restore_micro_fuel(snap);
                        }
                        tracing::debug!(
                            rounds = budget.rounds(),
                            fetched_total = budget.fetched_total(),
                            "formatting residency retry round"
                        );
                        continue;
                    }
                    return Err(e);
                }
            }
        }
    }
    format_results_async_inner(result, context, db, config, policy, tracker).await
}

/// The formatting body. Called directly off residency targets, and once per
/// retry round on them — see [`format_results_async`].
async fn format_results_async_inner(
    result: &QueryResult,
    context: &ParsedContext,
    db: GraphDbRef<'_>,
    config: &FormatterConfig,
    policy: Option<&fluree_db_policy::PolicyContext>,
    tracker: Option<&Tracker>,
) -> Result<JsonValue> {
    // Delimited-text formats produce bytes/String, not JsonValue. Reject early.
    if matches!(config.format, OutputFormat::Tsv | OutputFormat::Csv) {
        return Err(FormatError::InvalidBinding(format!(
            "{:?} format produces bytes/String, not JsonValue. \
             Use format_results_string() or QueryResult::to_tsv()/to_csv() instead \
             (or, on a query builder, execute_formatted_string() / execute_tracked_string()).",
            config.format
        )));
    }

    let compactor = IriCompactor::new(db.snapshot.shared_namespaces(), context)
        .with_absolute_iris(config.absolute_iris);

    // CONSTRUCT / DESCRIBE produce a graph (sync, no DB access needed); coerce
    // any JSON-producing format to JSON-LD rather than rejecting it. RDF/XML and
    // delimited formats are handled on the string/bytes path and never reach
    // here. See the sync `format_results` above and issue #1274.
    if result.output.construct_template().is_some() {
        return construct::format(result, &compactor);
    }

    // ASK queries: return boolean based on solution existence
    if let Some(result) = format_ask(result, config) {
        return result;
    }

    // Hydration queries use async formatter with DB access
    if result.output.has_hydration() {
        if !matches!(
            config.format,
            OutputFormat::JsonLd | OutputFormat::TypedJson
        ) {
            return Err(FormatError::InvalidBinding(
                "Hydration only supports JSON-LD and TypedJson output formats".to_string(),
            ));
        }
        // For cross-ledger queries (connection/dataset), the result carries a
        // composite overlay merging data from all queried ledgers. The
        // expansion must use this overlay so it can resolve references that
        // span ledger boundaries (e.g. a movie's `isBasedOn` pointing to a
        // book in a different ledger).
        let hydration_db = match (&result.novelty, result.t) {
            (Some(novelty), Some(t)) => GraphDbRef::new(db.snapshot, db.g_id, novelty.as_ref(), t),
            // Multi-ledger dataset results may carry a composite overlay but no
            // meaningful shared `t`; keep the primary view's real bound instead
            // of imposing a synthetic dataset-wide max.
            (Some(novelty), None) => GraphDbRef::new(db.snapshot, db.g_id, novelty.as_ref(), db.t),
            (None, _) => db,
        };
        let v = hydration::format_async(result, hydration_db, &compactor, config, policy, tracker)
            .await?;
        // Hydration formatter returns an array of rows; honor selectOne by
        // returning the first row (or null if empty).
        return if result.output.is_select_one() {
            match v {
                JsonValue::Array(mut rows) => Ok(rows.drain(..).next().unwrap_or(JsonValue::Null)),
                other => Ok(other),
            }
        } else {
            Ok(v)
        };
    }

    // SELECT query dispatch (sync formatters)
    let _units = fluree_db_binary_index::UnitMemoScope::enter();
    match config.format {
        OutputFormat::JsonLd => jsonld::format(result, &compactor, config),
        OutputFormat::SparqlJson => sparql::format(result, &compactor, config),
        OutputFormat::TypedJson => typed::format(result, &compactor, config),
        OutputFormat::AgentJson => agent_json::format(result, &compactor, config),
        OutputFormat::CypherJson => cypher::format(result, &compactor, config),
        OutputFormat::SparqlXml => Err(FormatError::InvalidBinding(
            "SPARQL XML produces String, not JsonValue. Use format_results_string_async() \
             (or, on a query builder, execute_formatted_string() / execute_tracked_string()) \
             instead."
                .to_string(),
        )),
        OutputFormat::RdfXml
        | OutputFormat::Turtle
        | OutputFormat::NTriples
        | OutputFormat::TriG
        | OutputFormat::NQuads => Err(FormatError::InvalidBinding(format!(
            "{:?} produces String, not JsonValue. Use format_results_string_async() \
             (or, on a query builder, execute_formatted_string() / execute_tracked_string()) \
             instead.",
            config.format
        ))),
        OutputFormat::Tsv | OutputFormat::Csv => {
            unreachable!("Delimited formats rejected before dispatch")
        }
    }
}

/// Dataset-aware async formatting (multi-ledger).
///
/// Like [`format_results_async`], but for queries that span multiple ledgers:
/// **hydration** expansion routes each subject to its home-ledger view so
/// properties and `@id`s decode against the ledger that stores them, under that
/// ledger's own policy (issue #1259). Non-hydration output (flat SELECT,
/// CONSTRUCT, ASK) is dict-independent for cross-ledger IRIs — those carry
/// `IriMatch.iri` — so it formats against the dataset's primary view exactly as
/// before. A one-graph dataset formats as [`format_results_async`] does for
/// its graph, from the state the query read.
pub async fn format_results_async_dataset(
    result: &QueryResult,
    context: &ParsedContext,
    dataset: &crate::view::DataSetDb,
    config: &FormatterConfig,
    tracker: Option<&Tracker>,
) -> Result<JsonValue> {
    if matches!(config.format, OutputFormat::Tsv | OutputFormat::Csv) {
        return Err(FormatError::InvalidBinding(format!(
            "{:?} format produces bytes/String, not JsonValue. \
             Use format_results_string() or QueryResult::to_tsv()/to_csv() instead \
             (or, on a query builder, execute_formatted_string() / execute_tracked_string()).",
            config.format
        )));
    }

    if result.output.has_hydration() {
        if !matches!(
            config.format,
            OutputFormat::JsonLd | OutputFormat::TypedJson
        ) {
            return Err(FormatError::InvalidBinding(
                "Hydration only supports JSON-LD and TypedJson output formats".to_string(),
            ));
        }
        // A one-graph dataset's query records the state it read, with the
        // policy that judged its rows: its crawl renders from that state, as
        // the single-view formatter does, not from the member as stored.
        let one_graph =
            dataset.default.len() == 1 && dataset.named.is_empty() && !dataset.is_history_mode();
        if let (true, Some(_), Some(primary)) = (one_graph, &result.read_view, dataset.primary()) {
            return format_results_async(
                result,
                context,
                primary.as_graph_db_ref(),
                config,
                primary.policy(),
                tracker,
            )
            .await;
        }

        // SEAM (#1775): this branch calls hydration directly and is NOT
        // wrapped in the residency drain/fetch/re-run loop that
        // `format_results_async` puts around single-ledger formatting, so on
        // a residency-backed target a mid-hydration miss would be
        // unrecoverable. The browser peer is single-ledger today, so no
        // residency store reaches here — but that invariant is now ENFORCED
        // (typed refusal below), not narrated. The real fix — hoisting the
        // loop into a helper both paths call, with per-graph store routing —
        // is tracked in #1775.
        #[cfg(any(target_arch = "wasm32", feature = "residency"))]
        for graph in dataset.graphs() {
            if crate::residency::content_store(&graph.snapshot).is_some() {
                return Err(FormatError::InvalidBinding(
                    "dataset hydration on a residency-backed (browser peer) target is not \
                     supported yet: a formatting miss here would be unrecoverable. \
                     Tracked in https://github.com/fluree/db/issues/1775"
                        .to_string(),
                ));
            }
        }
        let v = hydration::format_async_dataset(result, dataset, context, config, tracker).await?;
        return if result.output.is_select_one() {
            match v {
                JsonValue::Array(mut rows) => Ok(rows.drain(..).next().unwrap_or(JsonValue::Null)),
                other => Ok(other),
            }
        } else {
            Ok(v)
        };
    }

    // Non-hydration: format against the primary view. Cross-ledger subject/ref
    // IRIs in flat SELECT / CONSTRUCT come from `IriMatch.iri` (dict-independent),
    // so the single primary dict is sufficient.
    let primary = dataset.primary().ok_or_else(|| {
        FormatError::InvalidBinding("dataset has no graphs for formatting".to_string())
    })?;
    format_results_async(
        result,
        context,
        primary.as_graph_db_ref(),
        config,
        None,
        tracker,
    )
    .await
}

/// Format query results to a JSON string using async database access
///
/// Async convenience function that formats and serializes in one step.
/// Respects `config.pretty` for formatting.
///
/// Required for hydration queries. For other queries, can use sync version.
///
/// # The state and policy a crawl renders from
///
/// As [`format_results_async`]: a result that carries the state its query
/// read is formatted from it, under the policy that judged its rows. `policy`
/// decides only for a result whose query ran under none.
pub async fn format_results_string_async(
    result: &QueryResult,
    context: &ParsedContext,
    db: GraphDbRef<'_>,
    config: &FormatterConfig,
    policy: Option<&fluree_db_policy::PolicyContext>,
) -> Result<String> {
    format_results_text_async(result, context, db, config, policy, ByteLimit::NONE).await
}

/// [`format_results_string_async`], stopping as soon as the text passes
/// `limit`.
pub(crate) async fn format_results_text_async(
    result: &QueryResult,
    context: &ParsedContext,
    db: GraphDbRef<'_>,
    config: &FormatterConfig,
    policy: Option<&fluree_db_policy::PolicyContext>,
    limit: ByteLimit,
) -> Result<String> {
    render_async(
        result,
        context,
        db,
        config,
        policy,
        None,
        Render::Text,
        limit,
    )
    .await?
    .into_text(limit)
}

/// The text of a format no tree is built for (TSV, CSV, SPARQL Results XML
/// and the graph text formats), from `snapshot`; `None` for a JSON format.
fn format_text_without_tree(
    result: &QueryResult,
    context: &ParsedContext,
    snapshot: &LedgerSnapshot,
    config: &FormatterConfig,
    limit: ByteLimit,
) -> Option<Result<String>> {
    match config.format {
        OutputFormat::Tsv | OutputFormat::Csv => Some(delimited::format_string_capped(
            result, snapshot, config, limit,
        )),
        OutputFormat::SparqlXml => {
            let compactor = IriCompactor::new(snapshot.shared_namespaces(), context)
                .with_absolute_iris(config.absolute_iris);
            Some(sparql_xml::format(result, &compactor, config, limit))
        }
        OutputFormat::RdfXml
        | OutputFormat::Turtle
        | OutputFormat::NTriples
        | OutputFormat::TriG
        | OutputFormat::NQuads => {
            let compactor = IriCompactor::new(snapshot.shared_namespaces(), context);
            Some(graph_text::format(result, &compactor, config, limit))
        }
        _ => None,
    }
}

/// Dataset-aware string formatting (multi-ledger), mirroring
/// [`format_results_string_async`]. Delimited / XML output is dict-independent
/// for cross-ledger IRIs (carried as `IriMatch.iri`), so it formats against the
/// primary view; JSON output (incl. hydration) goes through the dataset-aware
/// path so cross-ledger subjects decode against their home ledger (issue #1259).
pub async fn format_results_string_async_dataset(
    result: &QueryResult,
    context: &ParsedContext,
    dataset: &crate::view::DataSetDb,
    config: &FormatterConfig,
    tracker: Option<&Tracker>,
) -> Result<String> {
    render_async_dataset(
        result,
        context,
        dataset,
        config,
        tracker,
        Render::Text,
        ByteLimit::NONE,
    )
    .await?
    .into_text(ByteLimit::NONE)
}

/// The text [`stream_json`] writes for `result`, when it is the text
/// `serde_json` writes for [`format_results_async`]'s value: a stream-eligible
/// result, rendered from the state that path renders from (the result's read
/// view, when it carries one) through the compactor it builds. `None` for
/// every other result, and on a residency-backed target, where only the tree
/// path retries a formatting miss.
fn stream_json_as_dom_text(
    result: &QueryResult,
    context: &ParsedContext,
    db: GraphDbRef<'_>,
    config: &FormatterConfig,
    limit: ByteLimit,
) -> Option<Result<String>> {
    if !json_stream_eligible(result, config) {
        return None;
    }
    let db = read_db(result, db);
    #[cfg(any(target_arch = "wasm32", feature = "residency"))]
    if crate::residency::content_store(db.snapshot).is_some() {
        return None;
    }
    let compactor = IriCompactor::new(db.snapshot.shared_namespaces(), context)
        .with_absolute_iris(config.absolute_iris);
    Some(stream_json(result, &compactor, config, limit))
}

/// `result` formatted against one view, in the form `render` asks for.
///
/// Every form is written from what [`format_results_async`] renders from: the
/// state the query read (its read view, when it carries one), through a
/// compactor that honours `config.absolute_iris`.
///
/// [`Render::Json`] writes the compact text `serde_json` writes for
/// [`format_results_async`]'s value, whatever `config.pretty` says: a result
/// the string formatter writes byte-identically (a non-pretty SELECT in a
/// JSON format; see [`json_stream_eligible`]) is written without building the
/// value, so an answer is never held as a `serde_json::Value` tree beside its
/// text. Both text forms stop as soon as the text passes `limit`; a tree has
/// no bytes to measure, so [`Render::Tree`] ignores it.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn render_async(
    result: &QueryResult,
    context: &ParsedContext,
    db: GraphDbRef<'_>,
    config: &FormatterConfig,
    policy: Option<&fluree_db_policy::PolicyContext>,
    tracker: Option<&Tracker>,
    render: Render,
    limit: ByteLimit,
) -> Result<Rendered> {
    if let Some(text) = text_without_tree(result, context, db, config, render, limit) {
        return text.map(Rendered::Text);
    }
    let value = format_results_async(result, context, db, config, policy, tracker).await?;
    render_tree(value, config, render, limit)
}

/// [`render_async`] against a multi-ledger dataset (see
/// [`format_results_async_dataset`]). Text written without a tree has no
/// hydration, and is dict-independent for cross-ledger IRIs (carried as
/// `IriMatch.iri`), so it is written against the primary view, as the tree
/// path writes it.
pub(crate) async fn render_async_dataset(
    result: &QueryResult,
    context: &ParsedContext,
    dataset: &crate::view::DataSetDb,
    config: &FormatterConfig,
    tracker: Option<&Tracker>,
    render: Render,
    limit: ByteLimit,
) -> Result<Rendered> {
    if let Some(primary) = dataset.primary() {
        let db = primary.as_graph_db_ref();
        if let Some(text) = text_without_tree(result, context, db, config, render, limit) {
            return text.map(Rendered::Text);
        }
    }
    let value = format_results_async_dataset(result, context, dataset, config, tracker).await?;
    render_tree(value, config, render, limit)
}

/// `result`'s text, when `render` asks for text a writer produces without
/// building the value; `None` when the value is needed.
fn text_without_tree(
    result: &QueryResult,
    context: &ParsedContext,
    db: GraphDbRef<'_>,
    config: &FormatterConfig,
    render: Render,
    limit: ByteLimit,
) -> Option<Result<String>> {
    if render == Render::Tree {
        return None;
    }
    if render == Render::Text {
        let snapshot = read_snapshot(result, db.snapshot);
        if let Some(text) = format_text_without_tree(result, context, snapshot, config, limit) {
            return Some(text);
        }
    }
    stream_json_as_dom_text(result, context, db, config, limit)
}

/// `value` in the form `render` asks for.
fn render_tree(
    value: JsonValue,
    config: &FormatterConfig,
    render: Render,
    limit: ByteLimit,
) -> Result<Rendered> {
    Ok(match render {
        Render::Tree => Rendered::Tree(value),
        Render::Json => Rendered::Text(tree_text(&value, false, limit)?),
        Render::Text => Rendered::Text(tree_text(&value, config.pretty, limit)?),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use fluree_db_query::var_registry::VarRegistry;

    /// Every JSON-LD writer gives a directional tag as `@language` and
    /// `@direction`, and any other tag as it is.
    #[test]
    fn language_tag_writes_direction_apart() {
        assert_eq!(
            language_tagged(serde_json::json!("v"), "ar--rtl"),
            serde_json::json!({"@value": "v", "@language": "ar", "@direction": "rtl"})
        );
        assert_eq!(
            language_tagged(serde_json::json!("v"), "en-GB"),
            serde_json::json!({"@value": "v", "@language": "en-GB"})
        );
        let mut out = String::from(r#"{"@value":"v""#);
        push_language(&mut out, "en--ltr");
        out.push('}');
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&out).unwrap(),
            serde_json::json!({"@value": "v", "@language": "en", "@direction": "ltr"})
        );
    }

    fn make_test_result() -> QueryResult {
        QueryResult {
            vars: VarRegistry::new(),
            t: Some(0),
            novelty: None,
            context: fluree_graph_json_ld::ParsedContext::default(),
            orig_context: None,
            output: QueryOutput::select_all(vec![]),
            batches: vec![],
            binary_graph: None,
            reasoned_overlay: None,
            read_view: None,
            advisories: Vec::new(),
        }
    }

    #[test]
    fn format_ask_returns_none_for_non_boolean() {
        let result = make_test_result();
        let config = FormatterConfig::jsonld();
        assert!(format_ask(&result, &config).is_none());
    }

    #[test]
    fn format_ask_true_sparql_json() {
        let mut result = make_test_result();
        result.output = QueryOutput::Ask;
        result.batches = vec![fluree_db_query::binding::Batch::single_empty()];

        let config = FormatterConfig::sparql_json();
        let output = format_ask(&result, &config).unwrap().unwrap();
        assert_eq!(output, json!({"head": {}, "boolean": true}));
    }

    #[test]
    fn format_ask_false_sparql_json() {
        let mut result = make_test_result();
        result.output = QueryOutput::Ask;

        let config = FormatterConfig::sparql_json();
        let output = format_ask(&result, &config).unwrap().unwrap();
        assert_eq!(output, json!({"head": {}, "boolean": false}));
    }

    #[test]
    fn format_ask_true_jsonld() {
        let mut result = make_test_result();
        result.output = QueryOutput::Ask;
        result.batches = vec![fluree_db_query::binding::Batch::single_empty()];

        let config = FormatterConfig::jsonld();
        let output = format_ask(&result, &config).unwrap().unwrap();
        assert_eq!(output, JsonValue::Bool(true));
    }

    #[test]
    fn format_ask_false_jsonld() {
        let mut result = make_test_result();
        result.output = QueryOutput::Ask;

        let config = FormatterConfig::jsonld();
        let output = format_ask(&result, &config).unwrap().unwrap();
        assert_eq!(output, JsonValue::Bool(false));
    }

    // ====================================================================
    // Manual perf harness: streaming `format_string` vs DOM `format` +
    // `serde_json::to_string`, for each JSON format across number-heavy,
    // string-heavy, and mixed result sets.
    //
    // Ignored by default (it's a benchmark, not an assertion). Run in RELEASE
    // for meaningful numbers:
    //
    //   cargo test -p fluree-db-api --release --lib \
    //     format::tests::bench_stream_vs_dom -- --ignored --nocapture
    //
    // It also asserts byte-identity at 10k rows, so it doubles as a
    // large-scale parity check.
    // ====================================================================

    use fluree_db_core::{FlakeValue, Sid};
    use fluree_db_query::binding::{Batch, Binding};
    use std::hint::black_box;
    use std::sync::Arc;
    use std::time::Instant;

    fn bench_compactor() -> IriCompactor {
        let mut ns = std::collections::HashMap::new();
        ns.insert(2u16, "http://www.w3.org/2001/XMLSchema#".to_string());
        ns.insert(100u16, "http://example.org/".to_string());
        IriCompactor::from_namespaces(crate::format::iri::test_table(ns))
    }

    /// Build an `n`-row `QueryResult` for one of the data shapes.
    fn bench_result(shape: &str, n: usize) -> QueryResult {
        let mut vars = VarRegistry::new();
        let xsd_long = Sid::new(2, "long");
        let xsd_double = Sid::new(2, "double");
        let xsd_string = Sid::new(2, "string");
        let xsd_bool = Sid::new(2, "boolean");

        let (names, cols): (Vec<&str>, Vec<Vec<Binding>>) = match shape {
            // All numeric literals (Long + Double).
            "numbers" => {
                let names = vec!["?a", "?b", "?c"];
                let a = (0..n)
                    .map(|i| Binding::lit(FlakeValue::Long(i as i64), xsd_long.clone()))
                    .collect();
                let b = (0..n)
                    .map(|i| Binding::lit(FlakeValue::Double(i as f64 * 1.5), xsd_double.clone()))
                    .collect();
                let c = (0..n)
                    .map(|i| Binding::lit(FlakeValue::Long((i as i64) * 7 - 3), xsd_long.clone()))
                    .collect();
                (names, vec![a, b, c])
            }
            // An IRI ref + two string literals (short + longer).
            "strings" => {
                let names = vec!["?id", "?name", "?desc"];
                let id = (0..n)
                    .map(|i| Binding::sid(Sid::new(100, format!("item{i}"))))
                    .collect();
                let name = (0..n)
                    .map(|i| {
                        Binding::lit(FlakeValue::String(format!("Name {i}")), xsd_string.clone())
                    })
                    .collect();
                let desc = (0..n)
                    .map(|i| {
                        Binding::lit(
                            FlakeValue::String(format!(
                                "A reasonably descriptive sentence for record number {i}."
                            )),
                            xsd_string.clone(),
                        )
                    })
                    .collect();
                (names, vec![id, name, desc])
            }
            // Mixed: ref + string + long + double + boolean.
            _mixed => {
                let names = vec!["?id", "?name", "?age", "?score", "?active"];
                let id = (0..n)
                    .map(|i| Binding::sid(Sid::new(100, format!("person{i}"))))
                    .collect();
                let name = (0..n)
                    .map(|i| {
                        Binding::lit(
                            FlakeValue::String(format!("Person {i}")),
                            xsd_string.clone(),
                        )
                    })
                    .collect();
                let age = (0..n)
                    .map(|i| Binding::lit(FlakeValue::Long((i % 90) as i64), xsd_long.clone()))
                    .collect();
                let score = (0..n)
                    .map(|i| Binding::lit(FlakeValue::Double((i as f64) / 3.0), xsd_double.clone()))
                    .collect();
                let active = (0..n)
                    .map(|i| Binding::lit(FlakeValue::Boolean(i % 2 == 0), xsd_bool.clone()))
                    .collect();
                (names, vec![id, name, age, score, active])
            }
        };

        let var_ids: Vec<fluree_db_query::VarId> =
            names.iter().map(|&nm| vars.get_or_insert(nm)).collect();
        let batch = Batch::new(Arc::from(var_ids.clone().into_boxed_slice()), cols).unwrap();
        QueryResult {
            vars,
            t: Some(1),
            novelty: None,
            context: fluree_graph_json_ld::ParsedContext::default(),
            orig_context: None,
            output: QueryOutput::select_all(var_ids),
            batches: vec![batch],
            binary_graph: None,
            reasoned_overlay: None,
            read_view: None,
            advisories: Vec::new(),
        }
    }

    /// A result whose last row no formatter can write: an encoded subject with
    /// no index to decode it from.
    fn result_with_a_poisoned_tail(shape: &str, rows: usize) -> QueryResult {
        let mut result = bench_result(shape, rows);
        let vars: Vec<_> = result.output.projected_vars_or_empty().to_vec();
        let poison = vars
            .iter()
            .map(|_| {
                vec![Binding::EncodedSid {
                    s_id: 7,
                    t: None,
                    op: None,
                }]
            })
            .collect();
        result
            .batches
            .push(Batch::new(Arc::from(vars.into_boxed_slice()), poison).unwrap());
        result
    }

    /// Every writer stops as soon as its text passes the limit, rather than
    /// measuring a finished answer: with a limit its first batch passes, it
    /// reports the limit without reaching the row it cannot write.
    #[test]
    fn writers_stop_as_soon_as_the_limit_is_passed() {
        let result = result_with_a_poisoned_tail("strings", 500);
        let compactor = bench_compactor();
        let too_large = |r: Result<String>, what: &str| {
            assert!(
                matches!(r, Err(FormatError::ResponseTooLarge { limit: 1_000 })),
                "{what}: {:?}",
                r.map(|t| t.len())
            );
        };
        let poisoned = |r: Result<String>, what: &str| {
            let err = r.expect_err(what);
            assert!(
                !matches!(err, FormatError::ResponseTooLarge { .. }),
                "{what}: reached the last row, got {err}"
            );
        };
        let limit = ByteLimit::new(Some(1_000));
        let none = ByteLimit::NONE;

        let cfg = FormatterConfig::sparql_json();
        too_large(
            sparql::format_string(&result, &compactor, &cfg, limit),
            "sparql_json",
        );
        poisoned(
            sparql::format_string(&result, &compactor, &cfg, none),
            "sparql_json",
        );
        let cfg = FormatterConfig::jsonld();
        too_large(
            jsonld::format_string(&result, &compactor, &cfg, limit),
            "jsonld",
        );
        poisoned(
            jsonld::format_string(&result, &compactor, &cfg, none),
            "jsonld",
        );
        let cfg = FormatterConfig::typed_json();
        too_large(
            typed::format_string(&result, &compactor, &cfg, limit),
            "typed_json",
        );
        poisoned(
            typed::format_string(&result, &compactor, &cfg, none),
            "typed_json",
        );
        let cfg = FormatterConfig::agent_json();
        too_large(
            agent_json::format_string(&result, &compactor, &cfg, limit),
            "agent_json",
        );
        poisoned(
            agent_json::format_string(&result, &compactor, &cfg, none),
            "agent_json",
        );
        let cfg = FormatterConfig::sparql_xml();
        too_large(
            sparql_xml::format(&result, &compactor, &cfg, limit),
            "sparql_xml",
        );
        poisoned(
            sparql_xml::format(&result, &compactor, &cfg, none),
            "sparql_xml",
        );
        // The delimited writer decodes IRIs from the snapshot, which here holds
        // none of the namespaces the strings shape names.
        let result = result_with_a_poisoned_tail("numbers", 500);
        let snapshot = LedgerSnapshot::genesis("it/limit:main");
        for cfg in [FormatterConfig::tsv(), FormatterConfig::csv()] {
            let what = format!("{:?}", cfg.format);
            too_large(
                delimited::format_string_capped(&result, &snapshot, &cfg, limit),
                &what,
            );
            poisoned(
                delimited::format_string_capped(&result, &snapshot, &cfg, none),
                &what,
            );
        }
    }

    #[test]
    #[ignore = "perf benchmark; run with --release --ignored --nocapture"]
    fn bench_stream_vs_dom() {
        type DomFn = fn(&QueryResult, &IriCompactor, &FormatterConfig) -> Result<JsonValue>;
        type StreamFn =
            fn(&QueryResult, &IriCompactor, &FormatterConfig, ByteLimit) -> Result<String>;

        const ROWS: usize = 10_000;
        const ITERS: usize = 100;

        let compactor = bench_compactor();
        let formats: [(&str, DomFn, StreamFn, FormatterConfig); 4] = [
            (
                "sparql_json",
                sparql::format,
                sparql::format_string,
                FormatterConfig::sparql_json(),
            ),
            (
                "typed_json",
                typed::format,
                typed::format_string,
                FormatterConfig::typed_json(),
            ),
            (
                "jsonld",
                jsonld::format,
                jsonld::format_string,
                FormatterConfig::jsonld(),
            ),
            (
                "agent_json",
                agent_json::format,
                agent_json::format_string,
                FormatterConfig::agent_json(),
            ),
        ];

        println!(
            "\n{ROWS} rows, {ITERS} iters/measurement  (DOM = format + serde_json::to_string, STREAM = format_string)\n"
        );
        println!(
            "{:<8} {:<12} {:>10} {:>11} {:>11} {:>9} {:>11}",
            "shape", "format", "bytes", "dom µs/it", "strm µs/it", "speedup", "MB/s strm"
        );
        println!("{}", "-".repeat(80));

        for shape in ["numbers", "strings", "mixed"] {
            let result = bench_result(shape, ROWS);
            for (name, dom, stream, cfg) in &formats {
                // Correctness at scale: streaming must equal DOM-then-serialize.
                let dom_once =
                    serde_json::to_string(&dom(&result, &compactor, cfg).unwrap()).unwrap();
                let stream_once = stream(&result, &compactor, cfg, ByteLimit::NONE).unwrap();
                assert_eq!(
                    dom_once, stream_once,
                    "parity mismatch at {ROWS} rows: shape={shape} format={name}"
                );
                let bytes = stream_once.len();

                // Warm up.
                for _ in 0..3 {
                    black_box(
                        serde_json::to_string(&dom(&result, &compactor, cfg).unwrap()).unwrap(),
                    );
                    black_box(stream(&result, &compactor, cfg, ByteLimit::NONE).unwrap());
                }

                let t0 = Instant::now();
                for _ in 0..ITERS {
                    let v = dom(&result, &compactor, cfg).unwrap();
                    black_box(serde_json::to_string(&v).unwrap().len());
                }
                let dom_elapsed = t0.elapsed();

                let t1 = Instant::now();
                for _ in 0..ITERS {
                    black_box(
                        stream(&result, &compactor, cfg, ByteLimit::NONE)
                            .unwrap()
                            .len(),
                    );
                }
                let stream_elapsed = t1.elapsed();

                let dom_us = dom_elapsed.as_secs_f64() * 1e6 / ITERS as f64;
                let strm_us = stream_elapsed.as_secs_f64() * 1e6 / ITERS as f64;
                let speedup = dom_us / strm_us;
                let mbps = (bytes as f64) / (strm_us / 1e6) / (1024.0 * 1024.0);

                println!(
                    "{shape:<8} {name:<12} {bytes:>10} {dom_us:>11.1} {strm_us:>11.1} {speedup:>8.2}x {mbps:>10.0}"
                );
            }
        }
        println!();
    }
}
