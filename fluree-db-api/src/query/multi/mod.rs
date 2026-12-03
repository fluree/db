//! Multi-query envelope: bundle multiple independent queries against a single
//! atomic snapshot.
//!
//! ## Design
//!
//! A multi-query envelope wraps N sub-queries with shared `@context`, shared
//! `opts`, and a single `asOf` snapshot moment. Each sub-query carries its own
//! `from` (dataset spec) and its own language (`jsonld` or `sparql`); they run
//! independently and in parallel, but all see the same per-ledger `t`.
//!
//! ### Inheritance rules
//!
//! Two rules cover the entire "what shadows what" surface:
//!
//! 1. **Mergeable fields** (`@context`, `opts`): shallow merge with envelope as
//!    default and sub-query winning on key conflict. `@context` follows JSON-LD
//!    inheritance semantics; `@context: null` in a sub-query resets the context
//!    for that entry only.
//! 2. **Temporal pin** (`asOf` vs any inner `@t:` / `t` field / SPARQL
//!    `FROM <ledger@t:...>`): collision is an **error**, not a merge. If the
//!    envelope sets `asOf`, no sub-query may carry an explicit temporal pin.
//!
//! `opts.t` is rejected at any nesting level in the multi-query envelope — the
//! single canonical place to pin sub-query time is the `from` field.
//!
//! ### Atomicity
//!
//! `asOf` resolves once at envelope-entry to a per-ledger `t` map. ISO timestamps
//! resolve to "the latest commit on each ledger at or before this moment." This
//! is **shared time resolution, not distributed atomicity** — multi-ledger
//! envelopes do not have a single global commit clock.
//!
//! ## Module layout
//!
//! This module holds the envelope types and validation; the execution pieces
//! live in submodules and their headline bindings are re-exported here so the
//! whole multi-query API is reachable from `crate::query::multi`:
//! - [`dispatch`] — parallel envelope dispatcher + builder ([`MultiQueryBuilder`]).
//! - [`run`] — per-sub-query execution helpers.
//! - [`response`] — per-alias response assembly.
//! - [`snapshot`] — envelope snapshot (`asOf`) resolution.

pub mod dispatch;
pub mod response;
pub mod run;
pub mod snapshot;

pub use dispatch::{MultiQueryBuilder, MultiQueryError};
pub use run::{run_jsonld_subquery, run_sparql_subquery, SubqueryOutput};

use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::{Map as JsonMap, Value as JsonValue};
use std::collections::BTreeSet;

// =============================================================================
// Bounds configuration
// =============================================================================

/// Server-configured limits applied to every multi-query envelope.
///
/// Constructed once at server startup from configuration; the dispatcher and
/// validator both consult this struct rather than reading globals.
#[derive(Debug, Clone, Copy)]
pub struct MultiQueryBounds {
    /// Maximum number of sub-queries permitted in a single envelope.
    ///
    /// Rejected at parse time before snapshot resolution begins.
    pub max_queries: usize,
    /// Maximum number of distinct ledgers referenced across the envelope's
    /// sub-queries.
    ///
    /// Each distinct ledger triggers a snapshot resolution; this caps the
    /// fan-out cost a single envelope can impose.
    pub max_distinct_ledgers: usize,
    /// Server-wide ceiling on concurrent sub-query execution.
    ///
    /// `opts.maxConcurrency` is clamped to this value.
    pub max_concurrency: usize,
    /// Server-wide ceiling on envelope wall-clock duration in milliseconds.
    ///
    /// `opts.timeoutMs` is clamped to this value.
    pub max_envelope_timeout_ms: u64,
    /// Server-wide ceiling on total assembled response size in bytes.
    ///
    /// Enforced during streaming serialization; the envelope errors with
    /// `ResponseSizeExceeded` once total bytes written crosses this threshold.
    pub max_response_size_bytes: usize,
}

impl MultiQueryBounds {
    /// Default bounds suitable for a single-tenant development server.
    ///
    /// Production deployments should tune via server configuration.
    pub const DEFAULT: Self = Self {
        max_queries: 64,
        max_distinct_ledgers: 8,
        max_concurrency: 16,
        max_envelope_timeout_ms: 60_000,
        max_response_size_bytes: 64 * 1024 * 1024,
    };
}

impl Default for MultiQueryBounds {
    fn default() -> Self {
        Self::DEFAULT
    }
}

// =============================================================================
// Request types
// =============================================================================

/// Multi-query envelope request body.
///
/// Wire format (JSON):
/// ```json
/// {
///   "@context": { "schema": "http://schema.org/" },
///   "asOf":     "2024-01-01T12:00:00Z",
///   "opts":     { "meta": true },
///   "queries":  {
///     "alice": { "language": "jsonld", "query": { ... } },
///     "brian": { "language": "sparql", "query": "SELECT ..." }
///   }
/// }
/// ```
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct MultiQueryRequest {
    /// Envelope-default JSON-LD context. Inherited by each JSON-LD sub-query and
    /// (for prefix-shaped entries) optionally injected as SPARQL `PREFIX`
    /// declarations.
    #[serde(rename = "@context", skip_serializing_if = "Option::is_none", default)]
    pub context: Option<JsonValue>,
    /// Shared snapshot pin. Integer (single-ledger only), ISO 8601 timestamp
    /// (multi-ledger), or omitted (server resolves "now" once at envelope
    /// entry).
    #[serde(rename = "asOf", skip_serializing_if = "Option::is_none", default)]
    pub as_of: Option<AsOf>,
    /// Envelope-default opts merged into each sub-query (inner wins on key
    /// conflict).
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub opts: Option<JsonValue>,
    /// Map of alias → sub-query. Aliases become keys in `results` / `errors`.
    pub queries: indexmap::IndexMap<String, MultiQuerySubquery>,
}

/// Envelope-level snapshot pin.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(untagged)]
pub enum AsOf {
    /// Numeric transaction `t` — only valid when every sub-query targets the
    /// same ledger (validation enforces this).
    T(i64),
    /// ISO 8601 timestamp. Each ledger resolves to its latest commit at or
    /// before this moment.
    Iso(String),
}

/// A single sub-query inside a multi-query envelope.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct MultiQuerySubquery {
    /// Sub-query language. Determines which parser the `query` field gets
    /// routed through.
    pub language: SubqueryLanguage,
    /// Sub-query body. For `jsonld`, an object with the usual JSON-LD query
    /// keys (`from`, `select`/`construct`/`ask`, `where`, etc.). For `sparql`,
    /// the SPARQL query string with its own `FROM <...>` dataset clause.
    pub query: JsonValue,
    /// Per-sub-query opts overrides. Shallow-merged onto envelope opts, with
    /// these values winning on key conflict. `opts.t` is rejected here.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub opts: Option<JsonValue>,
}

/// Sub-query language discriminator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum SubqueryLanguage {
    /// Fluree JSON-LD query syntax.
    #[serde(alias = "json-ld")]
    JsonLd,
    /// SPARQL 1.1 query syntax.
    Sparql,
}

// =============================================================================
// Response types
// =============================================================================

/// Multi-query envelope response body.
#[derive(Debug, Clone, Serialize)]
pub struct MultiQueryResponse {
    /// Aggregate outcome over all sub-queries.
    pub status: MultiQueryStatus,
    /// Snapshot resolution actually applied to the envelope.
    pub snapshot: SnapshotInfo,
    /// Per-alias successful results. Aliases that errored are absent here and
    /// present in `errors`.
    pub results: JsonMap<String, JsonValue>,
    /// Per-alias error entries for sub-queries that failed or timed out.
    #[serde(skip_serializing_if = "JsonMap::is_empty", default)]
    pub errors: JsonMap<String, JsonValue>,
    /// Per-alias tracking telemetry (time / fuel / policy), populated for
    /// each sub-query whose merged opts enabled tracking. Mirrors the
    /// single-query [`crate::TrackedQueryResponse`]'s `time` / `fuel` /
    /// `policy` siblings, indexed by alias. Empty (and skipped in the
    /// JSON wire format) when no sub-query had tracking enabled.
    #[serde(skip_serializing_if = "IndexMap::is_empty", default)]
    pub tracking: IndexMap<String, crate::TrackingTally>,
    /// Envelope-level aggregate metadata (fuel rollup + envelope wall
    /// elapsed). Populated when envelope-level `opts.meta` is enabled.
    /// Per-alias telemetry lives in [`Self::tracking`].
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub meta: Option<MultiQueryMeta>,
}

/// Top-level outcome over the envelope's sub-queries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MultiQueryStatus {
    /// Every sub-query succeeded.
    Ok,
    /// At least one sub-query succeeded and at least one failed / timed out.
    Partial,
    /// Every sub-query failed or timed out.
    AllFailed,
}

/// Snapshot moment applied to the envelope, echoed back to the client for
/// debugging and replay.
#[derive(Debug, Clone, Serialize)]
pub struct SnapshotInfo {
    /// ISO 8601 wall-clock moment used as the resolution target. Either echoes
    /// the request's `asOf` ISO value, or — when the request omitted `asOf` —
    /// the server-resolved "now" moment.
    #[serde(rename = "asOf", skip_serializing_if = "Option::is_none")]
    pub as_of: Option<String>,
    /// Per-ledger numeric `t` that each sub-query observed. Each value is the
    /// latest commit at or before `asOf` for that ledger.
    ///
    /// **Note**: shared time resolution, not distributed atomicity.
    pub ledgers: JsonMap<String, JsonValue>,
}

/// Aggregate fuel/timing metadata for the whole envelope, included when
/// `opts.meta` is enabled.
#[derive(Debug, Clone, Default, Serialize)]
pub struct MultiQueryMeta {
    /// Best-effort sum of per-sub-query fuel consumption. Not a hard budget in
    /// v1 — sub-queries share fuel only via their own per-query caps.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fuel_total: Option<f64>,
    /// Wall-clock duration from envelope entry to response assembly.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub elapsed_ms: Option<u64>,
}

// =============================================================================
// Validation
// =============================================================================

/// Structured validation failure. Maps 1:1 to a 4xx response when the envelope
/// itself is rejected before any sub-query dispatches.
#[derive(Debug, Clone, thiserror::Error)]
pub enum MultiQueryValidationError {
    #[error("envelope must contain at least one sub-query")]
    EmptyEnvelope,
    #[error("envelope has {actual} sub-queries; server limit is {limit}")]
    TooManyQueries { actual: usize, limit: usize },
    #[error("envelope references {actual} distinct ledgers; server limit is {limit}")]
    TooManyDistinctLedgers { actual: usize, limit: usize },
    #[error("sub-query alias must not be empty")]
    EmptyAlias,
    #[error(
        "sub-query '{alias}': asOf collision — envelope asOf is set and this sub-query carries an explicit temporal pin ({location})"
    )]
    AsOfCollision { alias: String, location: String },
    #[error(
        "sub-query '{alias}': opts.t is reserved in multi-query envelopes; pin time via 'from' or the envelope 'asOf' field"
    )]
    OptsTNotAllowed { alias: String },
    #[error(
        "envelope asOf is an integer t; this only applies to single-ledger envelopes, but {distinct} distinct ledgers were referenced"
    )]
    AsOfIntegerMultiLedger { distinct: usize },
    #[error("sub-query '{alias}': JSON-LD query body must be a JSON object")]
    JsonLdBodyNotObject { alias: String },
    #[error("sub-query '{alias}': SPARQL query body must be a string")]
    SparqlBodyNotString { alias: String },
    /// The SPARQL text's dataset clause cannot be read. `message` is that
    /// error.
    #[error("sub-query '{alias}': {message}")]
    SparqlUnreadable { alias: String, message: String },
    /// The JSON-LD body's dataset cannot be read, so the envelope cannot tell
    /// which ledgers the sub-query reads. `message` is the error the query
    /// engine reports for the same body.
    #[error("sub-query '{alias}': {message}")]
    JsonLdDatasetUnreadable { alias: String, message: String },
    /// The JSON-LD body names part of its dataset (its default graphs, its
    /// named graphs, or a history end), and the envelope's or the sub-query's
    /// `opts` name a different one: the body would not run on the dataset it
    /// names.
    #[error(
        "sub-query '{alias}': its body names its {part}, and the envelope's or the \
         sub-query's 'opts' name different ones; name the dataset in one place"
    )]
    DatasetConflict { alias: String, part: String },
    #[error(
        "sub-query '{alias}': missing or empty 'from' — each sub-query must specify its own dataset"
    )]
    MissingFrom { alias: String },
    #[error("opts.maxConcurrency = {value} exceeds server limit {limit}")]
    MaxConcurrencyExceeded { value: u64, limit: usize },
    #[error("opts.maxConcurrency must be at least 1")]
    MaxConcurrencyZero,
    #[error("opts.timeoutMs = {value} exceeds server limit {limit}")]
    TimeoutExceeded { value: u64, limit: u64 },
    #[error(
        "envelope-level fuel budget (max-fuel) is not supported in v1; \
         set per-sub-query opts.max-fuel instead"
    )]
    EnvelopeFuelBudgetUnsupported,
    #[error(
        "sub-query '{alias}': history queries (with 'to' / FROM <...> TO <...>) \
         are not yet supported inside multi-query envelopes — run them as \
         single queries"
    )]
    HistoryQueryInEnvelope { alias: String },
}

/// The ledgers an envelope reads.
#[derive(Debug, Clone, Default)]
pub struct EnvelopeLedgers {
    /// Every distinct ledger the sub-queries read (canonical id, temporal
    /// suffix and graph fragment stripped).
    pub distinct: BTreeSet<String>,
    /// Per sub-query, by alias: each member of its dataset that names a
    /// ledger, read with the engine's own dataset parsing (a SPARQL alias from
    /// the text the dispatcher runs, a JSON-LD alias from its body).
    pub members: IndexMap<String, Vec<SubqueryLedger>>,
    /// Every distinct ledger a sub-query reads besides its dataset (the
    /// ledger a `rulesFrom` or `# PRAGMA rules-from:` names), canonical id.
    /// The snapshot does not pin these, so they are not in [`Self::distinct`];
    /// a host that authorizes the ledgers an envelope reads checks them as
    /// well ([`Self::read`]).
    pub beyond_datasets: BTreeSet<String>,
}

impl EnvelopeLedgers {
    /// Every distinct ledger the envelope reads: its sub-queries' datasets'
    /// and those they read beyond them.
    pub fn read(&self) -> impl Iterator<Item = &String> {
        self.distinct
            .iter()
            .chain(self.beyond_datasets.difference(&self.distinct))
    }
}

/// What one sub-query reads: its dataset's members that name a ledger, and
/// the ledgers it reads besides its dataset.
#[derive(Debug, Default)]
struct AliasReads {
    members: Vec<SubqueryLedger>,
    beyond: Vec<fluree_db_core::LedgerId>,
}

/// One dataset member of a sub-query that names a ledger.
#[derive(Debug, Clone, PartialEq)]
pub struct SubqueryLedger {
    /// Canonical ledger id (temporal suffix and graph fragment stripped).
    pub ledger: String,
    /// The time the member names for itself (`FROM <ledger@t:5>`, a JSON-LD
    /// `t` / `at`), if any.
    pub at: Option<crate::TimeSpec>,
}

impl SubqueryLedger {
    /// The ledger `source` reads, and the time it names for itself: `None`
    /// for a member that names no ledger (a graph IRI or keyword, which a
    /// connection surface refuses). Validation counts and checks these, and
    /// the snapshot pins exactly the members this reads unpinned.
    pub(crate) fn of(source: &crate::dataset::GraphSource) -> Option<Self> {
        source.address().map(|address| Self {
            ledger: address.id().to_string(),
            at: source.time_spec().cloned(),
        })
    }
}

/// Validate an envelope against server bounds and the merge/collision rules.
///
/// Returns the set of distinct ledger identifiers referenced by the sub-queries
/// (with any per-query temporal suffix stripped) on success. The dispatcher
/// reuses this set to drive snapshot resolution without re-walking the
/// envelope. [`validate_envelope_ledgers`] also returns each sub-query's
/// members.
pub fn validate_envelope(
    req: &MultiQueryRequest,
    bounds: &MultiQueryBounds,
) -> Result<BTreeSet<String>, MultiQueryValidationError> {
    validate_envelope_ledgers(req, bounds).map(|ledgers| ledgers.distinct)
}

/// [`validate_envelope`], returning the ledgers each sub-query reads as well
/// as the distinct set. A host that checks the envelope's ledgers, or
/// waits on them, reads them from here so it sees the set the envelope pins.
pub fn validate_envelope_ledgers(
    req: &MultiQueryRequest,
    bounds: &MultiQueryBounds,
) -> Result<EnvelopeLedgers, MultiQueryValidationError> {
    if req.queries.is_empty() {
        return Err(MultiQueryValidationError::EmptyEnvelope);
    }
    if req.queries.len() > bounds.max_queries {
        return Err(MultiQueryValidationError::TooManyQueries {
            actual: req.queries.len(),
            limit: bounds.max_queries,
        });
    }

    // Envelope-level opts bounds (maxConcurrency, timeoutMs)
    if let Some(opts) = req.opts.as_ref().and_then(JsonValue::as_object) {
        validate_envelope_opts(opts, bounds)?;
    }

    let envelope_pinned = req.as_of.is_some();
    let mut distinct_ledgers: BTreeSet<String> = BTreeSet::new();
    let mut members: IndexMap<String, Vec<SubqueryLedger>> = IndexMap::new();
    let mut beyond_datasets: BTreeSet<String> = BTreeSet::new();

    for (alias, sq) in &req.queries {
        if alias.is_empty() {
            return Err(MultiQueryValidationError::EmptyAlias);
        }

        // Per-sub-query opts checks (opts.t reject).
        if let Some(sub_opts) = sq.opts.as_ref().and_then(JsonValue::as_object) {
            if sub_opts.contains_key("t") {
                return Err(MultiQueryValidationError::OptsTNotAllowed {
                    alias: alias.clone(),
                });
            }
        }

        let alias_reads = match sq.language {
            SubqueryLanguage::JsonLd => {
                validate_jsonld_subquery(alias, sq, req.opts.as_ref(), envelope_pinned)?
            }
            SubqueryLanguage::Sparql => {
                validate_sparql_subquery(alias, sq, req.context.as_ref(), envelope_pinned)?
            }
        };
        distinct_ledgers.extend(alias_reads.members.iter().map(|m| m.ledger.clone()));
        beyond_datasets.extend(alias_reads.beyond.iter().map(ToString::to_string));
        members.insert(alias.clone(), alias_reads.members);
    }

    if distinct_ledgers.len() > bounds.max_distinct_ledgers {
        return Err(MultiQueryValidationError::TooManyDistinctLedgers {
            actual: distinct_ledgers.len(),
            limit: bounds.max_distinct_ledgers,
        });
    }

    // An integer envelope asOf only applies to single-ledger envelopes.
    if matches!(req.as_of, Some(AsOf::T(_))) && distinct_ledgers.len() > 1 {
        return Err(MultiQueryValidationError::AsOfIntegerMultiLedger {
            distinct: distinct_ledgers.len(),
        });
    }

    Ok(EnvelopeLedgers {
        distinct: distinct_ledgers,
        members,
        beyond_datasets,
    })
}

fn validate_envelope_opts(
    opts: &JsonMap<String, JsonValue>,
    bounds: &MultiQueryBounds,
) -> Result<(), MultiQueryValidationError> {
    // opts.t at envelope level is rejected for the same reason it's
    // rejected on sub-queries: the canonical place to pin time inside a
    // multi-query envelope is `from` (per sub-query) or `asOf`
    // (envelope-wide). Allowing opts.t here would create a second,
    // ambiguous envelope-level pin in addition to `asOf`.
    if opts.contains_key("t") {
        return Err(MultiQueryValidationError::OptsTNotAllowed {
            alias: "<envelope>".to_string(),
        });
    }

    if let Some(mc) = opts.get("maxConcurrency").and_then(JsonValue::as_u64) {
        if mc == 0 {
            return Err(MultiQueryValidationError::MaxConcurrencyZero);
        }
        if (mc as usize) > bounds.max_concurrency {
            return Err(MultiQueryValidationError::MaxConcurrencyExceeded {
                value: mc,
                limit: bounds.max_concurrency,
            });
        }
    }
    if let Some(t) = opts.get("timeoutMs").and_then(JsonValue::as_u64) {
        if t > bounds.max_envelope_timeout_ms {
            return Err(MultiQueryValidationError::TimeoutExceeded {
                value: t,
                limit: bounds.max_envelope_timeout_ms,
            });
        }
    }
    // Envelope-level fuel budget would need shared-atomic accounting across
    // parallel sub-queries to be enforceable; v1 supports per-sub-query
    // max-fuel only. Rejecting outright keeps "envelope total" from being
    // silently multiplied across N aliases.
    if opts.contains_key("max-fuel")
        || opts.contains_key("max_fuel")
        || opts.contains_key("maxFuel")
    {
        return Err(MultiQueryValidationError::EnvelopeFuelBudgetUnsupported);
    }
    Ok(())
}

/// The members of a JSON-LD sub-query's dataset, as the engine will read them.
///
/// Validation reads the body the dispatcher runs ([`effective_jsonld_body`]:
/// the body with the envelope's and the sub-query's `opts` merged under its
/// own), with the engine's own parser
/// ([`DatasetSpec::from_json`](crate::dataset::DatasetSpec::from_json)): its
/// default and named graphs, from `opts` or the top level, in the parser's
/// precedence. A body the parser cannot read is refused here with the
/// parser's error. The body must still name its own `from`, and a part of its
/// dataset it names may not be named differently by the outer `opts`.
fn validate_jsonld_subquery(
    alias: &str,
    sq: &MultiQuerySubquery,
    envelope_opts: Option<&JsonValue>,
    envelope_pinned: bool,
) -> Result<AliasReads, MultiQueryValidationError> {
    let raw =
        sq.query
            .as_object()
            .ok_or_else(|| MultiQueryValidationError::JsonLdBodyNotObject {
                alias: alias.to_string(),
            })?;
    let effective = effective_jsonld_body(envelope_opts, sq.opts.as_ref(), sq.query.clone());
    let body = effective
        .as_object()
        .expect("merging opts into an object body keeps it an object");

    // History queries (explicit `to` endpoint) span a range across two `t`
    // values rather than a single snapshot. The envelope's shared-snapshot
    // contract doesn't compose meaningfully with that; reject in v1.
    if crate::dataset::names_history_range(body) {
        return Err(MultiQueryValidationError::HistoryQueryInEnvelope {
            alias: alias.to_string(),
        });
    }

    // `opts.t` inside the query body is rejected at every level (same rule
    // applied to envelope.opts and sub.opts elsewhere in `validate_envelope`).
    // The opts merge now gives body opts highest precedence, so a body-level
    // `opts.t` would be the authoritative pin if we allowed it through —
    // exactly the silent-override path the canonical "pin via `from` or
    // `asOf`" rule exists to prevent.
    if let Some(body_opts) = body.get("opts").and_then(JsonValue::as_object) {
        if body_opts.contains_key("t") {
            return Err(MultiQueryValidationError::OptsTNotAllowed {
                alias: alias.to_string(),
            });
        }
    }

    // Inner `t` field is a temporal pin.
    if envelope_pinned && body.contains_key("t") {
        return Err(MultiQueryValidationError::AsOfCollision {
            alias: alias.to_string(),
            location: "inner 't' field".to_string(),
        });
    }

    let missing_from = || MultiQueryValidationError::MissingFrom {
        alias: alias.to_string(),
    };
    if !raw.contains_key("from") {
        return Err(missing_from());
    }
    if let Some(part) = crate::dataset::dataset_part_overridden(raw, body) {
        return Err(MultiQueryValidationError::DatasetConflict {
            alias: alias.to_string(),
            part: part.to_string(),
        });
    }
    let spec = crate::dataset::DatasetSpec::from_json(&effective).map_err(|e| {
        MultiQueryValidationError::JsonLdDatasetUnreadable {
            alias: alias.to_string(),
            message: e.to_string(),
        }
    })?;
    if spec.sources().next().is_none() {
        return Err(missing_from());
    }

    let members: Vec<SubqueryLedger> = spec.sources().filter_map(SubqueryLedger::of).collect();
    if envelope_pinned {
        if let Some(member) = members.iter().find(|m| m.at.is_some()) {
            return Err(MultiQueryValidationError::AsOfCollision {
                alias: alias.to_string(),
                location: format!("a source names its own time for '{}'", member.ledger),
            });
        }
    }
    let beyond = crate::dataset::jsonld_ledgers_beyond_dataset(&effective).map_err(|e| {
        MultiQueryValidationError::JsonLdDatasetUnreadable {
            alias: alias.to_string(),
            message: e.to_string(),
        }
    })?;

    Ok(AliasReads { members, beyond })
}

/// The members of a SPARQL sub-query's dataset, read from its
/// [`sparql_subquery_text`]. Text that does not parse cleanly reads nothing,
/// so it has none; a dataset clause that cannot be read is an error.
fn validate_sparql_subquery(
    alias: &str,
    sq: &MultiQuerySubquery,
    envelope_context: Option<&JsonValue>,
    envelope_pinned: bool,
) -> Result<AliasReads, MultiQueryValidationError> {
    let body = sq
        .query
        .as_str()
        .ok_or_else(|| MultiQueryValidationError::SparqlBodyNotString {
            alias: alias.to_string(),
        })?;
    let unreadable = |e: crate::ApiError| MultiQueryValidationError::SparqlUnreadable {
        alias: alias.to_string(),
        message: e.to_string(),
    };

    let text = sparql_subquery_text(body, envelope_context);
    let Ok(ast) = crate::query::helpers::parse_sparql_strict(&text) else {
        return Ok(AliasReads::default());
    };

    // Fluree's history-range extension (`FROM <a> TO <b>`) reads a range of
    // times rather than one snapshot.
    if sparql_dataset_clause(&ast).is_some_and(|d| d.to_graph.is_some()) {
        return Err(MultiQueryValidationError::HistoryQueryInEnvelope {
            alias: alias.to_string(),
        });
    }

    let spec = crate::query::helpers::extract_sparql_dataset_spec(&ast).map_err(unreadable)?;
    if spec.sources().next().is_none() {
        return Err(MultiQueryValidationError::MissingFrom {
            alias: alias.to_string(),
        });
    }
    let members: Vec<SubqueryLedger> = spec.sources().filter_map(SubqueryLedger::of).collect();
    if envelope_pinned {
        if let Some(member) = members.iter().find(|m| m.at.is_some()) {
            return Err(MultiQueryValidationError::AsOfCollision {
                alias: alias.to_string(),
                location: format!("FROM names its own time for '{}'", member.ledger),
            });
        }
    }
    let beyond = crate::dataset::sparql_ledgers_beyond_dataset(&ast).map_err(|e| {
        MultiQueryValidationError::SparqlUnreadable {
            alias: alias.to_string(),
            message: e.to_string(),
        }
    })?;

    Ok(AliasReads { members, beyond })
}

/// The dataset clause of a parsed SPARQL query, if it has one.
fn sparql_dataset_clause(
    ast: &fluree_db_sparql::SparqlAst,
) -> Option<&fluree_db_sparql::ast::DatasetClause> {
    use fluree_db_sparql::ast::QueryBody;
    match &ast.body {
        QueryBody::Select(q) => q.dataset.as_ref(),
        QueryBody::Construct(q) => q.dataset.as_ref(),
        QueryBody::Ask(q) => q.dataset.as_ref(),
        QueryBody::Describe(q) => q.dataset.as_ref(),
        QueryBody::Update(_) => None,
    }
}

/// A SPARQL sub-query's text with the envelope context's `PREFIX` / `BASE`
/// directives applied.
pub fn sparql_subquery_text(sparql: &str, envelope_context: Option<&JsonValue>) -> String {
    match envelope_context {
        Some(context) => {
            apply_sparql_context(sparql, &SparqlContextDirectives::from_context(context))
        }
        None => sparql.to_string(),
    }
}

// =============================================================================
// Merge helpers (used by dispatcher)
// =============================================================================

/// Compute the effective `@context` for a sub-query: shallow merge of envelope
/// context (default) with the sub-query's `@context` (wins on key conflict).
///
/// Sub-query `@context: null` is treated as an explicit reset — the result is
/// `None`. Absent sub-query context inherits the envelope context unchanged.
pub fn merged_context(
    envelope: Option<&JsonValue>,
    inner: Option<&JsonValue>,
) -> Option<JsonValue> {
    match (envelope, inner) {
        (None, None) => None,
        (Some(env), None) => Some(env.clone()),
        // Explicit reset: sub-query @context: null clears inheritance.
        (_, Some(JsonValue::Null)) => None,
        (None, Some(inner)) => Some(inner.clone()),
        (Some(env), Some(inner)) => Some(shallow_merge_objects(env, inner)),
    }
}

/// Compute the effective `opts` for a sub-query: shallow merge of envelope
/// opts with sub-query opts (sub-query wins on key conflict).
pub fn merged_opts(envelope: Option<&JsonValue>, inner: Option<&JsonValue>) -> Option<JsonValue> {
    match (envelope, inner) {
        (None, None) => None,
        (Some(v), None) | (None, Some(v)) => Some(v.clone()),
        (Some(env), Some(inner)) => Some(shallow_merge_objects(env, inner)),
    }
}

/// A sub-query's `opts` as it runs: three layers merged shallowly, the most
/// specific winning: `body_opts` (a JSON-LD body's own `opts`, a SPARQL
/// alias's `# PRAGMA` options), then the sub-query's `opts`, then the
/// envelope's.
pub fn alias_opts(
    envelope_opts: Option<&JsonValue>,
    sub_opts: Option<&JsonValue>,
    body_opts: Option<&JsonValue>,
) -> Option<JsonValue> {
    merged_opts(merged_opts(envelope_opts, sub_opts).as_ref(), body_opts)
}

/// A JSON-LD sub-query's body as it runs, as far as its dataset goes: `body`
/// with its `opts` replaced by [`alias_opts`]. Validation reads this body and
/// the dispatcher runs it (the dispatcher also merges the envelope's
/// `@context` into it, which no dataset key reads), so the ledgers an
/// envelope counts, pins and waits on are the ones the sub-query reads,
/// whichever layer names them. A host that also merges the layers itself
/// before dispatch does it with this function, after it has validated the
/// envelope as submitted: validation refuses outer `opts` that would change
/// the dataset a body names, which it can only see while the layers are apart.
pub fn effective_jsonld_body(
    envelope_opts: Option<&JsonValue>,
    sub_opts: Option<&JsonValue>,
    mut body: JsonValue,
) -> JsonValue {
    if let Some(obj) = body.as_object_mut() {
        if let Some(opts) = alias_opts(envelope_opts, sub_opts, obj.get("opts")) {
            obj.insert("opts".to_string(), opts);
        }
    }
    body
}

/// A SPARQL sub-query's `# PRAGMA` options as the `opts` object a JSON-LD body
/// would carry: the body layer of the alias's opts merge, so they win over the
/// alias's and the envelope's `opts` as a JSON-LD body's do. `Err` names a
/// pragma that does not parse.
pub fn sparql_pragma_opts(sparql: &str) -> std::result::Result<Option<JsonValue>, String> {
    let pragmas = fluree_db_sparql::request_pragmas(sparql)?;
    let mut opts = serde_json::Map::new();
    if let Some(meta) = pragmas.meta {
        opts.insert(
            "meta".into(),
            serde_json::json!({"time": meta.time, "fuel": meta.fuel, "policy": meta.policy}),
        );
    }
    if let Some(max_fuel) = pragmas.max_fuel {
        opts.insert("max-fuel".into(), serde_json::json!(max_fuel));
    }
    if let Some(min_t) = pragmas.min_t {
        opts.insert("min-t".into(), serde_json::json!(min_t));
    }
    if let Some(identity) = pragmas.identity {
        opts.insert("identity".into(), JsonValue::String(identity));
    }
    if let Some(classes) = pragmas.policy_class {
        opts.insert("policy-class".into(), serde_json::json!(classes));
    }
    if let Some(values) = pragmas.policy_values {
        opts.insert("policy-values".into(), JsonValue::Object(values));
    }
    if let Some(default_allow) = pragmas.default_allow {
        opts.insert("default-allow".into(), JsonValue::Bool(default_allow));
    }
    Ok((!opts.is_empty()).then_some(JsonValue::Object(opts)))
}

/// Hold the tracking options a SPARQL alias's pragmas put into `merged` to
/// those its `outer` (envelope ⊕ alias) opts already set. Unlike the alias's
/// other pragmas, which win as body `opts` do, a pragma's `max-fuel` can
/// tighten the outer cap but never lift it, and its `meta` adds to the outer
/// tracking but never removes it — as they combine with `fluree-max-fuel` and
/// `fluree-track-*` on a single query.
pub fn hold_pragma_tracking(merged: &mut Option<JsonValue>, outer: Option<&JsonValue>) {
    let (Some(outer), Some(JsonValue::Object(opts))) = (outer, merged.as_mut()) else {
        return;
    };
    let cap = ["max-fuel", "max_fuel", "maxFuel"]
        .iter()
        .find_map(|key| outer.get(*key))
        .and_then(JsonValue::as_f64);
    if let Some(cap) = cap {
        if opts
            .get("max-fuel")
            .and_then(JsonValue::as_f64)
            .is_some_and(|max_fuel| max_fuel > cap)
        {
            opts.insert("max-fuel".into(), serde_json::json!(cap));
        }
    }
    let flags = |meta: Option<&JsonValue>| {
        let flag = |key: &str| {
            matches!(meta, Some(JsonValue::Bool(true)))
                || meta
                    .and_then(|m| m.get(key))
                    .and_then(JsonValue::as_bool)
                    .unwrap_or(false)
        };
        [flag("time"), flag("fuel"), flag("policy")]
    };
    let outer_flags = flags(outer.get("meta"));
    if opts.contains_key("meta") && outer_flags.contains(&true) {
        let [time, fuel, policy] = flags(opts.get("meta"));
        opts.insert(
            "meta".into(),
            serde_json::json!({
                "time": time || outer_flags[0],
                "fuel": fuel || outer_flags[1],
                "policy": policy || outer_flags[2],
            }),
        );
    }
}

/// Shallow merge two JSON values, returning a new value. If both are objects,
/// `inner`'s keys override `outer`'s on conflict. If either is not an object,
/// `inner` wins entirely (matches "sub-query overrides envelope" semantics).
fn shallow_merge_objects(outer: &JsonValue, inner: &JsonValue) -> JsonValue {
    match (outer, inner) {
        (JsonValue::Object(o), JsonValue::Object(i)) => {
            let mut merged = o.clone();
            for (k, v) in i {
                merged.insert(k.clone(), v.clone());
            }
            JsonValue::Object(merged)
        }
        // Non-object inner replaces outer entirely.
        _ => inner.clone(),
    }
}

/// SPARQL directives derived from an envelope-merged JSON-LD context for
/// prepending to a SPARQL sub-query that lacks its own corresponding directive.
///
/// Per the agreed design rule, injection is **per-directive-class** and
/// **all-or-nothing**: envelope `PREFIX` declarations are injected only if the
/// SPARQL query has no `PREFIX` declarations; envelope `BASE` is injected only
/// if the SPARQL query has no `BASE`. The two directive classes are decided
/// independently.
#[derive(Debug, Default, Clone)]
pub struct SparqlContextDirectives {
    /// `PREFIX foo: <iri>` lines (no trailing newline; caller joins).
    pub prefixes: Vec<String>,
    /// Optional `BASE <iri>` value (just the IRI, caller wraps).
    pub base: Option<String>,
}

impl SparqlContextDirectives {
    /// Extract prefix-shaped term mappings and the optional `@base` from a
    /// merged JSON-LD context.
    ///
    /// To qualify for SPARQL `PREFIX` injection, a context entry must:
    /// - Have a key that's a valid SPARQL `PN_PREFIX` (ASCII letters/digits/
    ///   underscore/hyphen, starting with a letter or underscore).
    /// - Have a string value that's a **namespace IRI**: either contains a
    ///   URI-scheme `://` separator or ends with `#` / `/` (the conventional
    ///   namespace terminators).
    ///
    /// JSON-LD term *aliases* like `"name": "schema:name"` are CURIE mappings,
    /// not absolute namespaces, and don't qualify — emitting them as
    /// `PREFIX name: <schema:name>` would produce invalid SPARQL.
    /// JSON-LD term *definitions* (object values with `@id`/`@type`/
    /// `@container`) are likewise JSON-LD-only and dropped here, as is
    /// `@vocab` (no SPARQL equivalent).
    pub fn from_context(ctx: &JsonValue) -> Self {
        let mut out = Self::default();
        let Some(obj) = ctx.as_object() else {
            return out;
        };
        for (k, v) in obj {
            match k.as_str() {
                "@base" => {
                    if let Some(s) = v.as_str().filter(|s| is_absolute_iri(s)) {
                        out.base = Some(s.to_string());
                    }
                }
                // JSON-LD-only directives — silently dropped for SPARQL.
                "@vocab" | "@version" | "@language" | "@protected" | "@import" => {}
                _ if k.starts_with('@') => {}
                _ => {
                    let Some(iri) = v.as_str() else { continue };
                    if is_valid_pn_prefix(k) && is_namespace_iri(iri) {
                        out.prefixes.push(format!("PREFIX {k}: <{iri}>"));
                    }
                }
            }
        }
        out
    }
}

/// Conservative SPARQL `PN_PREFIX` check: ASCII letter or underscore, then
/// letters/digits/underscore/hyphen. The W3C grammar permits more (Unicode
/// letters, period, etc.) but the safe ASCII subset covers every common
/// vocabulary prefix in the wild without risking malformed output.
fn is_valid_pn_prefix(s: &str) -> bool {
    let mut chars = s.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !(first.is_ascii_alphabetic() || first == '_') {
        return false;
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

/// Absolute-IRI check: starts with a URI scheme followed by `:`, with at
/// least one further character after the colon. Distinct from
/// [`is_namespace_iri`] in that it does not require `#`/`/` termination —
/// used for `@base` (which is typically a document URI without a trailing
/// separator).
fn is_absolute_iri(s: &str) -> bool {
    let Some((scheme, rest)) = s.split_once(':') else {
        return false;
    };
    if rest.is_empty() {
        return false;
    }
    let mut chars = scheme.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !first.is_ascii_alphabetic() {
        return false;
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '+' || c == '-' || c == '.')
}

/// Namespace-IRI check: an absolute IRI that either uses a hierarchical
/// scheme (`://`) or ends with the conventional namespace terminators (`#`
/// or `/`). This excludes JSON-LD CURIE aliases like `schema:name` while
/// accepting both standard HTTP namespaces and URN-style ones like
/// `urn:example:vocab#`.
fn is_namespace_iri(s: &str) -> bool {
    if !is_absolute_iri(s) {
        return false;
    }
    s.contains("://") || s.ends_with('#') || s.ends_with('/')
}

/// Prepend envelope-derived `PREFIX` / `BASE` directives to a SPARQL query
/// string, **per-directive-class and all-or-nothing**:
///
/// - Envelope prefixes are prepended only if `sparql` has no `PREFIX` declarations.
/// - Envelope `BASE` is prepended only if `sparql` has no `BASE` declaration.
pub fn apply_sparql_context(sparql: &str, directives: &SparqlContextDirectives) -> String {
    let has_prefix = sparql_has_directive(sparql, "PREFIX");
    let has_base = sparql_has_directive(sparql, "BASE");

    let mut prelude = String::new();
    if !has_base {
        if let Some(iri) = directives.base.as_deref() {
            prelude.push_str(&format!("BASE <{iri}>\n"));
        }
    }
    if !has_prefix {
        for p in &directives.prefixes {
            prelude.push_str(p);
            prelude.push('\n');
        }
    }

    if prelude.is_empty() {
        sparql.to_string()
    } else {
        prelude.push_str(sparql);
        prelude
    }
}

/// Identifier-character predicate for SPARQL keyword boundary detection.
fn is_sparql_ident_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}

/// Case-insensitive detection of a SPARQL keyword directive at any
/// token-boundary position.
fn sparql_has_directive(sparql: &str, keyword: &str) -> bool {
    let lower_sparql = sparql.to_ascii_lowercase();
    let lower_keyword = keyword.to_ascii_lowercase();
    let bytes = lower_sparql.as_bytes();
    let kw = lower_keyword.as_bytes();
    let kn = kw.len();
    let mut i = 0;
    while i + kn <= bytes.len() {
        if &bytes[i..i + kn] == kw
            && (i == 0 || !is_sparql_ident_char(bytes[i - 1] as char))
            && (i + kn == bytes.len() || !is_sparql_ident_char(bytes[i + kn] as char))
        {
            return true;
        }
        i += 1;
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    // -------------------------------------------------------------------------
    // Deserialization smoke tests
    // -------------------------------------------------------------------------

    #[test]
    fn deserializes_minimal_envelope() {
        let body = json!({
            "queries": {
                "a": {
                    "language": "jsonld",
                    "query": { "from": "myledger", "select": {"?s": ["*"]}, "where": [] }
                }
            }
        });
        let req: MultiQueryRequest = serde_json::from_value(body).unwrap();
        assert_eq!(req.queries.len(), 1);
        assert!(req.as_of.is_none());
    }

    #[test]
    fn deserializes_full_envelope_with_iso_asof_and_mixed_languages() {
        let body = json!({
            "@context": { "schema": "http://schema.org/" },
            "asOf": "2024-01-01T12:00:00Z",
            "opts": { "meta": true },
            "queries": {
                "alice": {
                    "language": "jsonld",
                    "query": { "from": "ledgerA", "select": {"?s": ["*"]}, "where": [] }
                },
                "brian": {
                    "language": "sparql",
                    "query": "SELECT ?x FROM <ledgerB> WHERE { ?x ?p ?o }"
                }
            }
        });
        let req: MultiQueryRequest = serde_json::from_value(body).unwrap();
        assert_eq!(req.queries.len(), 2);
        assert!(matches!(req.as_of, Some(AsOf::Iso(_))));
        assert_eq!(req.queries["alice"].language, SubqueryLanguage::JsonLd);
        assert_eq!(req.queries["brian"].language, SubqueryLanguage::Sparql);
    }

    #[test]
    fn deserializes_json_ld_alias_for_language() {
        let body = json!({
            "queries": {
                "a": {
                    "language": "json-ld",
                    "query": { "from": "myledger", "select": {"?s": ["*"]}, "where": [] }
                }
            }
        });
        let req: MultiQueryRequest = serde_json::from_value(body).unwrap();
        assert_eq!(req.queries["a"].language, SubqueryLanguage::JsonLd);
    }

    #[test]
    fn deserializes_integer_asof() {
        let body = json!({
            "asOf": 42,
            "queries": {
                "a": {
                    "language": "jsonld",
                    "query": { "from": "myledger", "select": {"?s": ["*"]}, "where": [] }
                }
            }
        });
        let req: MultiQueryRequest = serde_json::from_value(body).unwrap();
        assert_eq!(req.as_of, Some(AsOf::T(42)));
    }

    // -------------------------------------------------------------------------
    // Validation
    // -------------------------------------------------------------------------

    fn jsonld(from: &str) -> MultiQuerySubquery {
        MultiQuerySubquery {
            language: SubqueryLanguage::JsonLd,
            query: json!({ "from": from, "select": {"?s": ["*"]}, "where": [] }),
            opts: None,
        }
    }

    fn sparql(body: &str) -> MultiQuerySubquery {
        MultiQuerySubquery {
            language: SubqueryLanguage::Sparql,
            query: json!(body),
            opts: None,
        }
    }

    fn envelope_with(
        queries: &[(&str, MultiQuerySubquery)],
        as_of: Option<AsOf>,
    ) -> MultiQueryRequest {
        let mut map = indexmap::IndexMap::new();
        for (alias, sq) in queries {
            map.insert((*alias).to_string(), sq.clone());
        }
        MultiQueryRequest {
            context: None,
            as_of,
            opts: None,
            queries: map,
        }
    }

    #[test]
    fn rejects_empty_envelope() {
        let req = MultiQueryRequest {
            context: None,
            as_of: None,
            opts: None,
            queries: indexmap::IndexMap::new(),
        };
        assert!(matches!(
            validate_envelope(&req, &MultiQueryBounds::DEFAULT),
            Err(MultiQueryValidationError::EmptyEnvelope)
        ));
    }

    #[test]
    fn rejects_too_many_queries() {
        let mut map = indexmap::IndexMap::new();
        for i in 0..10 {
            map.insert(format!("q{i}"), jsonld("myledger"));
        }
        let req = MultiQueryRequest {
            context: None,
            as_of: None,
            opts: None,
            queries: map,
        };
        let bounds = MultiQueryBounds {
            max_queries: 5,
            ..MultiQueryBounds::DEFAULT
        };
        assert!(matches!(
            validate_envelope(&req, &bounds),
            Err(MultiQueryValidationError::TooManyQueries {
                actual: 10,
                limit: 5
            })
        ));
    }

    #[test]
    fn rejects_too_many_distinct_ledgers() {
        let req = envelope_with(
            &[
                ("a", jsonld("ledgerA")),
                ("b", jsonld("ledgerB")),
                ("c", jsonld("ledgerC")),
            ],
            None,
        );
        let bounds = MultiQueryBounds {
            max_distinct_ledgers: 2,
            ..MultiQueryBounds::DEFAULT
        };
        assert!(matches!(
            validate_envelope(&req, &bounds),
            Err(MultiQueryValidationError::TooManyDistinctLedgers {
                actual: 3,
                limit: 2
            })
        ));
    }

    #[test]
    fn rejects_integer_asof_with_multi_ledger() {
        let req = envelope_with(
            &[("a", jsonld("ledgerA")), ("b", jsonld("ledgerB"))],
            Some(AsOf::T(42)),
        );
        assert!(matches!(
            validate_envelope(&req, &MultiQueryBounds::DEFAULT),
            Err(MultiQueryValidationError::AsOfIntegerMultiLedger { distinct: 2 })
        ));
    }

    #[test]
    fn accepts_integer_asof_with_single_ledger() {
        let req = envelope_with(&[("a", jsonld("ledgerA"))], Some(AsOf::T(42)));
        let distinct = validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap();
        assert_eq!(distinct.len(), 1);
        assert!(distinct.contains("ledgerA:main"));
    }

    #[test]
    fn rejects_jsonld_temporal_pin_under_envelope_asof() {
        let req = envelope_with(
            &[("a", jsonld("ledgerA@t:42"))],
            Some(AsOf::Iso("2024-01-01T00:00:00Z".into())),
        );
        let err = validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap_err();
        assert!(matches!(
            err,
            MultiQueryValidationError::AsOfCollision { .. }
        ));
    }

    #[test]
    fn rejects_sparql_temporal_pin_under_envelope_asof() {
        let req = envelope_with(
            &[(
                "b",
                sparql("SELECT ?x FROM <ledgerA@t:42> WHERE { ?x ?p ?o }"),
            )],
            Some(AsOf::Iso("2024-01-01T00:00:00Z".into())),
        );
        let err = validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap_err();
        assert!(matches!(
            err,
            MultiQueryValidationError::AsOfCollision { .. }
        ));
    }

    #[test]
    fn rejects_inner_t_field_under_envelope_asof() {
        let mut sq = jsonld("ledgerA");
        sq.query
            .as_object_mut()
            .unwrap()
            .insert("t".into(), json!(99));
        let req = envelope_with(&[("a", sq)], Some(AsOf::Iso("2024-01-01T00:00:00Z".into())));
        let err = validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap_err();
        assert!(matches!(
            err,
            MultiQueryValidationError::AsOfCollision { .. }
        ));
    }

    #[test]
    fn allows_temporal_pin_when_envelope_has_no_asof() {
        let req = envelope_with(&[("a", jsonld("ledgerA@t:42"))], None);
        validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap();
    }

    #[test]
    fn rejects_opts_t_at_envelope_level() {
        let mut req = envelope_with(&[("a", jsonld("ledgerA"))], None);
        req.opts = Some(json!({ "t": 42 }));
        let err = validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap_err();
        match err {
            MultiQueryValidationError::OptsTNotAllowed { ref alias } => {
                assert_eq!(alias, "<envelope>");
            }
            other => panic!("expected OptsTNotAllowed at envelope, got {other:?}"),
        }
    }

    #[test]
    fn rejects_opts_t_in_subquery() {
        let mut sq = jsonld("ledgerA");
        sq.opts = Some(json!({ "t": 42 }));
        let req = envelope_with(&[("a", sq)], None);
        let err = validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap_err();
        assert!(matches!(
            err,
            MultiQueryValidationError::OptsTNotAllowed { .. }
        ));
    }

    #[test]
    fn rejects_opts_t_in_jsonld_body_opts() {
        // Regression: opts.t must be rejected everywhere it can appear.
        // Body opts now win the dispatcher's merge with highest
        // precedence, so a body-level opts.t would be the authoritative
        // pin if it slipped past validation — exactly the silent
        // override the "pin via from / asOf only" rule exists to
        // prevent. Mirrors the existing envelope/sub.opts checks.
        let sq = MultiQuerySubquery {
            language: SubqueryLanguage::JsonLd,
            query: json!({
                "from":   "ledgerA",
                "select": ["?s"],
                "where":  { "@id": "?s" },
                "opts":   { "t": 42 }
            }),
            opts: None,
        };
        let req = envelope_with(&[("a", sq)], None);
        let err = validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap_err();
        match err {
            MultiQueryValidationError::OptsTNotAllowed { ref alias } => {
                assert_eq!(alias, "a");
            }
            other => panic!("expected OptsTNotAllowed for body opts.t, got {other:?}"),
        }
    }

    #[test]
    fn rejects_missing_from_jsonld() {
        let sq = MultiQuerySubquery {
            language: SubqueryLanguage::JsonLd,
            query: json!({ "select": {"?s": ["*"]}, "where": [] }),
            opts: None,
        };
        let req = envelope_with(&[("a", sq)], None);
        let err = validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap_err();
        assert!(matches!(err, MultiQueryValidationError::MissingFrom { .. }));
    }

    #[test]
    fn rejects_missing_from_sparql() {
        let req = envelope_with(&[("a", sparql("SELECT ?x WHERE { ?x ?p ?o }"))], None);
        let err = validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap_err();
        assert!(matches!(err, MultiQueryValidationError::MissingFrom { .. }));
    }

    #[test]
    fn rejects_envelope_max_concurrency_over_limit() {
        let mut req = envelope_with(&[("a", jsonld("ledgerA"))], None);
        req.opts = Some(json!({ "maxConcurrency": 999 }));
        let bounds = MultiQueryBounds {
            max_concurrency: 16,
            ..MultiQueryBounds::DEFAULT
        };
        let err = validate_envelope(&req, &bounds).unwrap_err();
        assert!(matches!(
            err,
            MultiQueryValidationError::MaxConcurrencyExceeded { .. }
        ));
    }

    #[test]
    fn rejects_envelope_timeout_over_limit() {
        let mut req = envelope_with(&[("a", jsonld("ledgerA"))], None);
        req.opts = Some(json!({ "timeoutMs": 999_999 }));
        let bounds = MultiQueryBounds {
            max_envelope_timeout_ms: 60_000,
            ..MultiQueryBounds::DEFAULT
        };
        let err = validate_envelope(&req, &bounds).unwrap_err();
        assert!(matches!(
            err,
            MultiQueryValidationError::TimeoutExceeded { .. }
        ));
    }

    #[test]
    fn rejects_jsonld_body_not_object() {
        let sq = MultiQuerySubquery {
            language: SubqueryLanguage::JsonLd,
            query: json!("not an object"),
            opts: None,
        };
        let req = envelope_with(&[("a", sq)], None);
        let err = validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap_err();
        assert!(matches!(
            err,
            MultiQueryValidationError::JsonLdBodyNotObject { .. }
        ));
    }

    #[test]
    fn rejects_sparql_body_not_string() {
        let sq = MultiQuerySubquery {
            language: SubqueryLanguage::Sparql,
            query: json!({ "not": "a string" }),
            opts: None,
        };
        let req = envelope_with(&[("a", sq)], None);
        let err = validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap_err();
        assert!(matches!(
            err,
            MultiQueryValidationError::SparqlBodyNotString { .. }
        ));
    }

    #[test]
    fn distinct_ledger_set_strips_temporal_suffix() {
        let req = envelope_with(
            &[
                ("a", jsonld("ledgerA@t:42")),
                ("b", jsonld("ledgerA@t:99")),
                ("c", jsonld("ledgerA")),
            ],
            None,
        );
        let distinct = validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap();
        assert_eq!(distinct.len(), 1);
        assert!(distinct.contains("ledgerA:main"));
    }

    /// `mydb` and `mydb:main` are one ledger: counting them twice trips the
    /// distinct-ledger limit and the single-ledger `asOf` rule.
    #[test]
    fn distinct_ledger_set_counts_spellings_of_one_ledger_once() {
        let req = envelope_with(
            &[("a", jsonld("mydb")), ("b", jsonld("mydb:main@t:3"))],
            None,
        );
        let distinct = validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap();
        assert_eq!(distinct.len(), 1, "{distinct:?}");
        assert!(distinct.contains("mydb:main"));
    }

    /// Every tag of the shared grammar is a pin to the validator — the same
    /// set the snapshot rewriter honours, so a pin it leaves alone is one the
    /// collision check saw and the distinct-ledger count stripped.
    #[test]
    fn validator_recognises_every_grammar_tag_as_a_pin() {
        for pinned in [
            "ledgerA@time:2024-01-01T00:00:00Z",
            "ledgerA@iso:2024-01-01T00:00:00Z",
            "ledgerA@recorded:2024-01-01T00:00:00Z",
            "ledgerA@snapshot:42",
            "ledgerA@commit:abcdef",
            "ledgerA@time:2024-01-01T00:00:00Z#txn-meta",
        ] {
            let req = envelope_with(
                &[("a", jsonld(pinned)), ("b", jsonld("ledgerA"))],
                Some(AsOf::Iso("2024-01-01T00:00:00Z".into())),
            );
            let err = validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap_err();
            assert!(
                matches!(err, MultiQueryValidationError::AsOfCollision { .. }),
                "{pinned}: {err:?}"
            );
            let req = envelope_with(&[("a", jsonld(pinned)), ("b", jsonld("ledgerA"))], None);
            let distinct = validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap();
            assert_eq!(distinct.len(), 1, "{pinned}: {distinct:?}");
            assert!(distinct.contains("ledgerA:main"), "{pinned}: {distinct:?}");
        }
    }

    #[test]
    fn distinct_ledger_set_counts_sparql_from_clauses() {
        let req = envelope_with(
            &[
                ("a", sparql("SELECT ?x FROM <ledgerA> WHERE { ?x ?p ?o }")),
                (
                    "b",
                    sparql("SELECT ?x FROM <ledgerB> FROM NAMED <ledgerC> WHERE { ?x ?p ?o }"),
                ),
            ],
            None,
        );
        let distinct = validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap();
        assert_eq!(distinct.len(), 3);
        assert!(distinct.contains("ledgerA:main"));
        assert!(distinct.contains("ledgerB:main"));
        assert!(distinct.contains("ledgerC:main"));
    }

    /// A prefixed name in `FROM` counts as the ledger written there.
    #[test]
    fn distinct_ledger_set_counts_prefixed_sparql_from_names() {
        let req = envelope_with(
            &[(
                "a",
                sparql(
                    "SELECT ?x FROM <ledgerA> FROM ledgerB:main FROM NAMED ledgerC:dev \
                     WHERE { ?x ?p ?o }",
                ),
            )],
            None,
        );
        let distinct = validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap();
        assert_eq!(distinct.len(), 3, "{distinct:?}");
        assert!(distinct.contains("ledgerA:main"));
        assert!(distinct.contains("ledgerB:main"));
        assert!(distinct.contains("ledgerC:dev"));
    }

    /// A SPARQL sub-query that does not parse reads nothing: it has no
    /// members, and its siblings' ledgers are counted as usual.
    #[test]
    fn a_sparql_subquery_that_does_not_parse_has_no_members() {
        for text in [
            "not a SPARQL query",
            "SELECT ?x FROM <ledgerA> WHERE { this is not valid SPARQL }",
        ] {
            let req = envelope_with(
                &[
                    ("a", sparql(text)),
                    ("b", sparql("SELECT ?x FROM <ledgerB> WHERE { ?x ?p ?o }")),
                ],
                None,
            );
            let ledgers = validate_envelope_ledgers(&req, &MultiQueryBounds::DEFAULT).unwrap();
            assert_eq!(ledgers.members["a"], Vec::new(), "{text}");
            assert_eq!(
                ledgers.distinct.into_iter().collect::<Vec<_>>(),
                vec!["ledgerB:main".to_string()],
                "{text}"
            );
        }
    }

    // -------------------------------------------------------------------------
    // Merge helpers
    // -------------------------------------------------------------------------

    #[test]
    fn merged_context_returns_envelope_when_inner_absent() {
        let env = json!({ "schema": "http://schema.org/" });
        let merged = merged_context(Some(&env), None).unwrap();
        assert_eq!(merged, env);
    }

    #[test]
    fn merged_context_inner_extends_outer_with_inner_winning() {
        let env = json!({ "schema": "http://schema.org/", "ex": "http://example.org/" });
        let inner = json!({ "ex": "http://override.example.org/", "name": "schema:name" });
        let merged = merged_context(Some(&env), Some(&inner)).unwrap();
        let obj = merged.as_object().unwrap();
        assert_eq!(obj["schema"], "http://schema.org/");
        assert_eq!(obj["ex"], "http://override.example.org/");
        assert_eq!(obj["name"], "schema:name");
    }

    #[test]
    fn merged_context_null_inner_resets_to_none() {
        let env = json!({ "schema": "http://schema.org/" });
        let merged = merged_context(Some(&env), Some(&JsonValue::Null));
        assert!(merged.is_none());
    }

    /// A JSON-LD body runs with its own `opts` over the sub-query's over the
    /// envelope's, key by key; validation and the dispatcher both read it so.
    #[test]
    fn effective_jsonld_body_merges_opts_most_specific_first() {
        let body = json!({ "from": "a", "opts": { "from": "b", "meta": true } });
        let effective = effective_jsonld_body(
            Some(&json!({ "from": "c", "fromNamed": ["d"], "max-fuel": 1 })),
            Some(&json!({ "fromNamed": ["e"], "max-fuel": 2 })),
            body,
        );
        assert_eq!(
            effective,
            json!({
                "from": "a",
                "opts": { "from": "b", "meta": true, "fromNamed": ["e"], "max-fuel": 2 }
            })
        );
        let untouched = json!({ "from": "a" });
        assert_eq!(
            effective_jsonld_body(None, None, untouched.clone()),
            untouched
        );
    }

    #[test]
    fn merged_opts_shallow_merges_with_inner_winning() {
        let env = json!({ "meta": true, "fuel": 10000 });
        let inner = json!({ "fuel": 1000, "policy": "alice" });
        let merged = merged_opts(Some(&env), Some(&inner)).unwrap();
        let obj = merged.as_object().unwrap();
        assert_eq!(obj["meta"], true);
        assert_eq!(obj["fuel"], 1000);
        assert_eq!(obj["policy"], "alice");
    }

    // -------------------------------------------------------------------------
    // SPARQL context injection
    // -------------------------------------------------------------------------

    #[test]
    fn sparql_directives_extract_prefixes_and_base() {
        let ctx = json!({
            "schema": "http://schema.org/",
            "ex":     "http://example.org/",
            "@base":  "http://example.org/data/",
            "@vocab": "http://example.org/",
            "name":   { "@id": "schema:name", "@type": "xsd:string" }
        });
        let directives = SparqlContextDirectives::from_context(&ctx);
        assert_eq!(directives.base.as_deref(), Some("http://example.org/data/"));
        assert_eq!(directives.prefixes.len(), 2);
        // Term definitions and @vocab dropped.
        assert!(!directives
            .prefixes
            .iter()
            .any(|p| p.contains("name") || p.contains("@vocab")));
    }

    #[test]
    fn apply_sparql_context_injects_when_no_directives_present() {
        let directives = SparqlContextDirectives {
            prefixes: vec!["PREFIX schema: <http://schema.org/>".into()],
            base: Some("http://example.org/".into()),
        };
        let sparql = "SELECT ?x WHERE { ?x schema:name 'Alice' }";
        let out = apply_sparql_context(sparql, &directives);
        assert!(out.contains("PREFIX schema:"));
        assert!(out.contains("BASE <http://example.org/>"));
        assert!(out.ends_with(sparql));
    }

    #[test]
    fn apply_sparql_context_skips_prefixes_when_query_has_any() {
        let directives = SparqlContextDirectives {
            prefixes: vec!["PREFIX schema: <http://schema.org/>".into()],
            base: Some("http://example.org/".into()),
        };
        let sparql = "PREFIX ex: <http://example.org/>\nSELECT ?x WHERE { ?x ?p ?o }";
        let out = apply_sparql_context(sparql, &directives);
        // BASE still injected (different directive class).
        assert!(out.contains("BASE <http://example.org/>"));
        // Envelope prefix is NOT injected — sub-query has its own PREFIX directives.
        assert_eq!(out.matches("PREFIX schema:").count(), 0);
    }

    #[test]
    fn apply_sparql_context_skips_base_when_query_has_base() {
        let directives = SparqlContextDirectives {
            prefixes: vec!["PREFIX schema: <http://schema.org/>".into()],
            base: Some("http://example.org/".into()),
        };
        let sparql = "BASE <http://other.example.org/>\nSELECT ?x WHERE { ?x ?p ?o }";
        let out = apply_sparql_context(sparql, &directives);
        // Envelope base is NOT injected — sub-query has its own BASE.
        assert_eq!(out.matches("BASE <http://example.org/>").count(), 0);
        // PREFIX still injected.
        assert!(out.contains("PREFIX schema:"));
    }

    #[test]
    fn apply_sparql_context_noop_when_query_has_both() {
        let directives = SparqlContextDirectives {
            prefixes: vec!["PREFIX schema: <http://schema.org/>".into()],
            base: Some("http://example.org/".into()),
        };
        let sparql = "PREFIX ex: <http://example.org/>\nBASE <http://other.example.org/>\nSELECT ?x WHERE { ?x ?p ?o }";
        let out = apply_sparql_context(sparql, &directives);
        assert_eq!(out, sparql);
    }

    // -------------------------------------------------------------------------
    // SPARQL sub-query members
    // -------------------------------------------------------------------------

    fn sparql_members(text: &str) -> Vec<SubqueryLedger> {
        validate_sparql_subquery("a", &sparql(text), None, false)
            .expect("SPARQL parses")
            .members
    }

    fn pin_count(members: &[SubqueryLedger]) -> usize {
        members.iter().filter(|m| m.at.is_some()).count()
    }

    #[test]
    fn sparql_temporal_pin_detected_in_from() {
        let cases = [
            "SELECT * FROM <ledger@t:42> WHERE { ?x ?p ?o }",
            "SELECT * FROM NAMED <ledger@iso:2024-01-01T00:00:00Z> WHERE { ?x ?p ?o }",
            "SELECT * FROM <ledger@commit:abc123> WHERE { ?x ?p ?o }",
        ];
        for text in cases {
            let members = sparql_members(text);
            assert!(
                pin_count(&members) >= 1,
                "expected temporal pin in: {text} (got {members:?})"
            );
        }
    }

    #[test]
    fn sparql_temporal_pin_not_detected_in_plain_query() {
        let members = sparql_members("SELECT * FROM <ledger> WHERE { ?x ?p ?o }");
        assert_eq!(pin_count(&members), 0);

        let members = sparql_members(
            "PREFIX ex: <http://example.org/> SELECT * FROM <ledger> WHERE { ?x ex:name ?n }",
        );
        assert_eq!(pin_count(&members), 0);
    }

    #[test]
    fn sparql_temporal_marker_inside_string_literal_not_flagged() {
        // The marker only appears inside a string literal (not a FROM IRI),
        // so the AST-based reading does not flag it — substring scans
        // would false-positive here.
        let text = r#"SELECT ?x FROM <ledgerA> WHERE { ?x <http://example.org/note> "see @t:42 in the docs" }"#;
        assert_eq!(pin_count(&sparql_members(text)), 0);
    }

    /// A fragment or a pin on a member does not change which ledger it names.
    #[test]
    fn sparql_members_name_the_ledger_the_engine_reads() {
        let members = sparql_members(
            "SELECT * FROM <ledgerA@t:3#txn-meta> FROM NAMED ledgerB:dev WHERE { ?x ?p ?o }",
        );
        assert_eq!(
            members,
            vec![
                SubqueryLedger {
                    ledger: "ledgerA:main".into(),
                    at: Some(crate::TimeSpec::AtT(3)),
                },
                SubqueryLedger {
                    ledger: "ledgerB:dev".into(),
                    at: None,
                },
            ]
        );
    }

    /// The envelope context's `PREFIX` / `BASE` apply to the text the members
    /// are read from.
    #[test]
    fn sparql_members_are_read_from_the_text_the_dispatcher_runs() {
        let context = json!({ "ex": "http://example.org/" });
        let text = "SELECT ?x FROM <ledgerA> WHERE { ?x ex:name ?n }";
        assert_eq!(
            sparql_subquery_text(text, Some(&context)),
            format!("PREFIX ex: <http://example.org/>\n{text}")
        );
        let members = validate_sparql_subquery("a", &sparql(text), Some(&context), false)
            .expect("SPARQL parses")
            .members;
        assert_eq!(members.len(), 1);
        assert_eq!(members[0].ledger, "ledgerA:main");
    }

    /// Text with a parse error the parser recovers from has no members
    /// either: validation reads it as strictly as the query runs.
    #[test]
    fn a_sparql_subquery_with_a_recovered_parse_error_has_no_members() {
        let text = "SELECT ?x FROM <ledgerA> WHERE { ?x ?p ?o . ?x }";
        let parsed = fluree_db_sparql::parse_sparql(text);
        assert!(
            parsed.has_errors() && parsed.ast.is_some(),
            "the fixture must parse with an error and still yield an AST"
        );
        let members = validate_sparql_subquery("a", &sparql(text), None, false)
            .unwrap()
            .members;
        assert_eq!(members, Vec::new());
    }

    #[test]
    fn a_sparql_dataset_clause_that_cannot_be_read_is_an_error() {
        let text = "SELECT ?x FROM <ledgerA@foo> WHERE { ?x ?p ?o }";
        let err = validate_sparql_subquery("a", &sparql(text), None, false).unwrap_err();
        assert!(
            matches!(err, MultiQueryValidationError::SparqlUnreadable { .. }),
            "got: {err:?}"
        );
    }

    /// A spelling of a ledger is one ledger, whichever surface and form names
    /// it, and a member that names no ledger (a graph IRI, which a connection
    /// surface refuses) counts none.
    #[test]
    fn members_are_keyed_by_the_ledger_each_spelling_names() {
        let req = envelope_with(
            &[
                (
                    "a",
                    sparql(
                        "SELECT * FROM <urn:fluree:mydb:main> FROM NAMED <mydb#txn-meta> \
                         FROM NAMED <http://ex.org/g> WHERE { ?x ?p ?o }",
                    ),
                ),
                ("b", jsonld("urn:fluree:mydb")),
            ],
            None,
        );
        let ledgers = validate_envelope_ledgers(&req, &MultiQueryBounds::DEFAULT).unwrap();
        assert_eq!(ledgers.distinct.iter().collect::<Vec<_>>(), ["mydb:main"]);
        let names = |alias: &str| -> Vec<String> {
            ledgers.members[alias]
                .iter()
                .map(|m| m.ledger.clone())
                .collect()
        };
        assert_eq!(names("a"), ["mydb:main", "mydb:main"]);
        assert_eq!(names("b"), ["mydb:main"]);
    }

    /// A JSON-LD body's dataset is read where the engine reads it: its named
    /// graphs, and its `opts`, which win over the top level.
    #[test]
    fn jsonld_members_are_every_ledger_the_body_reads() {
        let sq = |query: JsonValue| MultiQuerySubquery {
            language: SubqueryLanguage::JsonLd,
            query,
            opts: None,
        };
        let req = envelope_with(
            &[
                (
                    "named",
                    sq(json!({
                        "from": "ledgerA",
                        "fromNamed": { "b": { "@id": "ledgerB", "@graph": "txn-meta" } },
                        "select": ["?s"], "where": []
                    })),
                ),
                (
                    "legacy",
                    sq(json!({
                        "from": "ledgerA",
                        "from-named": ["ledgerC@t:2"],
                        "select": ["?s"], "where": []
                    })),
                ),
                (
                    "opts",
                    sq(json!({
                        "from": "ledgerOverridden",
                        "opts": { "from": ["ledgerD", { "@id": "ledgerE" }] },
                        "select": ["?s"], "where": []
                    })),
                ),
            ],
            None,
        );
        let ledgers = validate_envelope_ledgers(&req, &MultiQueryBounds::DEFAULT).unwrap();
        assert_eq!(
            ledgers.distinct.iter().collect::<Vec<_>>(),
            [
                "ledgerA:main",
                "ledgerB:main",
                "ledgerC:main",
                "ledgerD:main",
                "ledgerE:main"
            ]
        );
        assert_eq!(
            ledgers.members["legacy"][1],
            SubqueryLedger {
                ledger: "ledgerC:main".into(),
                at: Some(crate::TimeSpec::AtT(2)),
            }
        );

        // The named ledgers count toward the envelope's bound.
        let bounds = MultiQueryBounds {
            max_distinct_ledgers: 1,
            ..MultiQueryBounds::DEFAULT
        };
        let req = envelope_with(&[("named", req.queries["named"].clone())], None);
        assert!(matches!(
            validate_envelope(&req, &bounds).unwrap_err(),
            MultiQueryValidationError::TooManyDistinctLedgers { actual: 2, .. }
        ));
    }

    /// Under an envelope `asOf`, a JSON-LD member that names its own time
    /// collides wherever the body names it, and a history end (`to`) is
    /// refused wherever the parser reads one.
    #[test]
    fn jsonld_pins_and_history_ends_are_found_where_the_parser_reads_them() {
        let as_of = || Some(AsOf::Iso("2024-01-01T00:00:00Z".into()));
        for query in [
            json!({ "from": "ledgerA", "fromNamed": { "b": { "@id": "ledgerB", "t": 1 } } }),
            json!({ "from": "ledgerA", "from-named": "ledgerB@t:1" }),
            json!({ "from": "ledgerA", "opts": { "from": "ledgerA@t:1" } }),
        ] {
            let sq = MultiQuerySubquery {
                language: SubqueryLanguage::JsonLd,
                query: query.clone(),
                opts: None,
            };
            let req = envelope_with(&[("a", sq.clone())], as_of());
            assert!(
                matches!(
                    validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap_err(),
                    MultiQueryValidationError::AsOfCollision { .. }
                ),
                "{query}"
            );
            validate_envelope(
                &envelope_with(&[("a", sq)], None),
                &MultiQueryBounds::DEFAULT,
            )
            .unwrap();
        }
        let sq = MultiQuerySubquery {
            language: SubqueryLanguage::JsonLd,
            query: json!({ "from": "ledgerA@t:1", "opts": { "to": "ledgerA@t:2" } }),
            opts: None,
        };
        assert!(matches!(
            validate_envelope(
                &envelope_with(&[("a", sq)], None),
                &MultiQueryBounds::DEFAULT
            )
            .unwrap_err(),
            MultiQueryValidationError::HistoryQueryInEnvelope { .. }
        ));
    }

    // -------------------------------------------------------------------------
    // JSON-LD object-form `from` (review fix High #2)
    // -------------------------------------------------------------------------

    #[test]
    fn jsonld_object_from_with_explicit_t_field_flagged_under_envelope_asof() {
        let sq = MultiQuerySubquery {
            language: SubqueryLanguage::JsonLd,
            query: json!({
                "from": { "@id": "ledgerA", "t": 42 },
                "select": {"?s": ["*"]},
                "where": []
            }),
            opts: None,
        };
        let req = envelope_with(&[("a", sq)], Some(AsOf::Iso("2024-01-01T00:00:00Z".into())));
        let err = validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap_err();
        assert!(
            matches!(err, MultiQueryValidationError::AsOfCollision { ref location, .. } if location.contains("names its own time for 'ledgerA:main'")),
            "got: {err:?}"
        );
    }

    #[test]
    fn jsonld_object_from_with_explicit_at_field_flagged_under_envelope_asof() {
        let sq = MultiQuerySubquery {
            language: SubqueryLanguage::JsonLd,
            query: json!({
                "from": { "id": "ledgerA", "at": "commit:abc123" },
                "select": {"?s": ["*"]},
                "where": []
            }),
            opts: None,
        };
        let req = envelope_with(&[("a", sq)], Some(AsOf::Iso("2024-01-01T00:00:00Z".into())));
        let err = validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap_err();
        assert!(
            matches!(err, MultiQueryValidationError::AsOfCollision { ref location, .. } if location.contains("names its own time for 'ledgerA:main'")),
            "got: {err:?}"
        );
    }

    #[test]
    fn jsonld_object_from_in_array_with_t_field_flagged() {
        let sq = MultiQuerySubquery {
            language: SubqueryLanguage::JsonLd,
            query: json!({
                "from": [
                    "ledgerA",
                    { "@id": "ledgerB", "t": 99 }
                ],
                "select": {"?s": ["*"]},
                "where": []
            }),
            opts: None,
        };
        let req = envelope_with(&[("a", sq)], Some(AsOf::Iso("2024-01-01T00:00:00Z".into())));
        let err = validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap_err();
        assert!(matches!(
            err,
            MultiQueryValidationError::AsOfCollision { .. }
        ));
    }

    #[test]
    fn jsonld_object_from_without_explicit_pin_accepted_under_envelope_asof() {
        let sq = MultiQuerySubquery {
            language: SubqueryLanguage::JsonLd,
            query: json!({
                "from": { "@id": "ledgerA", "alias": "primary" },
                "select": {"?s": ["*"]},
                "where": []
            }),
            opts: None,
        };
        let req = envelope_with(&[("a", sq)], Some(AsOf::Iso("2024-01-01T00:00:00Z".into())));
        let distinct = validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap();
        assert!(distinct.contains("ledgerA:main"));
    }

    #[test]
    fn jsonld_object_from_with_id_containing_suffix_still_flagged() {
        // Suffix in the identifier string — same collision as string form.
        let sq = MultiQuerySubquery {
            language: SubqueryLanguage::JsonLd,
            query: json!({
                "from": { "@id": "ledgerA@t:42" },
                "select": {"?s": ["*"]},
                "where": []
            }),
            opts: None,
        };
        let req = envelope_with(&[("a", sq)], Some(AsOf::Iso("2024-01-01T00:00:00Z".into())));
        let err = validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap_err();
        assert!(matches!(
            err,
            MultiQueryValidationError::AsOfCollision { .. }
        ));
    }

    // -------------------------------------------------------------------------
    // Per-subquery emptiness (review fix High #1)
    // -------------------------------------------------------------------------

    #[test]
    fn rejects_second_subquery_with_empty_from_array_after_valid_first() {
        let valid = jsonld("ledgerA");
        let empty = MultiQuerySubquery {
            language: SubqueryLanguage::JsonLd,
            query: json!({
                "from": [],
                "select": {"?s": ["*"]},
                "where": []
            }),
            opts: None,
        };
        let req = envelope_with(&[("a", valid), ("b", empty)], None);
        let err = validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap_err();
        match err {
            MultiQueryValidationError::MissingFrom { ref alias } => assert_eq!(alias, "b"),
            other => panic!("expected MissingFrom on alias 'b', got {other:?}"),
        }
    }

    #[test]
    fn rejects_subquery_with_object_from_missing_id() {
        let valid = jsonld("ledgerA");
        let no_id = MultiQuerySubquery {
            language: SubqueryLanguage::JsonLd,
            query: json!({
                "from": { "alias": "primary" },
                "select": {"?s": ["*"]},
                "where": []
            }),
            opts: None,
        };
        let req = envelope_with(&[("a", valid), ("b", no_id)], None);
        let err = validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap_err();
        match err {
            MultiQueryValidationError::JsonLdDatasetUnreadable {
                ref alias,
                ref message,
            } => {
                assert_eq!(alias, "b");
                assert!(message.contains("'@id' or 'id'"), "{message}");
            }
            other => panic!("expected the parser's error on alias 'b', got {other:?}"),
        }
    }

    // -------------------------------------------------------------------------
    // SPARQL prefix-shape filtering (review fix Medium #2)
    // -------------------------------------------------------------------------

    #[test]
    fn sparql_directives_skip_curie_alias_term_mappings() {
        // "name": "schema:name" is a JSON-LD term alias, not a namespace IRI.
        // Emitting `PREFIX name: <schema:name>` would produce invalid SPARQL.
        let ctx = json!({
            "schema": "http://schema.org/",
            "name":   "schema:name"
        });
        let directives = SparqlContextDirectives::from_context(&ctx);
        assert_eq!(directives.prefixes.len(), 1);
        assert!(directives.prefixes[0].contains("PREFIX schema:"));
        assert!(!directives.prefixes.iter().any(|p| p.contains("name:")));
    }

    #[test]
    fn sparql_directives_skip_invalid_prefix_names() {
        // Key with characters not in the conservative PN_PREFIX subset.
        let ctx = json!({
            "1abc":      "http://example.org/",  // starts with digit
            "with space": "http://example.org/", // contains space
            "ok":        "http://example.org/"
        });
        let directives = SparqlContextDirectives::from_context(&ctx);
        assert_eq!(directives.prefixes.len(), 1);
        assert!(directives.prefixes[0].contains("PREFIX ok:"));
    }

    #[test]
    fn sparql_directives_accept_urn_namespace_with_hash_terminator() {
        let ctx = json!({
            "ex": "urn:example:vocab#"
        });
        let directives = SparqlContextDirectives::from_context(&ctx);
        assert_eq!(directives.prefixes.len(), 1);
        assert!(directives.prefixes[0].contains("urn:example:vocab#"));
    }

    #[test]
    fn sparql_directives_skip_non_absolute_base() {
        let ctx = json!({
            "@base": "/relative/path"
        });
        let directives = SparqlContextDirectives::from_context(&ctx);
        assert!(directives.base.is_none());
    }

    // -------------------------------------------------------------------------
    // History queries rejected (review fix High #2)
    // -------------------------------------------------------------------------

    #[test]
    fn jsonld_history_query_with_to_field_rejected() {
        let sq = MultiQuerySubquery {
            language: SubqueryLanguage::JsonLd,
            query: json!({
                "from": "ledgerA@t:1",
                "to":   "ledgerA@t:latest",
                "select": {"?s": ["*"]},
                "where": []
            }),
            opts: None,
        };
        let req = envelope_with(&[("a", sq)], None);
        let err = validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap_err();
        match err {
            MultiQueryValidationError::HistoryQueryInEnvelope { ref alias } => {
                assert_eq!(alias, "a");
            }
            other => panic!("expected HistoryQueryInEnvelope, got {other:?}"),
        }
    }

    #[test]
    fn sparql_history_range_query_rejected() {
        let sq = sparql("SELECT ?x FROM <ledgerA@t:1> TO <ledgerA@t:latest> WHERE { ?x ?p ?o }");
        let req = envelope_with(&[("a", sq)], None);
        let err = validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap_err();
        assert!(matches!(
            err,
            MultiQueryValidationError::HistoryQueryInEnvelope { .. }
        ));
    }

    // -------------------------------------------------------------------------
    // Envelope-level max-fuel rejected (review fix Medium #1)
    // -------------------------------------------------------------------------

    #[test]
    fn rejects_envelope_max_fuel() {
        let mut req = envelope_with(&[("a", jsonld("ledgerA"))], None);
        req.opts = Some(json!({ "max-fuel": 1000 }));
        let err = validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap_err();
        assert!(matches!(
            err,
            MultiQueryValidationError::EnvelopeFuelBudgetUnsupported
        ));
    }

    #[test]
    fn rejects_envelope_max_fuel_snake_case() {
        let mut req = envelope_with(&[("a", jsonld("ledgerA"))], None);
        req.opts = Some(json!({ "max_fuel": 1000 }));
        let err = validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap_err();
        assert!(matches!(
            err,
            MultiQueryValidationError::EnvelopeFuelBudgetUnsupported
        ));
    }

    #[test]
    fn rejects_envelope_max_fuel_camel_case() {
        let mut req = envelope_with(&[("a", jsonld("ledgerA"))], None);
        req.opts = Some(json!({ "maxFuel": 1000 }));
        let err = validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap_err();
        assert!(matches!(
            err,
            MultiQueryValidationError::EnvelopeFuelBudgetUnsupported
        ));
    }

    #[test]
    fn per_subquery_max_fuel_still_allowed() {
        let mut sq = jsonld("ledgerA");
        sq.opts = Some(json!({ "max-fuel": 1000 }));
        let req = envelope_with(&[("a", sq)], None);
        validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap();
    }

    // -------------------------------------------------------------------------
    // maxConcurrency: 0 rejected (review fix Medium #2)
    // -------------------------------------------------------------------------

    #[test]
    fn rejects_max_concurrency_zero() {
        let mut req = envelope_with(&[("a", jsonld("ledgerA"))], None);
        req.opts = Some(json!({ "maxConcurrency": 0 }));
        let err = validate_envelope(&req, &MultiQueryBounds::DEFAULT).unwrap_err();
        assert!(matches!(err, MultiQueryValidationError::MaxConcurrencyZero));
    }
}
