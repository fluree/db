//! Parallel dispatcher for multi-query envelopes.
//!
//! Schedules each alias's sub-query as its own tokio task, bounded by a
//! semaphore (concurrency cap) and an envelope-wide wall-clock deadline.
//! When the deadline fires, in-flight tasks are aborted and marked as
//! `Timeout` in the per-alias outcomes — they don't bubble up as an
//! envelope-level error.
//!
//! Two layers of timeout:
//!
//! - **Envelope deadline** — bounded by the configured limit plus
//!   optional `opts.timeoutMs` clamped to that limit.
//! - **Per-sub-query effective timeout** — `min(opts.timeoutMs, remaining)`
//!   where `remaining` is the envelope's time budget at the moment the
//!   sub-query's semaphore permit is acquired. A sub-query that waited
//!   30 s in the permit queue on a 60 s envelope gets ≤30 s of execution
//!   regardless of what its own `opts.timeoutMs` says.
//!
//! Each task assembles the merged `@context` / `opts` and calls into the
//! language-specific helpers
//! ([`run_jsonld_subquery`], [`run_sparql_subquery`] in
//! [`crate::query::multi::run`]). The connection-level ledger cache means
//! parallel sub-queries against the same ledger share a snapshot load.
//!
//! # Public entry point
//!
//! Most callers use the builder:
//!
//! ```ignore
//! let fluree: Arc<Fluree> = Arc::new(FlureeBuilder::memory().build_memory());
//! let response = fluree.multi_query()
//!     .envelope(envelope)
//!     .format(FormatterConfig::typed_json().with_normalize_arrays())
//!     .execute()
//!     .await?;
//! ```
//!
//! `.format(...)` is optional. Without it, JSON-LD aliases format as
//! JSON-LD and SPARQL aliases as SPARQL Results JSON. When set, the
//! format reaches each alias according to its shape:
//!
//! - `TypedJson`, `SparqlJson`, `AgentJson` — applied to **every** alias
//!   (these are cross-language shapes by design).
//! - `JsonLd` — applied to JSON-LD aliases; SPARQL aliases keep their
//!   SPARQL Results JSON default. This is what makes the CLI's
//!   `--normalize-arrays` (a JsonLd + normalize_arrays config) compose
//!   cleanly with mixed-language envelopes.
//! - `Tsv` / `Csv` / `SparqlXml` / `RdfXml` — rejected at `.execute()`
//!   with [`MultiQueryError::UnsupportedFormat`]: the envelope's `results`
//!   map can only carry JSON values.
//!
//! See [`MultiQueryBuilder::format`] for the full table.
//!
//! Downstream consumers (HTTP servers, custom dispatchers) can also
//! call [`run_envelope`] directly if they want to skip the builder.

use fluree_db_core::clock::Instant;
use std::sync::Arc;
#[cfg(not(target_arch = "wasm32"))]
use std::time::Duration;

use serde_json::Value as JsonValue;
// Used only by the native parallel dispatcher; the wasm32 twin runs
// sequentially without spawn or deadline machinery.
#[cfg(not(target_arch = "wasm32"))]
use tokio::sync::Semaphore;
#[cfg(not(target_arch = "wasm32"))]
use tokio::task::JoinSet;
#[cfg(not(target_arch = "wasm32"))]
use tracing::Instrument;

use super::response::{assemble_response, AssembledEnvelope, ResponseAssemblyError};
use super::run::{run_jsonld_subquery_json, run_sparql_subquery_json, SubqueryJson};
use super::snapshot::resolve_envelope_snapshot;
use crate::format::{ByteLimit, FormatError, FormatterConfig, JsonParts, OutputFormat};
use crate::query::multi::{
    effective_jsonld_body, merged_context, merged_opts, sparql_subquery_text, validate_envelope,
    MultiQueryBounds, MultiQueryRequest, MultiQueryResponse, MultiQueryStatus, MultiQuerySubquery,
    MultiQueryValidationError, SubqueryLanguage,
};
use crate::{
    ApiError, Fluree, GovernanceOptions, QueryExecutionOptions, TrackingOptions, TrackingTally,
};

// =============================================================================
// Public error type
// =============================================================================

/// Envelope-level failure surfaced by [`MultiQueryBuilder::execute`].
///
/// Per-alias failures (one sub-query errored or timed out) land inside
/// [`MultiQueryResponse::errors`] and do not surface here — the envelope
/// is still considered a success in that case (HTTP 200 from the server
/// handler).
#[derive(Debug, thiserror::Error)]
pub enum MultiQueryError {
    /// The envelope itself was malformed or violated server bounds.
    /// Maps to a 4xx HTTP response when surfaced over HTTP.
    #[error(transparent)]
    Validation(#[from] MultiQueryValidationError),
    /// Envelope-entry snapshot resolution failed. Maps to a 5xx HTTP
    /// response when surfaced over HTTP.
    #[error(transparent)]
    Snapshot(#[from] ApiError),
    /// The response passed its size limit. Maps to a 400 HTTP response
    /// (`err:db/ResponseTooLarge`) when surfaced over HTTP, as a single
    /// answer past the response-size limit does.
    #[error(transparent)]
    ResponseAssembly(#[from] ResponseAssemblyError),
    /// Programmer error — `.envelope(…)` was not called on the builder
    /// before `.execute()`.
    #[error("multi-query envelope was not provided before execute()")]
    EnvelopeRequired,
    /// The supplied [`FormatterConfig`] produces a non-JSON output
    /// (TSV / CSV / SPARQL XML / RDF XML). A multi-query envelope
    /// embeds each alias's result inside a JSON response object, so
    /// only JSON-producing formats are valid here.
    #[error(
        "format {format:?} produces non-JSON output and cannot be used inside a multi-query envelope; \
         supported formats: JsonLd, SparqlJson, TypedJson, AgentJson"
    )]
    UnsupportedFormat { format: OutputFormat },
}

/// Whether a [`FormatterConfig`] produces JSON output that can be embedded
/// inside the multi-query envelope's `results` map.
///
/// JSON-producing formats (`JsonLd`, `SparqlJson`, `TypedJson`, `AgentJson`)
/// are accepted; anything that produces a bytes-/string-shaped payload
/// (`Tsv`, `Csv`, `SparqlXml`, `RdfXml`) is rejected — those need a
/// designed per-alias binary response story that doesn't exist in v1.
fn is_json_output_format(format: OutputFormat) -> bool {
    matches!(
        format,
        OutputFormat::JsonLd
            | OutputFormat::SparqlJson
            | OutputFormat::TypedJson
            | OutputFormat::AgentJson
    )
}

// =============================================================================
// Outcome types (used by both the dispatcher and the response assembler)
// =============================================================================

/// Per-alias outcome assembled by the dispatcher and consumed by
/// [`super::response::assemble_response`].
///
/// Crate-internal — callers reach the per-alias outcomes via the
/// [`MultiQueryResponse`] returned by the builder; the raw outcome
/// representation is an implementation detail of the dispatch path.
#[derive(Debug)]
pub(crate) struct AliasOutcome {
    pub alias: String,
    pub kind: AliasOutcomeKind,
}

/// Discriminator for a per-alias result.
#[derive(Debug)]
pub(crate) enum AliasOutcomeKind {
    Success {
        /// The result's JSON text, as its formatter wrote it.
        text: String,
        /// Boxed: a tally is several optional maps and lists, far larger than
        /// the other variants.
        tally: Option<Box<TrackingTally>>,
    },
    Error {
        code: String,
        message: String,
    },
    /// Only the native dispatcher constructs this — the wasm32 twin runs
    /// without deadline enforcement (no monotonic-timer machinery there) —
    /// but response assembly consumes it on every target.
    #[cfg_attr(target_arch = "wasm32", allow(dead_code))]
    Timeout {
        /// Effective timeout that fired, in milliseconds. May be the
        /// envelope wall deadline or the sub-query's own
        /// `opts.timeoutMs` — whichever was tighter when the permit
        /// was acquired.
        effective_timeout_ms: u64,
    },
}

// =============================================================================
// Dispatch config (resolved bounds for one envelope)
// =============================================================================

/// Resolved bounds for an envelope: configured limits combined with any
/// envelope-level opts overrides (already clamped to the configured
/// limits at validation time).
///
/// Crate-internal — callers configure bounds via
/// [`MultiQueryBuilder::bounds`]; this struct is the resolved form the
/// dispatcher uses internally.
#[derive(Debug, Clone, Copy)]
pub(crate) struct DispatchConfig {
    pub max_concurrency: usize,
    pub envelope_timeout_ms: u64,
    /// The envelope's response-size limit: the tighter of
    /// [`MultiQueryBounds::max_response_size_bytes`] and the execution
    /// options' response-size limit. Each sub-query's result is held to it
    /// as it is written (a result past it alone is reported in `errors` as
    /// `response_too_large`); the results held so far are held to it as each
    /// sub-query completes; the response is held to it as it is written.
    pub limit: ByteLimit,
}

impl DispatchConfig {
    pub(crate) fn from_envelope(
        envelope: &MultiQueryRequest,
        bounds: &MultiQueryBounds,
        execution: &QueryExecutionOptions,
    ) -> Self {
        let opts = envelope.opts.as_ref().and_then(JsonValue::as_object);

        let max_concurrency = opts
            .and_then(|o| o.get("maxConcurrency"))
            .and_then(JsonValue::as_u64)
            .map(|v| (v as usize).min(bounds.max_concurrency))
            .unwrap_or(bounds.max_concurrency);

        let envelope_timeout_ms = opts
            .and_then(|o| o.get("timeoutMs"))
            .and_then(JsonValue::as_u64)
            .map(|v| v.min(bounds.max_envelope_timeout_ms))
            .unwrap_or(bounds.max_envelope_timeout_ms);

        // A single alias may take the whole budget, but no more.
        let limit = ByteLimit::new(bounds.response_size_limit()).min(execution.byte_limit());

        Self {
            max_concurrency,
            envelope_timeout_ms,
            limit,
        }
    }
}

// =============================================================================
// Builder (public DX entry point)
// =============================================================================

/// Builder for a multi-query envelope execution, started via
/// [`Fluree::multi_query`].
///
/// # Example
///
/// ```ignore
/// let fluree: Arc<Fluree> = Arc::new(FlureeBuilder::memory().build_memory());
/// let envelope: MultiQueryRequest = serde_json::from_value(body)?;
/// let response = fluree.multi_query()
///     .envelope(envelope)
///     .bounds(MultiQueryBounds::DEFAULT)
///     .execute()
///     .await?;
/// ```
#[must_use = "MultiQueryBuilder is inert until .execute() is awaited"]
pub struct MultiQueryBuilder {
    fluree: Arc<Fluree>,
    envelope: Option<MultiQueryRequest>,
    bounds: MultiQueryBounds,
    format: Option<FormatterConfig>,
    execution: QueryExecutionOptions,
}

impl MultiQueryBuilder {
    pub(crate) fn new(fluree: Arc<Fluree>) -> Self {
        Self {
            fluree,
            envelope: None,
            bounds: MultiQueryBounds::DEFAULT,
            format: None,
            execution: QueryExecutionOptions::default(),
        }
    }

    /// Set the envelope to execute. Required before [`Self::execute`].
    pub fn envelope(mut self, envelope: MultiQueryRequest) -> Self {
        self.envelope = Some(envelope);
        self
    }

    /// Override the configured limits (max sub-queries, max distinct
    /// ledgers, response size cap, etc.). Defaults to
    /// [`MultiQueryBounds::DEFAULT`].
    pub fn bounds(mut self, bounds: MultiQueryBounds) -> Self {
        self.bounds = bounds;
        self
    }

    /// Apply this [`FormatterConfig`] as the envelope-wide default
    /// output format. Matches the single-query `.format(...)` vocabulary
    /// on [`crate::query::builder::FromQueryBuilder`].
    ///
    /// # How the format reaches each alias
    ///
    /// The envelope's `results` map is always JSON, so only JSON-producing
    /// [`OutputFormat`] values are valid here. Their treatment differs by
    /// design:
    ///
    /// | [`OutputFormat`]     | JSON-LD aliases    | SPARQL aliases                                     |
    /// |----------------------|--------------------|----------------------------------------------------|
    /// | `TypedJson`          | applies            | applies (cross-language typed shape)               |
    /// | `SparqlJson`         | applies            | applies (cross-language SPARQL Results JSON shape) |
    /// | `AgentJson`          | applies            | applies (cross-language agent envelope)            |
    /// | `JsonLd`             | applies            | **skipped** — SPARQL Results JSON default kept     |
    /// | `Tsv` / `Csv` / `SparqlXml` / `RdfXml` | rejected at [`Self::execute`] with [`MultiQueryError::UnsupportedFormat`] | rejected |
    ///
    /// `JsonLd` is treated as a JSON-LD-language shape: applying it to a
    /// SPARQL `SELECT` alias would silently swap out SPARQL Results JSON
    /// for the JSON-LD shape, which is rarely what the caller wants.
    /// This is also why the CLI's `--normalize-arrays` (which builds a
    /// `JsonLd` + `normalize_arrays` config) only affects JSON-LD aliases
    /// without rejecting mixed-language envelopes.
    ///
    /// Without a call, defaults stay as today: JSON-LD aliases format
    /// as JSON-LD, SPARQL aliases format as SPARQL Results JSON.
    pub fn format(mut self, config: FormatterConfig) -> Self {
        self.format = Some(config);
        self
    }

    /// Set execution controls applied to every sub-query in the envelope.
    pub fn execution_options(mut self, options: QueryExecutionOptions) -> Self {
        self.execution = options;
        self
    }

    /// Execute the envelope and return the assembled response.
    ///
    /// Validates → resolves the snapshot → dispatches sub-queries in
    /// parallel → assembles per-alias results. Per-alias failures land
    /// inside [`MultiQueryResponse::errors`]; only envelope-level
    /// failures (validation, snapshot resolution, size cap) surface as
    /// `Err(MultiQueryError)`.
    ///
    /// Each result is written as JSON text under the envelope's size limit
    /// and parsed into its value once the envelope is known to fit; see
    /// [`Self::execute_json`] for the response as text.
    pub async fn execute(self) -> Result<MultiQueryResponse, MultiQueryError> {
        let (envelope, limit) = self.run().await?;
        Ok(envelope.into_response(limit)?)
    }

    /// [`Self::execute`], with the response written as the JSON text
    /// `serde_json` writes for [`MultiQueryResponse`], in pieces so no
    /// sub-query's result is copied or serialized again. The text is held to
    /// the envelope's size limit as it is written.
    pub async fn execute_json(self) -> Result<MultiQueryJson, MultiQueryError> {
        let (envelope, limit) = self.run().await?;
        let status = envelope.status();
        let body = envelope.into_parts(limit)?;
        Ok(MultiQueryJson { status, body })
    }

    async fn run(self) -> Result<(AssembledEnvelope, ByteLimit), MultiQueryError> {
        let envelope = self.envelope.ok_or(MultiQueryError::EnvelopeRequired)?;
        if let Some(cfg) = self.format.as_ref() {
            if !is_json_output_format(cfg.format) {
                return Err(MultiQueryError::UnsupportedFormat { format: cfg.format });
            }
        }
        run_envelope(
            self.fluree,
            envelope,
            &self.bounds,
            self.format,
            self.execution,
        )
        .await
    }
}

/// A multi-query response as JSON text: what
/// [`MultiQueryBuilder::execute_json`] returns.
#[derive(Debug)]
pub struct MultiQueryJson {
    /// The aggregate status the response reports.
    pub status: MultiQueryStatus,
    /// The response: what `serde_json` writes for the
    /// [`MultiQueryResponse`] [`MultiQueryBuilder::execute`] returns.
    pub body: JsonParts,
}

// =============================================================================
// `Fluree::multi_query()` entry method
// =============================================================================

impl Fluree {
    /// Begin a multi-query envelope builder.
    ///
    /// Multi-query bundles N independent JSON-LD and/or SPARQL queries
    /// into one envelope that runs in parallel against a single
    /// resolved snapshot moment. See the
    /// [Multi-query envelope documentation](https://github.com/fluree/db/blob/main/docs/api/multi-query.md)
    /// for the envelope wire format.
    ///
    /// `Fluree` is used through an `Arc` so each sub-query task can
    /// share the connection-level ledger cache safely. Wrap once at
    /// construction:
    ///
    /// ```ignore
    /// let fluree = Arc::new(FlureeBuilder::memory().build_memory());
    /// let response = fluree.multi_query()
    ///     .envelope(envelope)
    ///     .execute()
    ///     .await?;
    /// ```
    pub fn multi_query(self: &Arc<Self>) -> MultiQueryBuilder {
        MultiQueryBuilder::new(Arc::clone(self))
    }
}

// =============================================================================
// Free-standing entry point (skips the builder)
// =============================================================================

/// Run an envelope end-to-end: validate, resolve the snapshot,
/// dispatch, and assemble the response.
///
/// Crate-internal — used by [`MultiQueryBuilder::execute`]. External
/// callers should go through the builder for a stable public API
/// surface; if a use case emerges for skipping the builder, this can
/// be promoted later.
pub(crate) async fn run_envelope(
    fluree: Arc<Fluree>,
    envelope: MultiQueryRequest,
    bounds: &MultiQueryBounds,
    default_format: Option<FormatterConfig>,
    execution: QueryExecutionOptions,
) -> Result<(AssembledEnvelope, ByteLimit), MultiQueryError> {
    // Envelope wall-clock starts here so meta.elapsed_ms reflects the
    // full pipeline the client observes: validation, snapshot
    // resolution, dispatch, and assembly. Validation failure surfaces
    // as `MultiQueryError::Validation` before any response body is
    // built (the handler returns 4xx), so the elapsed reading is only
    // observable when at least validation + snapshot succeed.
    let started = Instant::now();

    // Phase instrumentation (debug!): `mq.*` markers localize where an
    // envelope spends time or stalls (validation, snapshot resolution,
    // dispatch, per-sub-query lifecycle, drain). debug! keeps them zero-cost
    // at the prod info! level while remaining available for diagnosis.
    tracing::debug!(aliases = envelope.queries.len(), "mq.run_envelope.start");

    let distinct_ledgers = validate_envelope(&envelope, bounds)?;
    tracing::debug!(
        distinct_ledgers = distinct_ledgers.len(),
        "mq.validate.ok; resolving snapshot"
    );

    let snapshot =
        resolve_envelope_snapshot(fluree.as_ref(), &distinct_ledgers, envelope.as_of.as_ref())
            .await
            .inspect_err(|e| tracing::warn!(error = %e, "mq.snapshot.err"))
            .map_err(MultiQueryError::Snapshot)?;
    tracing::debug!(
        ledgers = snapshot.ledgers.len(),
        "mq.snapshot.resolved; dispatching"
    );
    // Every sub-query runs as written; the connection path reads each of its
    // dataset members that names no time of its own at the snapshot's `t` for
    // that member's ledger.
    let times = snapshot.ledger_times().map_err(MultiQueryError::Snapshot)?;
    let execution = execution.reading_ledgers_at(Arc::new(times));

    let include_meta = envelope_meta_enabled(envelope.opts.as_ref());
    let config = DispatchConfig::from_envelope(&envelope, bounds, &execution);
    // Each sub-query's result is held to the envelope's limit as it is
    // written.
    let execution = match config.limit.get() {
        Some(limit) => execution.with_max_response_bytes(limit),
        None => execution,
    };
    tracing::debug!(
        max_concurrency = config.max_concurrency,
        envelope_timeout_ms = config.envelope_timeout_ms,
        "mq.dispatch.config"
    );

    let outcomes = dispatch_subqueries(fluree, envelope, config, default_format, execution).await?;
    tracing::debug!(
        outcomes = outcomes.len(),
        "mq.dispatch.complete; assembling"
    );
    let elapsed_ms = started.elapsed().as_millis().min(u64::MAX as u128) as u64;

    let response = assemble_response(outcomes, &snapshot, include_meta, elapsed_ms);
    tracing::debug!("mq.assemble.ok");

    Ok((response, config.limit))
}

/// The bytes of the finished results held, against the envelope's limit.
///
/// Each sub-query counts its result before it gives its concurrency permit
/// back, so no more than the limit is held in finished results, plus the one
/// that passed it: a sub-query that starts after that is not run, and the
/// rest are stopped. The count and the alias whose result passed the limit
/// are kept together, so the envelope's error names that alias whichever
/// task the dispatcher hears from first.
struct HeldResults {
    state: std::sync::Mutex<Held>,
    limit: ByteLimit,
}

#[derive(Default)]
struct Held {
    bytes: usize,
    /// The alias whose result took the total past the limit, and the total.
    crossed: Option<(String, usize)>,
}

/// How a sub-query task ends.
#[cfg(not(target_arch = "wasm32"))]
enum TaskEnd {
    /// It ran to an outcome, and its result (if any) fits the envelope.
    Done(AliasOutcomeKind),
    /// The results held passed the envelope's limit: by its own result, or
    /// before it ran.
    OverLimit,
}

impl HeldResults {
    fn new(limit: ByteLimit) -> Self {
        Self {
            state: std::sync::Mutex::new(Held::default()),
            limit,
        }
    }

    fn held(&self) -> std::sync::MutexGuard<'_, Held> {
        // A panic while holding the lock leaves the count consistent.
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Count `alias`'s finished outcome: `false` once the results held have
    /// passed the limit. The result that takes the total past the limit is
    /// recorded as the one that did.
    fn add(&self, alias: &str, kind: &AliasOutcomeKind) -> bool {
        let AliasOutcomeKind::Success { text, .. } = kind else {
            return self.held().crossed.is_none();
        };
        let mut held = self.held();
        held.bytes = held.bytes.saturating_add(text.len());
        if self.limit.check(held.bytes).is_ok() {
            return true;
        }
        if held.crossed.is_none() {
            held.crossed = Some((alias.to_string(), held.bytes));
        }
        false
    }

    /// Whether the results held have passed the limit.
    #[cfg(not(target_arch = "wasm32"))]
    fn exceeded(&self) -> bool {
        self.held().crossed.is_some()
    }

    /// The envelope's error: the alias whose result passed the limit, and the
    /// total it took the results to.
    fn error(&self) -> ResponseAssemblyError {
        let (alias, actual) = self.held().crossed.clone().unwrap_or_default();
        ResponseAssemblyError::ResponseSizeExceeded {
            alias,
            actual,
            limit: self.limit.get().unwrap_or(usize::MAX),
        }
    }
}

// =============================================================================
// Dispatcher (parallel fan-out)
// =============================================================================

/// Dispatch every sub-query in the envelope in parallel under the
/// configured bounds, returning per-alias outcomes in submission order.
///
/// Crate-internal — exposed via [`run_envelope`] which feeds the
/// outcomes through [`assemble_response`].
#[cfg(not(target_arch = "wasm32"))]
async fn dispatch_subqueries(
    fluree: Arc<Fluree>,
    envelope: MultiQueryRequest,
    config: DispatchConfig,
    default_format: Option<FormatterConfig>,
    execution: QueryExecutionOptions,
) -> Result<Vec<AliasOutcome>, ResponseAssemblyError> {
    let envelope_context = Arc::new(envelope.context.clone());
    let envelope_opts = Arc::new(envelope.opts.clone());
    let envelope_format = Arc::new(default_format);

    let semaphore = Arc::new(Semaphore::new(config.max_concurrency));
    let deadline = Instant::now() + Duration::from_millis(config.envelope_timeout_ms);

    let aliases: Vec<String> = envelope.queries.keys().cloned().collect();
    let mut set: JoinSet<(usize, TaskEnd)> = JoinSet::new();
    let held = Arc::new(HeldResults::new(config.limit));

    for (idx, (alias, sub)) in envelope.queries.into_iter().enumerate() {
        let fluree = Arc::clone(&fluree);
        let envelope_context = Arc::clone(&envelope_context);
        let envelope_opts = Arc::clone(&envelope_opts);
        let envelope_format = Arc::clone(&envelope_format);
        let execution = execution.clone();
        let semaphore = Arc::clone(&semaphore);
        let held = Arc::clone(&held);

        let span = tracing::debug_span!(
            "sub_query",
            alias = alias.as_str(),
            language = match sub.language {
                SubqueryLanguage::JsonLd => "jsonld",
                SubqueryLanguage::Sparql => "sparql",
            },
            effective_timeout_ms = tracing::field::Empty,
            result_status = tracing::field::Empty,
        );

        // Phase instrumentation (debug!): per-sub-query lifecycle — a
        // never-returning sub-query shows spawn + permit.acquired but no done.
        let log_alias = alias.clone();

        set.spawn(
            async move {
                tracing::debug!(alias = %log_alias, "mq.sub.spawn");
                let _permit = match semaphore.acquire_owned().await {
                    Ok(p) => p,
                    Err(_) => {
                        return (
                            idx,
                            TaskEnd::Done(AliasOutcomeKind::Error {
                                code: "internal".into(),
                                message: "dispatcher semaphore closed".into(),
                            }),
                        );
                    }
                };
                tracing::debug!(alias = %log_alias, "mq.sub.permit.acquired");
                if held.exceeded() {
                    return (idx, TaskEnd::OverLimit);
                }

                // Effective timeout = min(opts.timeoutMs, remaining envelope budget),
                // computed at permit acquisition, not envelope entry.
                let remaining = deadline.saturating_duration_since(Instant::now());
                let sub_timeout = sub_query_timeout_ms(&sub, envelope_opts.as_ref().as_ref());
                let effective_ms = sub_timeout
                    .map(|t| t.min(remaining.as_millis() as u64))
                    .unwrap_or(remaining.as_millis() as u64);
                let effective = Duration::from_millis(effective_ms);
                let span = tracing::Span::current();
                span.record("effective_timeout_ms", effective_ms);

                let exec = execute_subquery(
                    fluree.as_ref(),
                    sub,
                    envelope_context.as_ref().as_ref(),
                    envelope_opts.as_ref().as_ref(),
                    envelope_format.as_ref().as_ref(),
                    execution,
                );
                let kind = match tokio::time::timeout(effective, exec).await {
                    Ok(result) => outcome_kind(result),
                    Err(_) => AliasOutcomeKind::Timeout {
                        effective_timeout_ms: effective_ms,
                    },
                };

                let status = match &kind {
                    AliasOutcomeKind::Success { .. } => "ok",
                    AliasOutcomeKind::Error { .. } => "error",
                    AliasOutcomeKind::Timeout { .. } => "timeout",
                };
                span.record("result_status", status);
                tracing::debug!(alias = %log_alias, status, "mq.sub.done");

                // Counted while this sub-query still holds its permit.
                if held.add(&log_alias, &kind) {
                    (idx, TaskEnd::Done(kind))
                } else {
                    (idx, TaskEnd::OverLimit)
                }
            }
            .instrument(span),
        );
    }

    // Drain with a hard envelope-deadline guard. When the deadline
    // fires, any tasks still running get aborted and reported as
    // Timeout.
    let mut results: Vec<Option<AliasOutcomeKind>> = (0..aliases.len()).map(|_| None).collect();
    let deadline_sleep = tokio::time::sleep_until(deadline.into());
    tokio::pin!(deadline_sleep);

    loop {
        tokio::select! {
            biased;
            joined = set.join_next() => {
                match joined {
                    Some(Ok((idx, outcome))) => {
                        if idx < results.len() {
                            match outcome {
                                TaskEnd::Done(kind) => results[idx] = Some(kind),
                                TaskEnd::OverLimit => {
                                    tracing::debug!("mq.drain.size_exceeded");
                                    set.abort_all();
                                    return Err(held.error());
                                }
                            }
                        }
                    }
                    Some(Err(join_err)) => {
                        tracing::error!(error = %join_err, "sub-query task join failed");
                    }
                    None => break,
                }
            }
            () = &mut deadline_sleep => {
                // Phase instrumentation (debug!): distinguishes "deadline
                // never fired" from "fired but aborts couldn't land" — abort
                // cannot interrupt a task parked in a sync block_on section, so
                // the drain below can still hang past the fired deadline.
                tracing::warn!(remaining = set.len(), "mq.drain.deadline_fired");
                set.abort_all();
                while let Some(joined) = set.join_next().await {
                    if let Ok((idx, outcome)) = joined {
                        if idx < results.len() {
                            match outcome {
                                TaskEnd::Done(kind) => results[idx] = Some(kind),
                                TaskEnd::OverLimit => return Err(held.error()),
                            }
                        }
                    }
                }
                tracing::warn!("mq.drain.deadline_drained");
                break;
            }
        }
    }

    // Slots still None either timed out before completion or panicked.
    // Mark with the envelope budget since that's the closest signal.
    Ok(aliases
        .into_iter()
        .enumerate()
        .map(|(idx, alias)| AliasOutcome {
            alias,
            kind: results[idx].take().unwrap_or(AliasOutcomeKind::Timeout {
                effective_timeout_ms: config.envelope_timeout_ms,
            }),
        })
        .collect())
}

/// A finished sub-query's outcome, shared by the native (parallel) and
/// wasm32 (sequential) dispatchers. Its result was written as text under the
/// envelope's limit, so a result too large on its own stopped as soon as it
/// passed the limit and is reported as `response_too_large`.
fn outcome_kind(result: crate::Result<SubqueryJson>) -> AliasOutcomeKind {
    match result {
        Ok(output) => AliasOutcomeKind::Success {
            text: output.text,
            tally: output.tally.map(Box::new),
        },
        Err(api_err) => AliasOutcomeKind::Error {
            code: classify_error(&api_err),
            message: api_err.to_string(),
        },
    }
}

/// wasm32 twin of [`dispatch_subqueries`]: single-threaded and without an
/// ambient tokio runtime — `JoinSet::spawn` would panic and
/// `tokio::time::{timeout, sleep_until}` abort at their first
/// `std::time::Instant` read. Sub-queries run sequentially with no deadline
/// enforcement; cancelling a runaway envelope on wasm is the embedder's job
/// (dropping the future from the browser side).
#[cfg(target_arch = "wasm32")]
async fn dispatch_subqueries(
    fluree: Arc<Fluree>,
    envelope: MultiQueryRequest,
    config: DispatchConfig,
    default_format: Option<FormatterConfig>,
    execution: QueryExecutionOptions,
) -> Result<Vec<AliasOutcome>, ResponseAssemblyError> {
    let envelope_context = envelope.context.clone();
    let envelope_opts = envelope.opts.clone();

    let held = HeldResults::new(config.limit);
    let mut outcomes = Vec::with_capacity(envelope.queries.len());
    for (alias, sub) in envelope.queries {
        tracing::debug!(alias = %alias, "mq.sub.sequential");
        let kind = outcome_kind(
            execute_subquery(
                fluree.as_ref(),
                sub,
                envelope_context.as_ref(),
                envelope_opts.as_ref(),
                default_format.as_ref(),
                execution.clone(),
            )
            .await,
        );
        if !held.add(&alias, &kind) {
            return Err(held.error());
        }
        outcomes.push(AliasOutcome { alias, kind });
    }
    Ok(outcomes)
}

/// Build the sub-query body (merged @context/opts), then dispatch to the language-specific helper and return
/// the raw output. Errors propagate as `ApiError` which the dispatcher
/// wraps into `AliasOutcomeKind::Error`.
///
/// Identity / policy-class injection happens **outside** this layer —
/// the caller (HTTP handler, custom dispatcher, downstream app) is
/// responsible for setting `opts.identity` / `opts.policy-class` on
/// each sub-query body or on the envelope opts before dispatch. This
/// keeps the dispatcher free of any authn/authz logic.
async fn execute_subquery(
    fluree: &Fluree,
    sub: MultiQuerySubquery,
    envelope_context: Option<&JsonValue>,
    envelope_opts: Option<&JsonValue>,
    envelope_format: Option<&FormatterConfig>,
    execution: QueryExecutionOptions,
) -> crate::Result<SubqueryJson> {
    // Three-layer opts merge with body opts winning. The body layer is
    // pulled out **before** any merge so callers that pre-injected
    // identity / policy-class into the body (e.g. the server handler
    // after running its impersonation gate) keep their decision —
    // overwriting the body opts with `envelope ⊕ sub.opts` would let a
    // user-supplied envelope `meta: true` clobber a server-forced
    // bearer identity. Precedence (most specific wins):
    //
    //   sub.query["opts"]   ← body (server may pre-inject here); for a
    //                         SPARQL alias, its `# PRAGMA` options
    //   sub.opts            ← per-sub-query override
    //   envelope.opts       ← envelope defaults
    //
    // A JSON-LD body runs as `effective_jsonld_body` builds it, the body
    // validation read its dataset from.
    match sub.language {
        SubqueryLanguage::JsonLd => {
            let inner_ctx = sub
                .query
                .get("@context")
                .or_else(|| sub.query.get("context"))
                .cloned();
            let merged_ctx = merged_context(envelope_context, inner_ctx.as_ref());

            let mut query_body = effective_jsonld_body(envelope_opts, sub.opts.as_ref(), sub.query);
            if let Some(obj) = query_body.as_object_mut() {
                if let Some(ctx) = merged_ctx {
                    obj.insert("@context".to_string(), ctx);
                } else {
                    // Explicit reset via sub-query @context: null — strip
                    // any inherited or original entry so downstream parser
                    // sees no context.
                    obj.remove("@context");
                    obj.remove("context");
                }
            }

            run_jsonld_subquery_json(fluree, &query_body, envelope_format.cloned(), execution).await
        }
        SubqueryLanguage::Sparql => {
            let sparql = sub.query.as_str().unwrap_or_default();
            let body_opts = super::sparql_pragma_opts(sparql).map_err(ApiError::invalid_query)?;
            let envelope_with_sub = merged_opts(envelope_opts, sub.opts.as_ref());
            let mut merged_opts_val = merged_opts(envelope_with_sub.as_ref(), body_opts.as_ref());
            super::hold_pragma_tracking(&mut merged_opts_val, envelope_with_sub.as_ref());
            let tracking_opts = TrackingOptions::from_opts_value(merged_opts_val.as_ref());
            let tracking_enabled = tracking_opts.track_time
                || tracking_opts.track_fuel
                || tracking_opts.track_policy
                || tracking_opts.max_fuel.is_some();

            // SPARQL has no inner JSON-LD context — directives come
            // from the envelope context only. Validation reads this
            // sub-query's dataset from the same text.
            let text = sparql_subquery_text(sparql, envelope_context);

            let tracking = if tracking_enabled {
                Some(tracking_opts)
            } else {
                None
            };
            // Envelope formats fall into two classes for SPARQL aliases:
            //
            // - **Cross-language shapes** (`TypedJson`, `SparqlJson`,
            //   `AgentJson`): the caller consciously picked a unified
            //   output shape. Apply it to SPARQL aliases too.
            // - **JSON-LD shape** (`JsonLd`, with or without
            //   `normalize_arrays`): would coerce SELECT results out of
            //   SPARQL Results JSON for no clear gain — and silently
            //   change the SPARQL alias's wire shape away from the
            //   per-language default the caller expects. Skip it; the
            //   SPARQL builder's default (SPARQL Results JSON) takes
            //   over.
            //
            // This keeps `--normalize-arrays` (which on the CLI maps to
            // `FormatterConfig::jsonld().with_normalize_arrays()`)
            // applying ONLY to JSON-LD aliases, matching the CLI's
            // documented "normalize-arrays applies to JSON-LD aliases"
            // semantics without rejecting mixed envelopes.
            let sparql_format = envelope_format
                .filter(|cfg| !matches!(cfg.format, OutputFormat::JsonLd))
                .cloned();

            // Policy enforcement for SPARQL aliases. Identity / policy-class /
            // inline policy reach execution through the merged envelope/sub/
            // pragma opts assembled above. Parse them into `GovernanceOptions` and thread them
            // down; `run_sparql_subquery` only diverts to the policy path when
            // an actual policy input is present. The identity here is whatever
            // the caller (HTTP handler) resolved through its impersonation gate
            // — this layer stays authn/authz-agnostic, mirroring JSON-LD.
            let mut policy_opts = match &merged_opts_val {
                Some(opts) => GovernanceOptions::from_json(&serde_json::json!({ "opts": opts }))
                    .map_err(|e| ApiError::query(format!("invalid sub-query opts: {e}")))?,
                None => GovernanceOptions::default(),
            };
            // The verified identity for `f:overrideControl` never comes from
            // the envelope; it rides the execution options from the auth layer.
            policy_opts.server_identity = execution.server_identity.clone();
            run_sparql_subquery_json(
                fluree,
                &text,
                Some(policy_opts),
                tracking,
                sparql_format,
                execution,
            )
            .await
        }
    }
}

/// Select the per-sub-query timeout the dispatcher should enforce.
///
/// Precedence matches the opts-merge rule the dispatcher applies in
/// [`execute_subquery`]: `sub.query["opts"]` (body) wins over
/// `sub.opts`, which wins over `envelope.opts`. Without the body
/// check this helper would diverge from the merge — body-level
/// `opts.timeoutMs` would show up in the merged opts but never reach
/// `tokio::time::timeout`.
#[cfg(not(target_arch = "wasm32"))]
fn sub_query_timeout_ms(
    sub: &MultiQuerySubquery,
    envelope_opts: Option<&JsonValue>,
) -> Option<u64> {
    if let Some(t) = sub
        .query
        .as_object()
        .and_then(|o| o.get("opts"))
        .and_then(JsonValue::as_object)
        .and_then(|o| o.get("timeoutMs"))
        .and_then(JsonValue::as_u64)
    {
        return Some(t);
    }
    if let Some(t) = sub
        .opts
        .as_ref()
        .and_then(JsonValue::as_object)
        .and_then(|o| o.get("timeoutMs"))
        .and_then(JsonValue::as_u64)
    {
        return Some(t);
    }
    envelope_opts
        .and_then(JsonValue::as_object)
        .and_then(|o| o.get("timeoutMs"))
        .and_then(JsonValue::as_u64)
}

fn classify_error(err: &ApiError) -> String {
    // Coarse classification — finer categorisation can come later if
    // the response shape requires it.
    match err {
        ApiError::Format(FormatError::ResponseTooLarge { .. }) => "response_too_large".into(),
        _ => "api_error".into(),
    }
}

fn envelope_meta_enabled(opts: Option<&JsonValue>) -> bool {
    let Some(opts) = opts.and_then(JsonValue::as_object) else {
        return false;
    };
    if let Some(meta) = opts.get("meta") {
        match meta {
            JsonValue::Bool(true) => return true,
            JsonValue::Object(o) if !o.is_empty() => return true,
            _ => {}
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::multi::{MultiQueryBounds, SubqueryLanguage};
    use serde_json::json;

    fn envelope_with_opts(opts: JsonValue, count: usize) -> MultiQueryRequest {
        let mut queries = indexmap::IndexMap::new();
        for i in 0..count {
            queries.insert(
                format!("q{i}"),
                MultiQuerySubquery {
                    language: SubqueryLanguage::JsonLd,
                    query: json!({ "from": "ledgerA", "select": {"?s": ["*"]}, "where": [] }),
                    opts: None,
                },
            );
        }
        MultiQueryRequest {
            context: None,
            as_of: None,
            opts: Some(opts),
            queries,
        }
    }

    #[test]
    fn dispatch_config_uses_envelope_opts_when_below_limit() {
        let env = envelope_with_opts(json!({ "maxConcurrency": 4, "timeoutMs": 5000 }), 1);
        let bounds = MultiQueryBounds::DEFAULT;
        let cfg = DispatchConfig::from_envelope(&env, &bounds, &QueryExecutionOptions::default());
        assert_eq!(cfg.max_concurrency, 4);
        assert_eq!(cfg.envelope_timeout_ms, 5000);
    }

    #[test]
    fn dispatch_config_clamps_to_limits() {
        let env = envelope_with_opts(json!({ "maxConcurrency": 9999, "timeoutMs": 9_999_999 }), 1);
        let bounds = MultiQueryBounds {
            max_concurrency: 8,
            max_envelope_timeout_ms: 30_000,
            ..MultiQueryBounds::DEFAULT
        };
        let cfg = DispatchConfig::from_envelope(&env, &bounds, &QueryExecutionOptions::default());
        assert_eq!(cfg.max_concurrency, 8);
        assert_eq!(cfg.envelope_timeout_ms, 30_000);
    }

    #[test]
    fn dispatch_config_falls_back_to_bounds_when_no_opts() {
        let env = MultiQueryRequest {
            context: None,
            as_of: None,
            opts: None,
            queries: indexmap::IndexMap::new(),
        };
        let bounds = MultiQueryBounds::DEFAULT;
        let cfg = DispatchConfig::from_envelope(&env, &bounds, &QueryExecutionOptions::default());
        assert_eq!(cfg.max_concurrency, bounds.max_concurrency);
        assert_eq!(cfg.envelope_timeout_ms, bounds.max_envelope_timeout_ms);
    }

    #[test]
    fn sub_query_timeout_prefers_subquery_opts() {
        let sub = MultiQuerySubquery {
            language: SubqueryLanguage::JsonLd,
            query: json!({}),
            opts: Some(json!({ "timeoutMs": 1234 })),
        };
        let env_opts = json!({ "timeoutMs": 9999 });
        let t = sub_query_timeout_ms(&sub, Some(&env_opts));
        assert_eq!(t, Some(1234));
    }

    #[test]
    fn sub_query_timeout_falls_back_to_envelope() {
        let sub = MultiQuerySubquery {
            language: SubqueryLanguage::JsonLd,
            query: json!({}),
            opts: None,
        };
        let env_opts = json!({ "timeoutMs": 5000 });
        let t = sub_query_timeout_ms(&sub, Some(&env_opts));
        assert_eq!(t, Some(5000));
    }

    /// Finished results count against the envelope's limit as each finishes,
    /// and the envelope's error names the alias whose result passed it, not
    /// one that came after: a sub-query skipped because the limit had been
    /// passed, or one counted later, which the dispatcher may hear from
    /// first.
    #[test]
    fn held_results_name_the_alias_that_passed_the_limit() {
        let done = |len: usize| AliasOutcomeKind::Success {
            text: "x".repeat(len),
            tally: None,
        };
        let held = HeldResults::new(ByteLimit::new(Some(100)));
        assert!(held.add("a", &done(60)));
        assert!(held.add("b", &done(40)), "exactly the limit fits");
        assert!(!held.exceeded());
        let failed = AliasOutcomeKind::Error {
            code: "api_error".into(),
            message: "y".repeat(1_000),
        };
        assert!(held.add("e", &failed), "an error holds no result");
        assert!(!held.add("c", &done(1)), "c passes the limit");
        assert!(held.exceeded(), "a sub-query starting now is not run");
        // Another result counted after c, before the dispatcher hears of c.
        assert!(!held.add("d", &done(5)));
        let ResponseAssemblyError::ResponseSizeExceeded {
            alias,
            actual,
            limit,
        } = held.error()
        else {
            panic!("a size error");
        };
        assert_eq!((alias.as_str(), actual, limit), ("c", 101, 100));

        let unlimited = HeldResults::new(ByteLimit::NONE);
        assert!(unlimited.add("a", &done(1_000)));
        assert!(!unlimited.exceeded());
    }

    #[test]
    fn sub_query_timeout_returns_none_when_neither_set() {
        let sub = MultiQuerySubquery {
            language: SubqueryLanguage::JsonLd,
            query: json!({}),
            opts: None,
        };
        let t = sub_query_timeout_ms(&sub, None);
        assert!(t.is_none());
    }

    #[test]
    fn sub_query_timeout_body_opts_win_over_sub_opts_and_envelope() {
        // Regression: the merged opts give body precedence (sub.query["opts"]
        // > sub.opts > envelope.opts), so the dispatcher's effective timeout
        // must look at the body first. Previously sub_query_timeout_ms only
        // checked sub.opts and envelope, so a body-level opts.timeoutMs
        // showed up in the merged opts but didn't actually shorten the
        // tokio::time::timeout.
        let sub = MultiQuerySubquery {
            language: SubqueryLanguage::JsonLd,
            query: json!({ "from": "x", "opts": { "timeoutMs": 250 } }),
            opts: Some(json!({ "timeoutMs": 5_000 })),
        };
        let env_opts = json!({ "timeoutMs": 60_000 });
        let t = sub_query_timeout_ms(&sub, Some(&env_opts));
        assert_eq!(t, Some(250), "body opts.timeoutMs must take precedence");
    }

    #[test]
    fn sub_query_timeout_falls_through_to_sub_opts_when_no_body_opt() {
        // No body-level timeout — sub.opts wins, envelope is the last
        // resort. Confirms the chain still works for the existing case.
        let sub = MultiQuerySubquery {
            language: SubqueryLanguage::JsonLd,
            query: json!({ "from": "x", "opts": { "meta": true } }),
            opts: Some(json!({ "timeoutMs": 1_234 })),
        };
        let env_opts = json!({ "timeoutMs": 9_999 });
        let t = sub_query_timeout_ms(&sub, Some(&env_opts));
        assert_eq!(t, Some(1_234));
    }

    // -------------------------------------------------------------------------
    // Merge-order regression: envelope ⊕ sub.opts ⊕ body opts, body wins.
    //
    // Server pre-injects authoritative bits (e.g. forced bearer identity
    // from the impersonation gate) into `sub.query["opts"]`. The
    // dispatcher MUST give those body-level opts precedence over
    // envelope.opts and sub.opts — otherwise a user-supplied envelope
    // `meta: true` or `timeoutMs: N` can silently clobber the forced
    // identity.
    // -------------------------------------------------------------------------

    /// The `opts` a JSON-LD sub-query runs with, from the function
    /// `execute_subquery` builds its body with, so these tests assert what
    /// ends up in `sub.query["opts"]` without executing a query.
    fn compute_final_opts(
        envelope_opts: Option<&JsonValue>,
        sub: &MultiQuerySubquery,
    ) -> Option<JsonValue> {
        effective_jsonld_body(envelope_opts, sub.opts.as_ref(), sub.query.clone())
            .get("opts")
            .cloned()
    }

    #[test]
    fn merge_body_opts_win_over_envelope_opts_on_key_conflict() {
        // Server pre-injects `opts.identity = "bearer:DID"` into the
        // body. Envelope opts has `meta: true`. After merge:
        // - meta survives (envelope-only key)
        // - identity stays as the body's value (NOT clobbered by an
        //   envelope value if the user tried to spoof)
        let envelope = json!({ "meta": true, "identity": "user:spoofed" });
        let sub = MultiQuerySubquery {
            language: SubqueryLanguage::JsonLd,
            query: json!({ "from": "x", "opts": { "identity": "bearer:DID" } }),
            opts: None,
        };
        let final_opts = compute_final_opts(Some(&envelope), &sub).unwrap();
        assert_eq!(final_opts["meta"], true, "envelope meta survives");
        assert_eq!(
            final_opts["identity"], "bearer:DID",
            "body identity must win over envelope identity"
        );
    }

    #[test]
    fn merge_body_opts_win_over_sub_opts_on_key_conflict() {
        // Same precedence applies between sub.opts and body opts: a
        // server-injected identity in the body wins over a per-sub-query
        // override.
        let sub = MultiQuerySubquery {
            language: SubqueryLanguage::JsonLd,
            query: json!({ "from": "x", "opts": { "identity": "bearer:DID" } }),
            opts: Some(json!({ "identity": "sub:spoofed", "timeoutMs": 5000 })),
        };
        let final_opts = compute_final_opts(None, &sub).unwrap();
        assert_eq!(
            final_opts["identity"], "bearer:DID",
            "body identity must win over sub.opts identity"
        );
        assert_eq!(
            final_opts["timeoutMs"], 5000,
            "sub.opts timeoutMs (no conflict) survives"
        );
    }

    #[test]
    fn merge_envelope_opts_lift_to_body_when_no_conflict() {
        // Envelope opts that don't conflict with anything in body
        // should still reach the body, so existing behaviour (envelope
        // defaults apply to every sub-query) is preserved.
        let envelope = json!({ "meta": true });
        let sub = MultiQuerySubquery {
            language: SubqueryLanguage::JsonLd,
            query: json!({ "from": "x" }), // no body opts
            opts: None,
        };
        let final_opts = compute_final_opts(Some(&envelope), &sub).unwrap();
        assert_eq!(final_opts["meta"], true);
    }

    #[test]
    fn merge_sub_opts_win_over_envelope_opts() {
        let envelope = json!({ "timeoutMs": 60_000 });
        let sub = MultiQuerySubquery {
            language: SubqueryLanguage::JsonLd,
            query: json!({ "from": "x" }),
            opts: Some(json!({ "timeoutMs": 1000 })),
        };
        let final_opts = compute_final_opts(Some(&envelope), &sub).unwrap();
        assert_eq!(final_opts["timeoutMs"], 1000);
    }
}
