//! Query endpoints: /fluree/query, /fluree/explain, /:ledger/query
//!
//! Supports both JSON-LD and SPARQL query content types:
//! - `application/json`: JSON-LD query format (JSON body with "from" field)
//! - `application/sparql-query`: SPARQL query syntax (raw SPARQL string in body)
//!
//! For SPARQL UPDATE operations, use the update endpoints instead.

use crate::config::ServerRole;
use crate::error::{Result, ServerError};
use crate::extract::{
    negotiate_graph_format, tracking_headers, FlureeHeaders, GraphFormat, MaybeCredential,
    MaybeDataBearer,
};
// Note: NeedsRefresh is no longer used - replaced by FreshnessSource trait
use crate::state::AppState;
use crate::telemetry::{
    create_request_span, extract_request_id, extract_trace_id, log_query_text, set_span_error_code,
    should_log_query_text,
};
use axum::extract::{OriginalUri, Path, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use axum::Json;
use fluree_db_api::dataset::GraphSel;
use fluree_db_api::{
    ApiError, DatasetSpec, FreshnessCheck, FreshnessSource, GraphDb, GraphSource, LedgerState,
    QueryExecutionOptions, RefreshOpts, TimeSpec, TrackingTally,
};
use rand::Rng;
use serde_json::Value as JsonValue;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::Instrument;

fn query_execution_options(state: &AppState) -> QueryExecutionOptions {
    let options =
        crate::query_control::current_query_execution_options(state.config.query_timeout_ms);
    // `0` is no limit, there as here.
    match state.config.max_response_bytes {
        Some(max) => options.with_max_response_bytes(max),
        None => options,
    }
}

/// A response body that sends a JSON document in the pieces it was written
/// in (a tracked response or a multi-query envelope around its answers), so
/// no answer is copied into one buffer to send it. The length is known, so
/// the response carries `Content-Length` as a single buffer's would.
fn json_parts_body(parts: fluree_db_api::JsonParts) -> (HeaderMap, axum::body::Body) {
    let mut headers = HeaderMap::new();
    headers.insert(
        axum::http::header::CONTENT_LENGTH,
        axum::http::HeaderValue::from(parts.len()),
    );
    let chunks = parts
        .into_parts()
        .into_iter()
        .map(|part| Ok::<_, std::convert::Infallible>(bytes::Bytes::from(part)));
    (
        headers,
        axum::body::Body::from_stream(futures::stream::iter(chunks)),
    )
}

/// A tracked query's response: the [`fluree_db_api::TrackedQueryResponse`]
/// around its answer, with the tally's `x-fdb-*` headers and `extra`, and
/// the tally, for the caller to record and log once the response is built.
///
/// Build it before reporting success: the response around a result that fits
/// the response-size limit can still pass it, and then the request fails,
/// reported as such on `span`.
fn tracked_json_response(
    answer: fluree_db_api::TrackedJson,
    extra: HeaderMap,
    span: &tracing::Span,
) -> Result<(Response, Option<TrackingTally>)> {
    let tally = answer.tally().cloned();
    let mut headers = tally.as_ref().map(tracking_headers).unwrap_or_default();
    headers.extend(extra);
    headers.insert(
        axum::http::header::CONTENT_TYPE,
        axum::http::HeaderValue::from_static("application/json"),
    );
    let parts = answer
        .into_response_parts()
        .map_err(|e| response_build_failed(span, e))?;
    let (length, body) = json_parts_body(parts);
    headers.extend(length);
    Ok(((headers, body).into_response(), tally))
}

/// Report a response that could not be built around its answer (it passed
/// the response-size limit) as the request's failure.
fn response_build_failed(span: &tracing::Span, e: ApiError) -> ServerError {
    let code = match &e {
        ApiError::Format(fluree_db_api::FormatError::ResponseTooLarge { .. }) => {
            "error:ResponseTooLarge"
        }
        _ => "error:Internal",
    };
    set_span_error_code(span, code);
    tracing::error!(error = %e, "query response could not be written");
    ServerError::Api(e)
}

async fn maybe_refresh_ledger_for_query(state: &AppState, ledger_id: &str) {
    let Some(refresh_ledger_id) = refreshable_ledger_id(ledger_id) else {
        return;
    };
    if !state.mark_query_refresh_due(&refresh_ledger_id) {
        return;
    }

    match state
        .fluree
        .refresh(&refresh_ledger_id, RefreshOpts::default())
        .await
    {
        Ok(Some(result)) => {
            tracing::debug!(
                ledger_id = refresh_ledger_id,
                t = result.t,
                action = ?result.action,
                "query-time ledger refresh completed"
            );
        }
        Ok(None) => {
            tracing::debug!(
                ledger_id = refresh_ledger_id,
                "query-time refresh found no nameservice record"
            );
        }
        Err(error) => {
            // Query-time refresh is a freshness hint. Preserve availability and
            // let the normal query path surface any load/parse errors.
            tracing::warn!(
                ledger_id = refresh_ledger_id,
                error = %error,
                "query-time ledger refresh failed; continuing with cached state"
            );
        }
    }
}

async fn maybe_refresh_query_ledgers<I>(state: &AppState, ledger_ids: I)
where
    I: IntoIterator<Item = String>,
{
    let ledgers: BTreeSet<String> = ledger_ids.into_iter().filter(|id| !id.is_empty()).collect();
    for ledger_id in ledgers {
        maybe_refresh_ledger_for_query(state, &ledger_id).await;
    }
}

fn merge_min_t_requirement(requirements: &mut BTreeMap<String, i64>, ledger_id: &str, min_t: i64) {
    if min_t < 0 {
        return;
    }
    if let Some(base) = refreshable_ledger_id(ledger_id) {
        requirements
            .entry(base)
            .and_modify(|existing| *existing = (*existing).max(min_t))
            .or_insert(min_t);
    }
}

/// `error`, from loading `ledger_id` to wait for a minimum `t` on it, as the
/// client gets it. A graph source has no `t` to wait for (the requirement
/// came from an `@t:` pin or a `Fluree-Min-T` header): an id that names one
/// is refused by that reason, as its view refuses an `@t:` pin, rather than
/// answered as a missing ledger.
async fn min_t_refuses_graph_source(
    state: &AppState,
    ledger_id: &str,
    error: ApiError,
) -> ServerError {
    if error.is_not_found() {
        match state.fluree.is_graph_source(ledger_id).await {
            Ok(true) => return ServerError::Api(ApiError::graph_source_ledger_time()),
            Ok(false) => {}
            Err(e) => return ServerError::Api(e),
        }
    }
    ServerError::Api(error)
}

pub(crate) async fn await_query_min_t_requirements(
    state: &AppState,
    requirements: BTreeMap<String, i64>,
) -> Result<()> {
    if requirements.is_empty() {
        return Ok(());
    }

    let configured_timeout = Duration::from_millis(state.config.query_min_t_timeout_ms);
    let timeout = if state.config.query_timeout_ms == 0 {
        configured_timeout
    } else {
        configured_timeout.min(Duration::from_millis(state.config.query_timeout_ms))
    };
    let started = Instant::now();

    for (ledger_id, min_t) in requirements {
        // `refresh()` does not cold-load. Ensure a cache entry exists before
        // enforcing min_t so first request on a warm process can still wait.
        if let Err(e) = state.fluree.ledger_cached(&ledger_id).await {
            return Err(min_t_refuses_graph_source(state, &ledger_id, e).await);
        }

        let mut delay = Duration::from_millis(25);
        loop {
            let current_after_attempt = match state
                .fluree
                .refresh(&ledger_id, RefreshOpts { min_t: Some(min_t) })
                .await
            {
                Ok(Some(result)) if result.t >= min_t => {
                    state.mark_query_refresh_checked(&ledger_id);
                    break;
                }
                Ok(Some(result)) => result.t,
                Ok(None) => {
                    return Err(ServerError::not_found(format!(
                        "Ledger not found: {ledger_id}"
                    )));
                }
                Err(ApiError::AwaitTNotReached { current, .. }) => current,
                Err(err) => return Err(ServerError::Api(err)),
            };

            let elapsed = started.elapsed();
            if elapsed >= timeout {
                return Err(ServerError::Api(ApiError::AwaitTNotReached {
                    requested: min_t,
                    current: current_after_attempt,
                }));
            }

            let remaining = timeout.saturating_sub(elapsed);
            let jitter_ms = {
                let upper = (delay.as_millis() / 4).min(u128::from(u64::MAX)) as u64;
                rand::thread_rng().gen_range(0..=upper)
            };
            let sleep_for = (delay + Duration::from_millis(jitter_ms)).min(remaining);
            tokio::time::sleep(sleep_for).await;
            delay = (delay * 2).min(Duration::from_millis(500));
        }
    }

    Ok(())
}

async fn refresh_ledgers_without_min_t<I>(
    state: &AppState,
    ledger_ids: I,
    requirements: &BTreeMap<String, i64>,
) where
    I: IntoIterator<Item = String>,
{
    let ledgers = ledger_ids
        .into_iter()
        .filter_map(|id| refreshable_ledger_id(&id))
        .filter(|id| !requirements.contains_key(id))
        .collect::<BTreeSet<_>>();

    maybe_refresh_query_ledgers(state, ledgers).await;
}

// ============================================================================
// SPARQL Protocol query parameter support (GET ?query=...)
// ============================================================================

/// Optional URL query parameters for W3C SPARQL Protocol compliance.
///
/// The SPARQL Protocol allows queries via:
///   GET /sparql?query=SELECT+...&default-graph-uri=...&named-graph-uri=...
///
/// When `query` is present and the request body is empty, the query parameter
/// value is used as the SPARQL query string.
///
/// Extracted by hand ([`SparqlParams::from_query_str`]) rather than through
/// `Query<SparqlParams>`: the dataset parameters repeat once per graph, and
/// `serde_urlencoded` rejects a repeated key in a struct as "duplicate field".
#[derive(Debug, Default)]
pub struct SparqlParams {
    /// The SPARQL query string (URL-encoded)
    pub query: Option<String>,
    /// Opt in to using the ledger's stored default context for this request.
    ///
    /// Defaults to false. For JSON-LD, this injects the context only when the
    /// query omits `@context`/`context`. For ledger-scoped SPARQL, this makes
    /// default prefixes available when the query has no explicit `PREFIX`.
    /// Accepted as `default-context`, `default_context`, `use-default-context`,
    /// or `use_default_context`.
    pub default_context: bool,
    /// `default-graph-uri` values (Protocol §2.1.4): the query's default graph.
    pub default_graph_uri: Vec<String>,
    /// `named-graph-uri` values (Protocol §2.1.4): the query's named graphs.
    pub named_graph_uri: Vec<String>,
    /// Variable bindings for this request, one `$name=<RDF term>` parameter
    /// per variable (the convention other SPARQL servers share), bound as
    /// `QueryExecutionOptions::with_params` binds them. The SPARQL Protocol
    /// itself has no binding.
    pub params: Option<fluree_db_sparql::ParamMap>,
    /// `analyze=true` on the explain endpoint: run the query and report the
    /// operator tree that executed (`EXPLAIN ANALYZE`).
    pub analyze: bool,
    /// Whether a default-context flag has been read, so a second is refused.
    default_context_seen: bool,
}

impl SparqlParams {
    /// Parse the request's query string. Unknown keys are ignored; `query`, the
    /// default-context flag and each `$name` binding may appear at most once.
    pub(crate) fn from_query_str(raw: &str) -> Result<Self> {
        let mut params = SparqlParams::default();
        params.apply_pairs(super::sparql_protocol::decode_pairs(raw)?)?;
        Ok(params)
    }

    fn apply_pairs(&mut self, pairs: Vec<(String, String)>) -> Result<()> {
        use super::sparql_protocol::{DEFAULT_GRAPH_URI, NAMED_GRAPH_URI};
        for (key, value) in pairs {
            match key.as_str() {
                "query" => {
                    if self.query.replace(value).is_some() {
                        return Err(ServerError::bad_request(
                            "the `query` parameter may appear only once",
                        ));
                    }
                }
                "default-context"
                | "default_context"
                | "use-default-context"
                | "use_default_context" => {
                    if std::mem::replace(&mut self.default_context_seen, true) {
                        return Err(ServerError::bad_request(
                            "the `default-context` parameter may appear only once",
                        ));
                    }
                    self.default_context = match value.as_str() {
                        "true" => true,
                        "false" => false,
                        other => {
                            return Err(ServerError::bad_request(format!(
                                "`{key}` must be true or false; got {other:?}"
                            )))
                        }
                    };
                }
                "analyze" => {
                    self.analyze = match value.as_str() {
                        "true" => true,
                        "false" => false,
                        other => {
                            return Err(ServerError::bad_request(format!(
                                "`analyze` must be true or false; got {other:?}"
                            )))
                        }
                    };
                }
                DEFAULT_GRAPH_URI => self.default_graph_uri.push(value),
                NAMED_GRAPH_URI => self.named_graph_uri.push(value),
                // A Cypher request's JSON body spells bindings `params`; over the
                // SPARQL Protocol they are `$name` parameters. Refused rather than
                // ignored, which would leave every variable unbound.
                "params" => {
                    return Err(ServerError::bad_request(
                        "bind a SPARQL variable with one `$name=<RDF term>` parameter per \
                         variable, as `$name=\"Alice\"` or `$s=<http://ex.org/a>`",
                    ))
                }
                binding if binding.starts_with('$') => self.bind_param(&binding[1..], &value)?,
                _ => {}
            }
        }
        Ok(())
    }

    /// Read one `$name=<RDF term>` binding.
    fn bind_param(&mut self, name: &str, term: &str) -> Result<()> {
        if name.is_empty() {
            return Err(ServerError::bad_request(
                "a `$` parameter must name a variable, as `$name=\"Alice\"`",
            ));
        }
        let value = fluree_db_sparql::param_from_term(name, term)
            .map_err(|e| ServerError::bad_request(e.to_string()))?;
        let params = self.params.get_or_insert_with(Default::default);
        if params.insert(name.to_string(), value).is_some() {
            return Err(ServerError::bad_request(format!(
                "the `${name}` parameter may appear only once"
            )));
        }
        Ok(())
    }

    /// W3C SPARQL Protocol query via POST with URL-encoded parameters (§2.1.2):
    /// `Content-Type: application/x-www-form-urlencoded`, `query=<sparql>`, and
    /// optionally the dataset parameters, all in the body.
    ///
    /// The body's parameters join the URL's, and the credential is rewritten so
    /// the rest of the pipeline sees `application/sparql-query` with the query
    /// text as its body. A form carrying `update=` is marked as an update, so
    /// the query routes refuse it as they refuse any SPARQL UPDATE. Any other
    /// form body is left alone.
    pub(crate) fn absorb_form_body(&mut self, credential: &mut MaybeCredential) -> Result<()> {
        if credential.is_sparql || credential.is_sparql_update || !is_form_encoded(credential) {
            return Ok(());
        }
        let Ok(body) = std::str::from_utf8(&credential.body) else {
            return Ok(());
        };
        let pairs = super::sparql_protocol::decode_pairs(body)?;
        if pairs.iter().any(|(k, _)| k == "update") {
            credential.is_sparql_update = true;
            return Ok(());
        }
        if !pairs.iter().any(|(k, _)| k == "query") {
            return Ok(());
        }
        self.apply_pairs(pairs)?;
        let sparql = self.query.take().unwrap_or_default();
        credential.body = axum::body::Bytes::from(sparql);
        credential.is_sparql = true;
        Ok(())
    }

    /// Refuse `analyze=true` on an endpoint that does not run it, so it is
    /// never a silent no-op: a plan or an answer read as the measured run.
    pub(crate) fn refuse_analyze(&self, endpoint: &str) -> Result<()> {
        if !self.analyze {
            return Ok(());
        }
        Err(ServerError::bad_request(format!(
            "`analyze=true` is not supported on {endpoint}; it runs on a ledger's explain \
             endpoint (/v1/fluree/explain/<ledger>) for a SPARQL query without FROM clauses"
        )))
    }

    /// Whether the request names a dataset through protocol parameters.
    pub(crate) fn has_dataset(&self) -> bool {
        !self.default_graph_uri.is_empty() || !self.named_graph_uri.is_empty()
    }

    /// Dataset parameters and `$name` bindings only mean something for SPARQL:
    /// a JSON-LD query names its dataset with `from` / `fromNamed` and its
    /// values in the query, and a Cypher query sends `params` in its JSON body.
    /// Refuse rather than ignore — an ignored binding leaves its variable
    /// unbound, which widens the match instead of failing.
    pub(crate) fn reject_outside_sparql(&self, is_sparql: bool) -> Result<()> {
        if is_sparql {
            return Ok(());
        }
        if self.has_dataset() {
            return Err(ServerError::bad_request(
                "default-graph-uri / named-graph-uri apply only to SPARQL queries; \
                 a JSON-LD query names its dataset with `from` / `fromNamed`",
            ));
        }
        if self.params.is_some() {
            return Err(ServerError::bad_request(
                "`$name` bindings apply only to SPARQL queries; a JSON-LD query takes its \
                 values in the query, and a Cypher query sends `params` in its JSON body",
            ));
        }
        Ok(())
    }

    /// The request-scoped execution options for this request's SPARQL query,
    /// with its `$name` bindings bound.
    pub(crate) fn execution_options(&self, state: &AppState) -> QueryExecutionOptions {
        self.bind(query_execution_options(state))
    }

    /// Whether this request binds any variable through a `$name` parameter.
    pub(crate) fn binds_params(&self) -> bool {
        self.params
            .as_ref()
            .is_some_and(|params| !params.is_empty())
    }

    /// `options` with this request's `$name` bindings bound.
    pub(crate) fn bind(&self, options: QueryExecutionOptions) -> QueryExecutionOptions {
        match &self.params {
            Some(params) => options.with_params(params.clone()),
            None => options,
        }
    }
}

#[axum::async_trait]
impl<S> axum::extract::FromRequestParts<S> for SparqlParams
where
    S: Send + Sync,
{
    type Rejection = ServerError;

    async fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        _state: &S,
    ) -> std::result::Result<Self, Self::Rejection> {
        SparqlParams::from_query_str(parts.uri.query().unwrap_or(""))
    }
}

/// The SPARQL text of the request, with the protocol dataset applied.
///
fn is_form_encoded(credential: &MaybeCredential) -> bool {
    credential
        .headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| ct.contains("application/x-www-form-urlencoded"))
}

/// If a `?query=` URL parameter is present and the credential body is empty,
/// the query param value is the SPARQL string; otherwise the credential body.
/// `default-graph-uri` / `named-graph-uri` then replace the query's own
/// `FROM` / `FROM NAMED` (Protocol §2.1.4: the protocol dataset takes
/// precedence), so every consumer of the text — auth scoping, `min-t`, ledger
/// refresh, execution — sees the same dataset.
pub(crate) fn resolve_sparql_text(
    params: &SparqlParams,
    credential: &MaybeCredential,
) -> Result<String> {
    // Prefer ?query= parameter when body is empty (standard SPARQL Protocol GET)
    let sparql = match params.query {
        Some(ref q)
            if credential
                .body_string()
                .unwrap_or_default()
                .trim()
                .is_empty() =>
        {
            q.clone()
        }
        // Fall back to request body
        _ => credential.body_string()?,
    };
    match fluree_db_sparql::protocol::apply_query_dataset(
        &sparql,
        &params.default_graph_uri,
        &params.named_graph_uri,
    ) {
        Ok(std::borrow::Cow::Borrowed(_)) => Ok(sparql),
        Ok(std::borrow::Cow::Owned(rewritten)) => Ok(rewritten),
        Err(e) => Err(ServerError::bad_request(e.to_string())),
    }
}

/// Check if the request should be treated as SPARQL based on headers OR the
/// presence of a `?query=` URL parameter.
pub(crate) fn is_sparql_request(
    headers: &FlureeHeaders,
    credential: &MaybeCredential,
    params: &SparqlParams,
) -> bool {
    headers.is_sparql_query() || credential.is_sparql || params.query.is_some()
}

// ============================================================================
// Data API Auth Helpers
// ============================================================================

/// Check if tracking is requested in query opts
fn has_tracking_opts(query_json: &JsonValue) -> bool {
    let Some(opts) = query_json.get("opts") else {
        return false;
    };

    // Check for meta (tracking) options
    // - meta: true enables all tracking
    // - meta: {time: true, ...} enables selective tracking
    // - meta: false or meta: {} should NOT enable tracking
    if let Some(meta) = opts.get("meta") {
        match meta {
            JsonValue::Bool(true) => return true,
            JsonValue::Object(obj) if !obj.is_empty() => return true,
            _ => {} // meta: false or meta: {} - don't enable tracking
        }
    }

    // max-fuel implicitly enables fuel tracking
    if opts.get("max-fuel").is_some()
        || opts.get("max_fuel").is_some()
        || opts.get("maxFuel").is_some()
    {
        return true;
    }

    false
}

/// Check if the query opts request identity-based policy enforcement.
///
/// Returns true when identity, policy class, or inline policy is non-null.
/// Canonical nulls only shadow outer options; they do not engage enforcement.
/// These fields trigger policy lookup in the connection execution path;
/// the plain GraphDb path does not process them.
pub(crate) fn has_policy_opts(query_json: &JsonValue) -> bool {
    fluree_db_api::GovernanceOptions::from_json(query_json)
        .map(|opts| opts.has_any_policy_inputs())
        .unwrap_or(true)
}

/// Collect **every** concrete ledger identifier a `from` / `fromNamed` value
/// references, across all supported shapes: an object with `@id` is a single
/// source; otherwise its values are sources (`fromNamed` map form).
fn collect_ledger_identifiers(value: &JsonValue, out: &mut Vec<String>) {
    match value {
        JsonValue::String(s) => out.push(s.clone()),
        JsonValue::Array(items) => {
            for item in items {
                collect_ledger_identifiers(item, out);
            }
        }
        JsonValue::Object(map) => {
            if let Some(id) = map.get("@id").and_then(JsonValue::as_str) {
                out.push(id.to_string());
            } else {
                for v in map.values() {
                    collect_ledger_identifiers(v, out);
                }
            }
        }
        _ => {}
    }
}

/// Enforce bearer ledger-scope over **every** ledger a JSON-LD query reads,
/// not just the representative one: each ledger its `from` / `fromNamed`
/// references, and the ledger whose stored rules its `rulesFrom` names
/// ([`fluree_db_api::jsonld_read_ledgers`], which any further key that reads
/// another ledger joins).
///
/// Unsigned bearer tokens may be scoped to a subset of ledgers. A
/// multi-default-graph (`from: ["a","b"]`) or named-graph (`fromNamed`) query
/// must be rejected if it touches any ledger outside that scope — otherwise a
/// token scoped to `a` could read `b` by piggy-backing it onto the dataset.
/// Rejected with 404 (not 403) to avoid leaking ledger existence, matching the
/// single-query and multi-query-envelope responses; a ledger read beyond the
/// dataset gets the same answer as one in it.
///
/// No-op for signed requests and unauthenticated (no-bearer) requests; those
/// are handled by the surrounding data-auth gate and per-ledger policy.
pub(crate) fn enforce_bearer_dataset_scope(
    query_json: &JsonValue,
    bearer: &MaybeDataBearer,
    is_signed: bool,
    span: &tracing::Span,
) -> Result<()> {
    let Some(principal) = bearer.0.as_ref() else {
        return Ok(());
    };
    if is_signed {
        return Ok(());
    }

    // The engine's own parsers: opts.from / opts.ledger / opts.fromNamed
    // take precedence over the corresponding top-level fields, and a
    // top-level `rulesFrom` over `opts.rulesFrom`. A bare graph IRI or graph
    // keyword names no ledger, and no surface loads one for it: a connection
    // query refuses it, and a ledger-scoped one reads it from the path's
    // ledger, which the caller authorized separately.
    let ledgers = fluree_db_api::jsonld_read_ledgers(query_json)
        .map_err(|e| ServerError::bad_request(e.to_string()))?;
    authorize_read_ledgers(principal, ledgers.iter(), span)
}

/// The scope check every read surface ends in: each ledger readable by the
/// token, or the request is refused as one naming a ledger that does not
/// exist (404, the same answer whatever named the ledger, so the refusal
/// says nothing about whether it exists).
pub(crate) fn authorize_read_ledgers<'a>(
    principal: &crate::extract::DataPrincipal,
    ledgers: impl IntoIterator<Item = &'a fluree_db_api::LedgerId>,
    span: &tracing::Span,
) -> Result<()> {
    for ledger in ledgers {
        if !principal.can_read(ledger) {
            set_span_error_code(span, "error:Forbidden");
            return Err(ServerError::not_found("Ledger not found"));
        }
    }
    Ok(())
}

/// Helper to extract ledger ID from request (for JSON-LD queries)
pub(crate) fn get_ledger_id(
    path_ledger: Option<&str>,
    headers: &FlureeHeaders,
    body: &JsonValue,
) -> Result<String> {
    // Priority: path > header > body.from > body.fromNamed
    if let Some(ledger) = path_ledger {
        return Ok(ledger.to_string());
    }

    if let Some(ledger) = &headers.ledger {
        return Ok(ledger.clone());
    }

    // The body's dataset, read with the engine parser's key precedence
    // (`opts` first) and in every shape it supports (#1259): the ledger the
    // query's view reads, else the first ledger it names. A dataset-lane query
    // uses the id only for the conservative bearer scope check and span
    // recording; `execute_dataset_query` reads the full dataset itself. Strip
    // any `@t:` / `#graph` suffix so auth scopes to the base ledger.
    match fluree_db_api::jsonld_dataset_ledger(body) {
        Some(raw) => base_ledger_id(&raw),
        None => Err(ServerError::MissingLedger),
    }
}

/// Inject header values into query JSON (modifies the query in place)
pub(crate) fn inject_headers_into_query(query: &mut JsonValue, headers: &FlureeHeaders) {
    if let Some(obj) = query.as_object_mut() {
        // Get or create opts object
        let opts = obj
            .entry("opts")
            .or_insert_with(|| JsonValue::Object(serde_json::Map::new()));

        if let Some(opts_obj) = opts.as_object_mut() {
            headers.inject_into_opts(opts_obj);
        }
    }
}

/// `x-fdb-cache` on a response the result cache was asked to serve.
fn with_result_cache_header(
    mut response: Response,
    outcome: Option<&fluree_db_api::ResultCacheOutcome>,
) -> Response {
    if let Some(status) = outcome.and_then(fluree_db_api::ResultCacheOutcome::status) {
        if let Ok(value) = axum::http::HeaderValue::from_str(&status.header_value()) {
            response
                .headers_mut()
                .insert(axum::http::HeaderName::from_static("x-fdb-cache"), value);
        }
    }
    response
}

fn jsonld_query_has_context(query: &JsonValue) -> bool {
    query.get("@context").is_some() || query.get("context").is_some()
}

/// The default context stored for `ledger_id`; none for an id that names a
/// graph source, which stores none.
async fn stored_default_context(state: &AppState, ledger_id: &str) -> Result<Option<JsonValue>> {
    match state.fluree.get_default_context(ledger_id).await {
        Ok(ctx) => Ok(ctx),
        Err(e) if e.is_not_found() && state.fluree.is_graph_source(ledger_id).await? => Ok(None),
        Err(e) => Err(ServerError::Api(e)),
    }
}

pub(crate) async fn inject_default_context_if_requested(
    state: &AppState,
    ledger_id: &str,
    query: &mut JsonValue,
    use_default_context: bool,
) -> Result<()> {
    if !use_default_context || jsonld_query_has_context(query) {
        return Ok(());
    }

    if let Some(ctx) = stored_default_context(state, ledger_id).await? {
        if let Some(obj) = query.as_object_mut() {
            obj.insert("@context".to_string(), ctx);
        }
    }
    Ok(())
}

async fn attach_default_context_to_graph(
    state: &AppState,
    ledger_id: &str,
    graph: GraphDb,
    use_default_context: bool,
) -> Result<GraphDb> {
    if !use_default_context {
        return Ok(graph);
    }
    let ctx = stored_default_context(state, ledger_id).await?;
    Ok(graph.with_default_context(ctx))
}

/// The canonical ids of the ledgers a SPARQL query's dataset loads (every
/// member with an address reading, and a history range's ledger), for the
/// server's own authorization, refresh and comparison. A graph IRI is not a
/// ledger here: it names a graph of the route's ledger, or nothing.
fn sparql_dataset_ledger_strings(
    sparql: &str,
) -> std::result::Result<Vec<String>, fluree_db_api::DatasetParseError> {
    fluree_db_api::sparql_dataset_ledgers(sparql)
        .map(|ids| ids.into_iter().map(|id| id.to_string()).collect())
}

/// [`sparql_dataset_ledger_strings`], read from the request's own parse.
pub(crate) fn parsed_sparql_dataset_ledger_strings(
    parsed: &fluree_db_api::SparqlParse,
) -> std::result::Result<Vec<String>, fluree_db_api::DatasetParseError> {
    fluree_db_api::parsed_sparql_dataset_ledgers(parsed)
        .map(|ids| ids.into_iter().map(|id| id.to_string()).collect())
}

/// Authorize every ledger a SPARQL query reads: each its dataset (FROM / FROM
/// NAMED) names, and the ledger whose stored rules its `# PRAGMA rules-from:`
/// names ([`fluree_db_api::sparql_read_ledgers`]).
///
/// A query that does not parse is refused rather than skipped: the scope
/// check must not accept less than the engine will go on to execute.
pub(crate) fn authorize_sparql_reads(
    p: &crate::extract::DataPrincipal,
    sparql: &str,
    span: &tracing::Span,
) -> Result<()> {
    let ledgers = fluree_db_api::sparql_read_ledgers(sparql)
        .map_err(|e| ServerError::bad_request(e.to_string()))?;
    authorize_read_ledgers(p, ledgers.iter(), span)
}

/// [`authorize_sparql_reads`], reading the request's own parse of its text.
pub(crate) fn authorize_parsed_sparql_reads(
    p: &crate::extract::DataPrincipal,
    parsed: &fluree_db_api::SparqlParse,
    span: &tracing::Span,
) -> Result<()> {
    let ledgers = fluree_db_api::parsed_sparql_read_ledgers(parsed)
        .map_err(|e| ServerError::bad_request(e.to_string()))?;
    authorize_read_ledgers(p, ledgers.iter(), span)
}

/// On a ledger-scoped route, whose dataset resolves inside the path's
/// ledger (authorized on its own): authorize every ledger the SPARQL query
/// reads beyond its dataset ([`fluree_db_api::parsed_sparql_ledgers_beyond_dataset`],
/// the ledger a `# PRAGMA rules-from:` names). A query that does not parse
/// reads nothing beyond its dataset, and fails where it runs.
pub(crate) fn authorize_sparql_reads_beyond_dataset(
    p: &crate::extract::DataPrincipal,
    parsed: &fluree_db_api::SparqlParse,
    span: &tracing::Span,
) -> Result<()> {
    if parsed.ast().is_none() {
        return Ok(());
    }
    let ledgers = fluree_db_api::parsed_sparql_ledgers_beyond_dataset(parsed)
        .map_err(|e| ServerError::bad_request(e.to_string()))?;
    authorize_read_ledgers(p, ledgers.iter(), span)
}

/// Execute a query
///
/// POST /fluree/query
/// GET /fluree/query
///
/// Supports:
/// - JSON-LD queries (JSON body with "from" field for ledger)
/// - SPARQL queries (Content-Type: application/sparql-query)
/// - Signed requests (JWS/VC format with Content-Type: application/jwt)
///   - Connection-scoped: requires FROM clause in SPARQL to specify ledger
pub async fn query(
    State(state): State<Arc<AppState>>,
    mut params: SparqlParams,
    headers: FlureeHeaders,
    bearer: MaybeDataBearer,
    mut credential: MaybeCredential,
) -> Result<Response> {
    let headers = crate::routes::policy_auth::bind_authorization(
        &state,
        headers,
        bearer.0.as_ref(),
        credential.did(),
    )?;
    // Create request span with correlation context
    let request_id = extract_request_id(&credential.headers, &state.telemetry_config);
    let trace_id = extract_trace_id(&credential.headers);

    // Detect input format before span creation so otel.name is set at open time
    params.absorb_form_body(&mut credential)?;
    params.reject_outside_sparql(is_sparql_request(&headers, &credential, &params))?;
    params.refuse_analyze("the query endpoint")?;
    let input_format = if is_sparql_request(&headers, &credential, &params) {
        "sparql"
    } else if headers.is_cypher_query() {
        "cypher"
    } else {
        "json-ld"
    };

    let span = create_request_span(
        "query",
        request_id.as_deref(),
        trace_id.as_deref(),
        None, // ledger ID determined later
        None, // tenant_id not yet supported
        Some(input_format),
    );
    let timeout_ms = state.config.query_timeout_ms;
    let server_identity = headers.server_identity.clone();
    crate::query_control::run_query_task(timeout_ms, server_identity, move || async move {
    async move {
    let span = tracing::Span::current();

    tracing::info!(status = "start", "query request received");

    // Enforce data auth if configured (Bearer token OR signed request)
    let data_auth = state.config.data_auth();
    if data_auth.mode == crate::config::DataAuthMode::Required
        && !credential.is_signed()
        && bearer.0.is_none()
    {
        set_span_error_code(&span, "error:Unauthorized");
        return Err(ServerError::unauthorized(
            "Authentication required (signed request or Bearer token)",
        ));
    }
    // SPARQL UPDATE should use the update endpoint, not query
    if headers.is_sparql_update() || credential.is_sparql_update {
        let error = ServerError::bad_request(
            "SPARQL UPDATE requests should use the /v1/fluree/update endpoint, not /v1/fluree/query",
        );
        set_span_error_code(&span, "error:BadRequest");
        tracing::warn!(error = %error, "SPARQL UPDATE sent to query endpoint");
        return Err(error);
    }

    // Cypher has no FROM/dataset clause, so the connection-scoped route can't
    // resolve a ledger — direct callers at the ledger-scoped endpoint.
    if headers.is_cypher_query() {
        set_span_error_code(&span, "error:BadRequest");
        return Err(ServerError::bad_request(
            "Cypher queries must target a ledger; use the /v1/fluree/query/<ledger> endpoint.",
        ));
    }

    let delimited = wants_delimited(&headers);

    // Handle SPARQL query
    if is_sparql_request(&headers, &credential, &params) {
        // Connection-scoped SPARQL returns pre-formatted JSON only. The byte
        // formats (delimited, Turtle, N-Triples, RDF/XML, SPARQL-results XML) are
        // not negotiated on this route — reject with 406 rather than silently
        // downgrading to JSON, and point callers at the ledger-scoped route which
        // does serve them.
        if let Some(fmt) = delimited {
            return Err(ServerError::not_acceptable(format!(
                "{} format not supported for connection-scoped SPARQL queries. \
                     Use the /:ledger/query endpoint instead.",
                fmt.name().to_uppercase()
            )));
        }
        if let Some(fmt) = headers
            .graph_format(GraphFormat::ALL)
            .filter(|f| *f != GraphFormat::JsonLd)
        {
            return Err(ServerError::not_acceptable(format!(
                "{} is not supported for connection-scoped SPARQL queries. \
                 Use the /:ledger/query endpoint instead.",
                fmt.name()
            )));
        }
        if headers.wants_sparql_results_xml() {
            return Err(ServerError::not_acceptable(
                "SPARQL Results XML is not supported for connection-scoped SPARQL queries. \
                 Use the /:ledger/query endpoint instead."
                    .to_string(),
            ));
        }

        let sparql = resolve_sparql_text(&params, &credential)?;

        // Log query text according to configuration
        log_query_text(&sparql, &state.telemetry_config, &span);
        // Merge the `# PRAGMA` options into the headers (see `with_sparql_pragmas`).
        let headers = headers.clone().with_sparql_request_pragmas(&sparql)?;

        // Connection-scoped SPARQL requires a FROM/FROM NAMED clause to specify the ledger.
        //
        // NOTE: We intentionally do NOT fall back to the fluree-ledger header here.
        // Ledger-scoped SPARQL without FROM is supported via the /:ledger/query route.

        // Parse once (#1473): the scope check, the ledger refresh, the routing
        // below and the advisory header all read this parse, and each
        // execution is handed it rather than parsing again.
        let parsed = Arc::new(fluree_db_api::SparqlParse::new(&sparql));

        // Enforce bearer ledger scope for unsigned SPARQL requests
        if let Some(p) = bearer.0.as_ref() {
            if !credential.is_signed() {
                authorize_parsed_sparql_reads(p, &parsed, &span)?;
            }
        }

        let min_t_requirements = collect_sparql_min_t_requirements(headers.min_t, &sparql, None)?;
        if min_t_requirements.is_empty() {
            if let Ok(ledger_ids) = parsed_sparql_dataset_ledger_strings(&parsed) {
                maybe_refresh_query_ledgers(state.as_ref(), ledger_ids).await;
            }
        } else {
            let ledger_ids = parsed_sparql_dataset_ledger_strings(&parsed).unwrap_or_default();
            await_query_min_t_requirements(state.as_ref(), min_t_requirements.clone()).await?;
            refresh_ledgers_without_min_t(
                state.as_ref(),
                ledger_ids,
                &min_t_requirements,
            )
            .await;
        }

        let qc_opts = crate::routes::policy_auth::bound_governance(headers.identity.as_deref(), &headers)?;

        let warn_headers = sparql_dataset_warning_headers(parsed.ast());

        // AgentJson: connection-scoped SPARQL with agent-optimized envelope
        if headers.wants_agent_json() {
            // AgentJson is a solution-table envelope; a CONSTRUCT/DESCRIBE graph
            // has no such form, so reject rather than mislabel a JSON-LD graph
            // as AgentJson (issue #1274).
            if is_graph_query(parsed.ast()) {
                return Err(ServerError::not_acceptable(
                    "AgentJson is not available for SPARQL CONSTRUCT/DESCRIBE queries; \
                     use the default JSON-LD, Turtle, N-Triples or RDF/XML"
                        .to_string(),
                ));
            }
            let from_count = parsed.ast()
                .and_then(|ast| match &ast.body {
                    fluree_db_sparql::ast::QueryBody::Select(q) => q.dataset.as_ref(),
                    fluree_db_sparql::ast::QueryBody::Construct(q) => q.dataset.as_ref(),
                    fluree_db_sparql::ast::QueryBody::Ask(q) => q.dataset.as_ref(),
                    fluree_db_sparql::ast::QueryBody::Describe(q) => q.dataset.as_ref(),
                    fluree_db_sparql::ast::QueryBody::Update(_) => None,
                })
                .map(|d| d.default_graphs.len())
                .unwrap_or(0);
            let agent_ctx = fluree_db_api::AgentJsonContext {
                sparql_text: Some(sparql.to_string()),
                from_count,
                iso_timestamp: Some(chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)),
                binds_params: params.binds_params(),
                ..Default::default()
            };
            let mut config = fluree_db_api::FormatterConfig::agent_json()
                .with_agent_json_context(agent_ctx);
            if let Some(max_bytes) = headers.max_bytes() {
                config = config.with_max_bytes(max_bytes);
            }
            let content_type = "application/vnd.fluree.agent+json; charset=utf-8";

            // Tracked agent-json: keep the agent envelope as the response body
            // (so agents see the same shape), but surface fuel/time/policy via
            // x-fdb-* response headers.
            if headers.has_tracking() {
                let tracking_opts = headers.to_tracking_options();
                let response = state
                    .fluree
                    .query_from()
                    .sparql(&sparql)
                    .connection_opts(qc_opts.clone())
                    .format(config)
                    .tracking(tracking_opts)
                    .execution_options(
                params
                    .execution_options(&state)
                    .with_sparql_parse(std::sync::Arc::clone(&parsed)),
            )
                    .execute_tracked_json()
                    .await;
                return match response {
                    Ok(r) => {
                        let mut resp_headers =
                            r.tally().map(tracking_headers).unwrap_or_default();
                        resp_headers.extend(warn_headers);
                        resp_headers.insert(
                            axum::http::header::CONTENT_TYPE,
                            content_type.parse().expect("content-type parses"),
                        );
                        tracing::info!(
                            status = "success",
                            query_kind = "sparql",
                            format = "agent-json",
                            tracked = true,
                            time = ?r.tally().and_then(|t| t.time.as_deref()),
                            fuel = r.tally().and_then(|t| t.fuel),
                        );
                        // The agent envelope is the body; the tally rides the
                        // headers.
                        Ok((resp_headers, r.into_result()).into_response())
                    }
                    Err(e) => {
                        let server_error = ServerError::Api(e);
                        set_span_error_code(&span, "error:QueryFailed");
                        tracing::error!(error = %server_error, query_kind = "sparql", "tracked agent-json SPARQL connection query failed");
                        Err(server_error)
                    }
                };
            }

            let result = state
                .fluree
                .query_from()
                .sparql(&sparql)
                .connection_opts(qc_opts.clone())
                .format(config)
                .execution_options(
                params
                    .execution_options(&state)
                    .with_sparql_parse(std::sync::Arc::clone(&parsed)),
            )
                .execute_formatted_json_bytes()
                .await;
            return match result {
                Ok(body) => {
                    tracing::info!(
                        status = "success",
                        query_kind = "sparql",
                        format = "agent-json",
                        response_bytes = body.len()
                    );
                    Ok((warn_headers, [(axum::http::header::CONTENT_TYPE, content_type)], body).into_response())
                }
                Err(e) => {
                    let server_error = ServerError::Api(e);
                    set_span_error_code(&span, "error:InvalidQuery");
                    tracing::error!(error = %server_error, query_kind = "sparql", "query failed");
                    Err(server_error)
                }
            };
        }

        // The JSON form negotiated from `Accept`, tracked or not: tracking
        // adds the tally, it does not change the format.
        let (fmt_config, content_type) =
            sparql_json_response_format(parsed.ast(), &headers);

        // Tracked path: if fluree-track-* / fluree-max-fuel headers are present,
        // run through the tracking pipeline and emit fuel/time headers + tally body.
        if headers.has_tracking() {
            let tracking_opts = headers.to_tracking_options();
            let response = state
                .fluree
                .query_from()
                .sparql(&sparql)
                .connection_opts(qc_opts.clone())
                .format(fmt_config)
                .tracking(tracking_opts)
                .execution_options(
                params
                    .execution_options(&state)
                    .with_sparql_parse(std::sync::Arc::clone(&parsed)),
            )
                .execute_tracked_json()
                .await;
            let response = match response {
                Ok(r) => r,
                Err(e) => {
                    let server_error = ServerError::Api(e);
                    set_span_error_code(&span, "error:QueryFailed");
                    tracing::error!(error = %server_error, query_kind = "sparql", "tracked SPARQL connection query failed");
                    return Err(server_error);
                }
            };
            let (response, tally) = tracked_json_response(response, warn_headers, &span)?;
            tracing::info!(
                status = "success",
                query_kind = "sparql",
                tracked = true,
                time = ?tally.as_ref().and_then(|t| t.time.as_deref()),
                fuel = tally.as_ref().and_then(|t| t.fuel)
            );
            return Ok(response);
        }

        match state
            .fluree
            .query_from()
            .sparql(&sparql)
            .connection_opts(qc_opts.clone())
            .format(fmt_config)
            .execution_options(
                params
                    .execution_options(&state)
                    .with_sparql_parse(std::sync::Arc::clone(&parsed)),
            )
            .execute_formatted_json_bytes()
            .await
        {
            Ok(body) => {
                tracing::info!(
                    status = "success",
                    query_kind = "sparql",
                    response_bytes = body.len()
                );
                Ok((warn_headers, [(axum::http::header::CONTENT_TYPE, content_type)], body).into_response())
            }
            Err(e) => {
                let server_error = ServerError::Api(e);
                set_span_error_code(&span, "error:InvalidQuery");
                tracing::error!(error = %server_error, query_kind = "sparql", "query failed");
                Err(server_error)
            }
        }
    } else {
        // Handle JSON-LD query (JSON body)
        let mut query_json: JsonValue = credential.body_json()?;

        // Log query text according to configuration (only serialize if needed)
        if should_log_query_text(&state.telemetry_config) {
            if let Ok(query_text) = serde_json::to_string(&query_json) {
                log_query_text(&query_text, &state.telemetry_config, &span);
            }
        }

        // Get ledger id
        let ledger_id = match get_ledger_id(None, &headers, &query_json) {
            Ok(ledger_id) => {
                span.record("ledger_id", ledger_id.as_str());
                ledger_id
            }
            Err(e) => {
                set_span_error_code(&span, "error:BadRequest");
                tracing::warn!(error = %e, "missing ledger ID");
                return Err(e);
            }
        };

        // Inject header values into query opts
        inject_headers_into_query(&mut query_json, &headers);

        // Enforce bearer ledger scope for unsigned requests
        if let Some(p) = bearer.0.as_ref() {
            if !credential.is_signed() && !p.can_read(&crate::error::scope_id(&ledger_id)?) {
                set_span_error_code(&span, "error:Forbidden");
                // Avoid existence leak
                return Err(ServerError::not_found("Ledger not found"));
            }
        }
        // ...and over every additional ledger a multi-default-graph / named-graph
        // `from`/`fromNamed` references (the single check above only covers the
        // representative id). Parity with the multi-query envelope path.
        enforce_bearer_dataset_scope(&query_json, &bearer, credential.is_signed(), &span)?;

        let min_t_requirements =
            collect_jsonld_min_t_requirements(&headers, &query_json, Some(&ledger_id))?;
        await_query_min_t_requirements(state.as_ref(), min_t_requirements).await?;

        // Bind all policy options to verified authority after header merging.

        crate::routes::policy_auth::apply_authorization_to_opts(&mut query_json, &headers)?;

        inject_default_context_if_requested(
            &state,
            &ledger_id,
            &mut query_json,
            params.default_context,
        )
        .await?;

        execute_query(&state, &ledger_id, &query_json, delimited).await
    }
    }
    .instrument(span)
    .await
    })
    .await
}

/// Execute a query with ledger in path
///
/// POST /:ledger/query
/// GET /:ledger/query
///
/// Supports:
/// - JSON-LD queries (JSON body)
/// - SPARQL queries (Content-Type: application/sparql-query)
/// - Signed requests (JWS/VC format)
///   - Ledger-scoped: FROM clause is optional (ledger from path is used)
pub async fn query_ledger(
    State(state): State<Arc<AppState>>,
    Path(ledger): Path<String>,
    mut params: SparqlParams,
    headers: FlureeHeaders,
    bearer: MaybeDataBearer,
    mut credential: MaybeCredential,
) -> Result<Response> {
    let headers = crate::routes::policy_auth::bind_authorization(
        &state,
        headers,
        bearer.0.as_ref(),
        credential.did(),
    )?;
    // Create request span with correlation context
    let request_id = extract_request_id(&credential.headers, &state.telemetry_config);
    let trace_id = extract_trace_id(&credential.headers);

    params.absorb_form_body(&mut credential)?;
    params.reject_outside_sparql(is_sparql_request(&headers, &credential, &params))?;
    params.refuse_analyze("the query endpoint")?;
    let input_format = if is_sparql_request(&headers, &credential, &params) {
        "sparql"
    } else {
        "json-ld"
    };

    let span = create_request_span(
        "query",
        request_id.as_deref(),
        trace_id.as_deref(),
        Some(&ledger),
        None, // tenant_id not yet supported
        Some(input_format),
    );
    let timeout_ms = state.config.query_timeout_ms;
    let server_identity = headers.server_identity.clone();
    crate::query_control::run_query_task(timeout_ms, server_identity, move || async move {
    async move {
    let span = tracing::Span::current();

    tracing::info!(status = "start", "ledger query request received");

    // Enforce data auth if configured (Bearer token OR signed request)
    let data_auth = state.config.data_auth();
    if data_auth.mode == crate::config::DataAuthMode::Required
        && !credential.is_signed()
        && bearer.0.is_none()
    {
        set_span_error_code(&span, "error:Unauthorized");
        return Err(ServerError::unauthorized(
            "Authentication required (signed request or Bearer token)",
        ));
    }

    // SPARQL UPDATE should use the update endpoint, not query
    if headers.is_sparql_update() || credential.is_sparql_update {
        let error = ServerError::bad_request(
            "SPARQL UPDATE requests should use the /v1/fluree/update/<ledger...> endpoint, not /v1/fluree/query/<ledger...>",
        );
        set_span_error_code(&span, "error:BadRequest");
        tracing::warn!(error = %error, "SPARQL UPDATE sent to query endpoint");
        return Err(error);
    }

    let path = PathLedger::parse(&ledger).inspect_err(|_| {
        set_span_error_code(&span, "error:BadRequest");
    })?;
    let ledger = path.ledger.clone();

    let delimited = wants_delimited(&headers);

    // Handle SPARQL query - ledger is known from path
    if is_sparql_request(&headers, &credential, &params) {
        let sparql = resolve_sparql_text(&params, &credential)?;

        // Log query text according to configuration
        log_query_text(&sparql, &state.telemetry_config, &span);
        // Merge the `# PRAGMA` options into the headers (see `with_sparql_pragmas`).
        let headers = headers.clone().with_sparql_request_pragmas(&sparql)?;

        // One parse for the scope check below and for execution.
        let parsed = Arc::new(fluree_db_api::SparqlParse::new(&sparql));

        // Enforce bearer ledger scope for unsigned requests: the path's
        // ledger, and every ledger the query reads beyond its dataset (which
        // resolves inside the path's ledger).
        if let Some(p) = bearer.0.as_ref() {
            if !credential.is_signed() {
                if !p.can_read(&crate::error::scope_id(&ledger)?) {
                    set_span_error_code(&span, "error:Forbidden");
                    return Err(ServerError::not_found("Ledger not found"));
                }
                authorize_sparql_reads_beyond_dataset(p, &parsed, &span)?;
            }
        }

        // The path ledger's wait, before the dataset is resolved against its
        // graph registry (`execute_sparql_ledger`).
        let min_t_requirements = path_ledger_min_t(
            &path,
            headers.min_t,
            collect_sparql_min_t_requirements(None, &sparql, Some(&ledger))?,
        );
        await_query_min_t_requirements(state.as_ref(), min_t_requirements).await?;
        return execute_sparql_ledger(
            &state,
            &path,
            &sparql,
            parsed,
            delimited,
            &headers,
            &params,
        )
            .await;
    }

    // Handle Cypher query (Content-Type: application/cypher) — ledger is
    // known from the path. JSON-LD output; tracking/delimited/agent-json are
    // not negotiated yet, but policy/identity are enforced for parity with
    // the SPARQL/JSON-LD paths.
    if headers.is_cypher_query() {
        if let Some(p) = bearer.0.as_ref() {
            if !credential.is_signed() && !p.can_read(&crate::error::scope_id(&ledger)?) {
                set_span_error_code(&span, "error:Forbidden");
                return Err(ServerError::not_found("Ledger not found"));
            }
        }
        let cypher = credential.body_string()?;
        log_query_text(&cypher, &state.telemetry_config, &span);
        // Use the verified effective identity, same as the
        // SPARQL read path, so policy enforcement applies to Cypher too.

        let identity = headers.identity.clone();
        // Honor the `Fluree-Min-T` read-your-writes freshness wait, same as the
        // SPARQL/JSON-LD paths. Cypher has no FROM/dataset clause, so the header
        // and the path pin are the only requirement sources.
        let mut min_t_requirements = BTreeMap::new();
        if let Some(min_t) = headers.min_t {
            merge_min_t_requirement(&mut min_t_requirements, &ledger, min_t);
        }
        path.merge_pin_min_t(&mut min_t_requirements);
        await_query_min_t_requirements(state.as_ref(), min_t_requirements).await?;
        return execute_cypher_ledger(
            &state,
            &path,
            &cypher,
            identity.as_deref(),
            &headers,
            &span,
        )
        .await;
    }

    // Handle JSON-LD query (JSON body)
    let mut query_json: JsonValue = credential.body_json()?;

    // Log query text according to configuration (only serialize if needed)
    if should_log_query_text(&state.telemetry_config) {
        if let Ok(query_text) = serde_json::to_string(&query_json) {
            log_query_text(&query_text, &state.telemetry_config, &span);
        }
    }

    // Get ledger id (path takes precedence)
    let ledger_id = match get_ledger_id(Some(&ledger), &headers, &query_json) {
        Ok(ledger_id) => {
            span.record("ledger_id", ledger_id.as_str());
            ledger_id
        }
        Err(e) => {
            set_span_error_code(&span, "error:BadRequest");
            tracing::warn!(error = %e, "ledger ID mismatch");
            return Err(e);
        }
    };

    // Enforce bearer ledger scope for unsigned requests, before anything is
    // read from the ledger (its graph registry included).
    if let Some(p) = bearer.0.as_ref() {
        if !credential.is_signed() && !p.can_read(&crate::error::scope_id(&ledger)?) {
            set_span_error_code(&span, "error:Forbidden");
            return Err(ServerError::not_found("Ledger not found"));
        }
    }

    // Ledger-scoped endpoint: resolve `from` / `fromNamed` in the path's ledger,
    // rejecting attempts to target a different ledger than the URL. The path
    // ledger's min-t is awaited first, so its registry is at least as new as
    // the commit the request waits for.
    if fluree_db_api::jsonld_names_dataset(&query_json) {
        await_path_ledger_min_t_for_jsonld(&state, &path, &headers, &query_json).await?;
        let registry = scope_registry(&state, &path.id).await?;
        normalize_ledger_scoped_from(&path.id, &registry, &mut query_json)?;
    }
    pin_jsonld_dataset(&path, &mut query_json)?;

    // Inject header values into query opts
    inject_headers_into_query(&mut query_json, &headers);

    // ...and enforce it over every additional ledger a `fromNamed` (or normalized `from`)
    // references — a scoped token must not reach an out-of-scope ledger via a
    // named graph even on the ledger-scoped endpoint.
    enforce_bearer_dataset_scope(&query_json, &bearer, credential.is_signed(), &span)?;

    let min_t_requirements =
        collect_jsonld_min_t_requirements(&headers, &query_json, Some(&ledger_id))?;
    await_query_min_t_requirements(state.as_ref(), min_t_requirements).await?;

    // Apply verified authorization after all caller/header option merges.

    crate::routes::policy_auth::apply_authorization_to_opts(&mut query_json, &headers)?;

    inject_default_context_if_requested(
        &state,
        &ledger_id,
        &mut query_json,
        params.default_context,
    )
    .await?;

    execute_query(&state, &ledger_id, &query_json, delimited).await
    }
    .instrument(span)
    .await
    })
    .await
}

/// Execute a query with ledger as greedy tail segment.
///
/// POST /fluree/query/<ledger...>
/// GET /fluree/query/<ledger...>
///
/// This avoids ambiguity when ledger names contain `/`.
/// `GET /query`: a query, or, with no `query` parameter and no body, the
/// endpoint's SPARQL service description.
pub async fn query_get(
    State(state): State<Arc<AppState>>,
    OriginalUri(uri): OriginalUri,
    params: SparqlParams,
    headers: FlureeHeaders,
    bearer: MaybeDataBearer,
    credential: MaybeCredential,
) -> Result<Response> {
    if wants_service_description(&params, &credential) {
        // The connection endpoint's default graph is whatever `FROM` names.
        return service_description(&uri, &credential, false);
    }
    query(State(state), params, headers, bearer, credential).await
}

/// `GET /query/<ledger...>`: as [`query_get`], for a ledger's endpoint.
pub async fn query_ledger_get(
    State(state): State<Arc<AppState>>,
    Path(ledger): Path<String>,
    OriginalUri(uri): OriginalUri,
    params: SparqlParams,
    headers: FlureeHeaders,
    bearer: MaybeDataBearer,
    credential: MaybeCredential,
) -> Result<Response> {
    if wants_service_description(&params, &credential) {
        let union = ledger_union_default_graph(&state, &ledger, &bearer, &credential).await;
        return service_description(&uri, &credential, union);
    }
    query_ledger(
        State(state),
        Path(ledger),
        params,
        headers,
        bearer,
        credential,
    )
    .await
    .map(IntoResponse::into_response)
}

/// SPARQL Service Description §2: a `GET` on a SPARQL endpoint with no query
/// returns an RDF description of the service, which a `GET` carrying a query
/// or a body does not ask for.
fn wants_service_description(params: &SparqlParams, credential: &MaybeCredential) -> bool {
    params.query.is_none() && credential.body.iter().all(u8::is_ascii_whitespace)
}

/// Whether `ledger`'s endpoint claims `sd:UnionDefaultGraph`: its
/// `f:unionDefaultGraph` setting. Off when the caller's token may not read the
/// ledger or the ledger cannot be loaded, so a description never becomes an
/// error, nor a probe of a ledger the caller cannot see.
async fn ledger_union_default_graph(
    state: &AppState,
    ledger: &str,
    bearer: &MaybeDataBearer,
    credential: &MaybeCredential,
) -> bool {
    let Ok(path) = PathLedger::parse(ledger) else {
        return false;
    };
    if let Some(p) = bearer.0.as_ref() {
        let readable = crate::error::scope_id(&path.ledger).is_ok_and(|id| p.can_read(&id));
        if !credential.is_signed() && !readable {
            return false;
        }
    }
    let Ok(view) = state.fluree.db(&path.ledger).await else {
        return false;
    };
    view.ledger_config()
        .and_then(|c| c.query.as_ref())
        .and_then(|q| q.union_default_graph)
        .unwrap_or(false)
}

/// The endpoint's SPARQL service description, in the graph format `Accept`
/// asks for. It describes the endpoint's capabilities, not data; it sits
/// behind the same authentication as the endpoint, which the extractors apply
/// before this runs.
fn service_description(
    uri: &axum::http::Uri,
    credential: &MaybeCredential,
    union_default_graph: bool,
) -> Result<Response> {
    let header = |name: &str| {
        credential
            .headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(|v| v.split(',').next().unwrap_or(v).trim())
            .filter(|v| !v.is_empty())
    };
    let format =
        negotiate_graph_format(header("accept"), GraphFormat::SINGLE_GRAPH).ok_or_else(|| {
            ServerError::not_acceptable(
                "a service description is available as application/ld+json, text/turtle, \
             application/n-triples or application/rdf+xml",
            )
        })?;
    // `sd:endpoint` is the URL the client asked for, as it addressed us.
    let scheme = header("x-forwarded-proto").unwrap_or("http");
    let host = header("x-forwarded-host")
        .or_else(|| header("host"))
        .unwrap_or("localhost");
    let endpoint = format!("{scheme}://{host}{}", uri.path());
    let body = fluree_db_api::sparql_service_description(
        &endpoint,
        union_default_graph,
        &format.formatter(),
    )
    .map_err(|e| ServerError::internal(e.to_string()))?;
    Ok((
        [(axum::http::header::CONTENT_TYPE, format.content_type())],
        body,
    )
        .into_response())
}

pub async fn query_ledger_tail(
    State(state): State<Arc<AppState>>,
    Path(ledger): Path<String>,
    params: SparqlParams,
    headers: FlureeHeaders,
    bearer: MaybeDataBearer,
    credential: MaybeCredential,
) -> Result<impl IntoResponse> {
    query_ledger(
        State(state),
        Path(ledger),
        params,
        headers,
        bearer,
        credential,
    )
    .await
}

/// `error`, from loading `ledger` to explain a query against it (unreported:
/// [`load_ledger_or_missing`]), as the client gets it. Explain plans against
/// a ledger's own indexes and has no plan for a graph source, which runs a
/// query in its source engine; a not-found for an id that names one is
/// refused by that reason ([`ApiError::explain_graph_source`], as the API's
/// explain refuses a graph source's view), and only a name that is neither
/// is reported as a missing ledger.
async fn explain_refuses_graph_source(
    state: &AppState,
    ledger: &str,
    error: ServerError,
    span: &tracing::Span,
) -> ServerError {
    if !matches!(&error, ServerError::Api(e) if e.is_not_found()) {
        return error;
    }
    match state.fluree.is_graph_source(ledger).await {
        Ok(true) => {
            set_span_error_code(span, "error:BadRequest");
            ServerError::Api(ApiError::explain_graph_source(ledger))
        }
        Ok(false) => {
            report_missing_ledger(span, &error);
            error
        }
        Err(e) => ServerError::Api(e),
    }
}

/// Explain a query plan with ledger in path.
///
/// POST /:ledger/explain
/// GET /:ledger/explain
///
/// Supports:
/// - JSON-LD queries (JSON body)
/// - SPARQL queries (Content-Type: application/sparql-query)
/// - Signed requests (JWS/VC format)
pub async fn explain_ledger(
    State(state): State<Arc<AppState>>,
    Path(ledger): Path<String>,
    mut params: SparqlParams,
    headers: FlureeHeaders,
    bearer: MaybeDataBearer,
    mut credential: MaybeCredential,
) -> Result<Json<JsonValue>> {
    let headers = crate::routes::policy_auth::bind_authorization(
        &state,
        headers,
        bearer.0.as_ref(),
        credential.did(),
    )?;
    // Create request span with correlation context
    let request_id = extract_request_id(&credential.headers, &state.telemetry_config);
    let trace_id = extract_trace_id(&credential.headers);

    params.absorb_form_body(&mut credential)?;
    params.reject_outside_sparql(is_sparql_request(&headers, &credential, &params))?;
    let input_format = if is_sparql_request(&headers, &credential, &params) {
        "sparql"
    } else if headers.is_cypher_query() {
        "cypher"
    } else {
        "json-ld"
    };

    let span = create_request_span(
        "explain",
        request_id.as_deref(),
        trace_id.as_deref(),
        Some(&ledger),
        None, // tenant_id not yet supported
        Some(input_format),
    );
    // As `/query`: `analyze=true` runs the query, so it runs under the
    // request's verified identity, timeout and disconnect handling.
    let timeout_ms = state.config.query_timeout_ms;
    let server_identity = headers.server_identity.clone();
    crate::query_control::run_query_task(timeout_ms, server_identity, move || async move {
    async move {
        let span = tracing::Span::current();

        tracing::info!(status = "start", "ledger explain request received");

        // Enforce data auth if configured (Bearer token OR signed request)
        let data_auth = state.config.data_auth();
        if data_auth.mode == crate::config::DataAuthMode::Required
            && !credential.is_signed()
            && bearer.0.is_none()
        {
            set_span_error_code(&span, "error:Unauthorized");
            return Err(ServerError::unauthorized(
                "Authentication required (signed request or Bearer token)",
            ));
        }

        // SPARQL UPDATE should use the update endpoint, not explain
        if headers.is_sparql_update() || credential.is_sparql_update {
            let error = ServerError::bad_request(
                "SPARQL UPDATE requests should use the /v1/fluree/update endpoint, not /v1/fluree/explain",
            );
            set_span_error_code(&span, "error:BadRequest");
            tracing::warn!(error = %error, "SPARQL UPDATE sent to explain endpoint");
            return Err(error);
        }

        let path = PathLedger::parse(&ledger).inspect_err(|_| {
            set_span_error_code(&span, "error:BadRequest");
        })?;
        let ledger = path.ledger.clone();
        let refuse_analyze = |span: &tracing::Span| -> Result<()> {
            if params.analyze {
                set_span_error_code(span, "error:BadRequest");
                return Err(ServerError::bad_request(
                    "`analyze=true` supports a SPARQL query over this ledger without FROM clauses",
                ));
            }
            Ok(())
        };

        // Handle SPARQL explain
        if is_sparql_request(&headers, &credential, &params) {
            let sparql = resolve_sparql_text(&params, &credential)?;
            log_query_text(&sparql, &state.telemetry_config, &span);
            // Merge the `# PRAGMA` options into the headers (see `with_sparql_pragmas`).
            let headers = headers.clone().with_sparql_request_pragmas(&sparql)?;

            // Enforce bearer ledger scope for unsigned requests: the path's
            // ledger, and every ledger the query reads beyond its dataset.
            if let Some(p) = bearer.0.as_ref() {
                if !credential.is_signed() {
                    if !p.can_read(&crate::error::scope_id(&ledger)?) {
                        set_span_error_code(&span, "error:Forbidden");
                        return Err(ServerError::not_found("Ledger not found"));
                    }
                    authorize_sparql_reads_beyond_dataset(
                        p,
                        &fluree_db_api::SparqlParse::new(&sparql),
                        &span,
                    )?;
                }
            }

            // If the SPARQL carries FROM clauses, allow them only when they
            // target the path ledger (same base) — with an optional
            // time-travel suffix. That gives `--at` callers a working plan
            // at the requested `t` while still rejecting attempts to point
            // explain at a different ledger via FROM. Multi-FROM and FROM
            // NAMED are still routed through the connection-explain path,
            // which itself enforces single-ledger.
            let from_ids = sparql_dataset_ledger_strings(&sparql)
                .unwrap_or_default();
            let has_dataset_clauses = !from_ids.is_empty();
            if has_dataset_clauses {
                refuse_analyze(&span)?;
                let base_path = crate::error::scope_id(&ledger)?;
                for from in &from_ids {
                    let base = crate::error::scope_id(from)?;
                    if base != base_path {
                        set_span_error_code(&span, "error:BadRequest");
                        return Err(ServerError::bad_request(format!(
                            "Ledger mismatch: endpoint ledger is '{ledger}' but SPARQL FROM targets '{from}'"
                        )));
                    }
                }
                if let Some(pin) = &path.pin {
                    explain_from_carries_pin(&sparql, pin).inspect_err(|_| {
                        set_span_error_code(&span, "error:BadRequest");
                    })?;
                }

                let min_t_requirements =
                    collect_sparql_min_t_requirements(headers.min_t, &sparql, Some(&ledger))?;
                await_query_min_t_requirements(state.as_ref(), min_t_requirements).await?;

                // Route through the connection-explain path so the time-travel
                // suffix on FROM <ledger@t:N> drives snapshot selection.
                let result = state
                    .fluree
                    .explain_connection_sparql_with_opts_and_params(
                        &sparql,
                        &crate::routes::policy_auth::bound_governance(headers.identity.as_deref(), &headers)?,
                        params.params.as_ref(),
                    )
                    .await
                    .map_err(ServerError::Api)?;
                tracing::info!(
                    status = "success",
                    query_kind = "sparql",
                    "explain completed (dataset path)"
                );
                return Ok(Json(result));
            }

            let mut min_t_requirements =
                collect_sparql_min_t_requirements(headers.min_t, &sparql, Some(&ledger))?;
            path.merge_pin_min_t(&mut min_t_requirements);
            await_query_min_t_requirements(state.as_ref(), min_t_requirements).await?;

            let ledger_id = ledger.clone();
            let loaded = match load_ledger_or_missing(&state, &ledger_id, &span).await {
                Ok(loaded) => loaded,
                Err(e) => {
                    return Err(explain_refuses_graph_source(&state, &ledger_id, e, &span).await)
                }
            };
            let db = match &path.pin {
                None => fluree_db_api::GraphDb::from_ledger_state(&loaded),
                Some(pin) => state
                    .fluree
                    .db_at(&ledger_id, pin.spec.clone())
                    .await
                    .map_err(ServerError::Api)?,
            };
            let db = crate::routes::policy_auth::wrap_authorized_view(&state, db, &headers).await?;
            let result = if params.analyze {
                // The header's fuel cap, which `/query` applies through its
                // tracker, merged with the text's `# PRAGMA max-fuel` above.
                let mut options = params.execution_options(&state);
                if let Some(max_fuel) = headers.to_tracking_options().max_fuel {
                    options = options.with_max_fuel(max_fuel);
                }
                state
                    .fluree
                    .explain_analyze(&db, sparql.as_str(), options)
                    .await
            } else {
                state
                    .fluree
                    .explain_sparql_with_params(&db, &sparql, params.params.as_ref())
                    .await
            }
            .map_err(ServerError::Api)?;

            tracing::info!(status = "success", query_kind = "sparql", "explain completed");
            return Ok(Json(result));
        }

        // Handle Cypher explain (Content-Type: application/cypher). Same
        // ledger resolution and `$param` envelope handling as the Cypher
        // query path, so the reported plan matches what /query would run.
        if headers.is_cypher_query() {
            refuse_analyze(&span)?;
            if let Some(p) = bearer.0.as_ref() {
                if !credential.is_signed() && !p.can_read(&crate::error::scope_id(&ledger)?) {
                    set_span_error_code(&span, "error:Forbidden");
                    return Err(ServerError::not_found("Ledger not found"));
                }
            }
            let body = credential.body_string()?;
            log_query_text(&body, &state.telemetry_config, &span);
            let (cypher, cypher_params) = fluree_db_api::extract_cypher_envelope(&body);

            let mut min_t_requirements = BTreeMap::new();
            if let Some(min_t) = headers.min_t {
                merge_min_t_requirement(&mut min_t_requirements, &ledger, min_t);
            }
            path.merge_pin_min_t(&mut min_t_requirements);
            await_query_min_t_requirements(state.as_ref(), min_t_requirements).await?;

            let view = match &path.pin {
                None => state.fluree.db_with_default_context(&ledger).await,
                Some(pin) => {
                    state
                        .fluree
                        .db_at_with_default_context(&ledger, pin.spec.clone())
                        .await
                }
            };
            let view = match view {
                Ok(view) => view,
                Err(e) => {
                    return Err(
                        explain_refuses_graph_source(&state, &ledger, ServerError::Api(e), &span)
                            .await,
                    )
                }
            };
            let view = crate::routes::policy_auth::wrap_authorized_view(&state, view, &headers).await?;
            let result = state
                .fluree
                .explain_cypher(&view, &cypher, cypher_params.as_ref())
                .await
                .map_err(ServerError::Api)?;

            tracing::info!(status = "success", query_kind = "cypher", "explain completed");
            return Ok(Json(result));
        }

        // Handle JSON-LD explain (JSON body)
        refuse_analyze(&span)?;
        let mut query_json: JsonValue = credential.body_json()?;
        if should_log_query_text(&state.telemetry_config) {
            if let Ok(query_text) = serde_json::to_string(&query_json) {
                log_query_text(&query_text, &state.telemetry_config, &span);
            }
        }

        let ledger_id = match get_ledger_id(Some(&ledger), &headers, &query_json) {
            Ok(ledger_id) => {
                span.record("ledger_id", ledger_id.as_str());
                ledger_id
            }
            Err(e) => {
                set_span_error_code(&span, "error:BadRequest");
                tracing::warn!(error = %e, "ledger ID mismatch");
                return Err(e);
            }
        };

        // Enforce bearer ledger scope for unsigned requests, before anything
        // is read from the ledger (its graph registry included).
        if let Some(p) = bearer.0.as_ref() {
            if !credential.is_signed() && !p.can_read(&crate::error::scope_id(&ledger)?) {
                set_span_error_code(&span, "error:Forbidden");
                return Err(ServerError::not_found("Ledger not found"));
            }
        }

        // Ledger-scoped endpoint: resolve `from` / `fromNamed` in the path's
        // ledger, rejecting attempts to target a different ledger than the URL,
        // once the path ledger's min-t is met (see `query_ledger`).
        if fluree_db_api::jsonld_names_dataset(&query_json) {
            await_path_ledger_min_t_for_jsonld(&state, &path, &headers, &query_json).await?;
            let registry = scope_registry(&state, &path.id).await?;
            normalize_ledger_scoped_from(&path.id, &registry, &mut query_json)?;
        }
        pin_jsonld_dataset(&path, &mut query_json)?;

        // Inject header values into query opts
        inject_headers_into_query(&mut query_json, &headers);
        enforce_bearer_dataset_scope(&query_json, &bearer, credential.is_signed(), &span)?;

        let min_t_requirements =
            collect_jsonld_min_t_requirements(&headers, &query_json, Some(&ledger_id))?;
        await_query_min_t_requirements(state.as_ref(), min_t_requirements).await?;

        // Bind all policy options to verified authority after header merging.

        crate::routes::policy_auth::apply_authorization_to_opts(&mut query_json, &headers)?;

        // When the body carries a time-travel `from` (or any other dataset
        // feature `normalize_ledger_scoped_from` accepted), delegate to the
        // connection-explain path so the snapshot is resolved at the
        // requested `t`. The default fast path below loads the ledger at
        // HEAD, which would silently drop time-travel — exactly the
        // explain bug the CLI was working around with a hard refusal.
        if requires_dataset_features(&query_json) {
            // Ensure the dataset has a default-graph entry pointing at this
            // ledger if the body named no dataset at all. Mirrors
            // execute_query's dataset routing, including its `fromNamed`
            // carve-out — otherwise explain would plan a default graph the
            // query itself does not have.
            if needs_default_graph_injection(&query_json) {
                if let Some(obj) = query_json.as_object_mut() {
                    obj.insert(
                        "from".to_string(),
                        JsonValue::String(ledger_id.to_string()),
                    );
                }
            }
            let result = state
                .fluree
                .explain_connection_with_opts(&query_json, headers.server_identity.as_ref())
                .await
                .map_err(ServerError::Api)?;
            tracing::info!(
                status = "success",
                query_kind = "jsonld",
                "explain completed (dataset path)"
            );
            return Ok(Json(result));
        }

        let loaded = match load_ledger_or_missing(&state, &ledger_id, &span).await {
            Ok(loaded) => loaded,
            Err(e) => {
                return Err(explain_refuses_graph_source(&state, &ledger_id, e, &span).await)
            }
        };
        let db = fluree_db_api::GraphDb::from_ledger_state(&loaded);
        let db = crate::routes::policy_auth::wrap_jsonld_view(&state, db, &query_json, &headers).await?;
        let result = state
            .fluree
            .explain(&db, &query_json)
            .await
            .map_err(ServerError::Api)?;

        tracing::info!(status = "success", query_kind = "jsonld", "explain completed");
        Ok(Json(result))
    }
    .instrument(span)
    .await
    })
    .await
}

/// Explain plans a SPARQL `FROM`'s own snapshot, so on a pinned ledger path
/// every `FROM` must carry the same pin.
fn explain_from_carries_pin(sparql: &str, pin: &PathPin) -> Result<()> {
    let parsed = fluree_db_sparql::parse_sparql(sparql);
    let Some(ast) = parsed.ast.as_ref() else {
        return Ok(());
    };
    let spec =
        DatasetSpec::from_sparql_ast(ast).map_err(|e| ServerError::bad_request(e.to_string()))?;
    for source in spec.sources() {
        let from = source.written();
        let Some(own) = source.time_spec() else {
            return Err(ServerError::bad_request(format!(
                "SPARQL FROM <{from}> names no time on a ledger path pinned at '@{}'; \
                 repeat the pin on the FROM, or drop the FROM",
                pin.raw
            )));
        };
        pin.reconcile(own, || format!("SPARQL FROM <{from}>"))?;
    }
    Ok(())
}

/// Explain a query plan with ledger as greedy tail segment.
///
/// POST /fluree/explain/<ledger...>
/// GET /fluree/explain/<ledger...>
///
/// This avoids ambiguity when ledger names contain `/`.
pub async fn explain_ledger_tail(
    State(state): State<Arc<AppState>>,
    Path(ledger): Path<String>,
    params: SparqlParams,
    headers: FlureeHeaders,
    bearer: MaybeDataBearer,
    credential: MaybeCredential,
) -> Result<Json<JsonValue>> {
    explain_ledger(
        State(state),
        Path(ledger),
        params,
        headers,
        bearer,
        credential,
    )
    .await
}

/// Whether a JSON-LD query needs the connection execution path: named graphs,
/// several sources, a graph, a time, a history range, or a source that is no
/// ledger address ([`fluree_db_api::jsonld_lane`], reading the keys the
/// engine's parser reads).
pub(crate) fn requires_dataset_features(query: &JsonValue) -> bool {
    fluree_db_api::jsonld_lane(query) == fluree_db_api::JsonLdLane::Dataset
}

fn iri_to_string(iri: &fluree_db_sparql::ast::Iri) -> String {
    use fluree_db_sparql::ast::IriValue;
    match &iri.value {
        IriValue::Full(s) => s.to_string(),
        IriValue::Prefixed { prefix, local } => {
            if prefix.is_empty() {
                format!(":{local}")
            } else {
                format!("{prefix}:{local}")
            }
        }
    }
}

/// Whether a parsed SPARQL query is a graph query (CONSTRUCT / DESCRIBE), whose
/// result is an RDF graph rather than a solution/binding table. Graph queries
/// have no SPARQL-results-JSON / SPARQL-results-XML / AgentJson rendering; their
/// serializations are JSON-LD (default), Turtle, N-Triples and RDF/XML.
fn is_graph_query(ast: Option<&fluree_db_sparql::ast::SparqlAst>) -> bool {
    matches!(
        ast.map(|a| &a.body),
        Some(
            fluree_db_sparql::ast::QueryBody::Construct(_)
                | fluree_db_sparql::ast::QueryBody::Describe(_)
        )
    )
}

/// The byte serialization a SPARQL result gets: for a CONSTRUCT / DESCRIBE, the
/// graph text format `Accept` prefers (JSON-LD stays on the JSON paths). A
/// CONSTRUCT whose template writes into named graphs (`GRAPH` blocks) produces
/// a dataset, so only TriG, N-Quads and JSON-LD can carry it: asking for only
/// a triples format is a `406`. A SELECT / ASK whose `Accept` admits only
/// graph formats is a `406`.
fn sparql_graph_format(
    ast: Option<&fluree_db_sparql::ast::SparqlAst>,
    headers: &FlureeHeaders,
) -> Result<Option<GraphFormat>> {
    let not_json = |f: &GraphFormat| *f != GraphFormat::JsonLd;
    if template_names_graphs(ast) {
        match headers.graph_format(GraphFormat::DATASET) {
            Some(fmt) => Ok(Some(fmt).filter(not_json)),
            None if headers.graph_format(GraphFormat::ALL).is_some() => {
                Err(ServerError::not_acceptable(
                    "this CONSTRUCT template writes into named graphs, which Turtle, \
                     N-Triples and RDF/XML cannot express; accept application/trig, \
                     application/n-quads or application/ld+json",
                ))
            }
            None => Ok(None),
        }
    } else if is_graph_query(ast) {
        Ok(headers.graph_format(GraphFormat::ALL).filter(not_json))
    } else if headers.accepts_only_graph_formats() {
        Err(ServerError::not_acceptable(
            "Turtle, N-Triples and RDF/XML are only available for SPARQL \
             CONSTRUCT/DESCRIBE queries",
        ))
    } else {
        Ok(None)
    }
}

/// Whether a CONSTRUCT's template has `GRAPH` blocks.
fn template_names_graphs(ast: Option<&fluree_db_sparql::ast::SparqlAst>) -> bool {
    matches!(
        ast.map(|a| &a.body),
        Some(fluree_db_sparql::ast::QueryBody::Construct(q))
            if q.template.as_ref().is_some_and(fluree_db_sparql::ast::ConstructTemplate::names_graphs)
    )
}

/// Pick the formatter config and response `Content-Type` for a SPARQL query that
/// returns a JSON body (i.e. not RDF/XML, SPARQL-results XML, delimited, or
/// AgentJson — those are negotiated on their own paths).
///
/// - CONSTRUCT / DESCRIBE produce a graph, which only has a JSON-LD rendering, so
///   they are always formatted as JSON-LD and labelled `application/ld+json`. The
///   formatter coerces graph results to JSON-LD regardless (issue #1274); forcing
///   the config here keeps the chosen format and the `Content-Type` in agreement.
/// - SELECT / ASK keep the SPARQL-results-JSON default unless the client opts into
///   JSON-LD with `Accept: application/ld+json` (see [`FlureeHeaders::wants_jsonld`]).
fn sparql_json_response_format(
    ast: Option<&fluree_db_sparql::ast::SparqlAst>,
    headers: &FlureeHeaders,
) -> (fluree_db_api::FormatterConfig, &'static str) {
    if is_graph_query(ast) || headers.wants_jsonld() {
        (
            fluree_db_api::FormatterConfig::jsonld(),
            "application/ld+json; charset=utf-8",
        )
    } else {
        // SPARQL-results JSON: the builder default for a SPARQL query.
        (
            fluree_db_api::FormatterConfig::sparql_json(),
            "application/json",
        )
    }
}

// ============================================================================
// Time pin in the ledger path (`/query/<ledger>@t:5`)
// ============================================================================

/// The `<ledger...>` tail of a ledger-scoped query route, parsed once.
pub(crate) struct PathLedger {
    /// The ledger's canonical id, plus the graph the path selects if any
    /// (`books` → `books:main`, `urn:fluree:books:dev` → `books:dev`). Loading,
    /// authorization and comparison all read this, never the spelling the path
    /// used, and a pinned request names its ledger exactly as the unpinned one.
    pub(crate) ledger: String,
    pub(crate) id: fluree_db_api::LedgerId,
    /// Read the whole ledger, named graphs included, as of this point.
    pub(crate) pin: Option<PathPin>,
}

pub(crate) struct PathPin {
    /// As written after `@` (`t:5`, `time:2024-01-01T00:00:00Z`, ...).
    pub(crate) raw: String,
    pub(crate) spec: TimeSpec,
}

impl PathLedger {
    pub(crate) fn parse(raw: &str) -> Result<Self> {
        let combined = || {
            ServerError::bad_request(format!(
                "Ledger path '{raw}' combines a time pin with a graph fragment; \
                 select the graph in the query instead"
            ))
        };
        // `<ledger>#g@t:1` splits at `#` first, so its pin would ride inside
        // the fragment. Refuse it as `<ledger>@t:1#g` is refused, rather than
        // read head.
        let fragment = raw.split_once('#').map(|(_, fragment)| fragment);
        if fragment.is_some_and(|f| f.contains('@')) {
            return Err(combined());
        }
        let parsed = fluree_db_api::LedgerRef::parse(raw).map_err(|e| {
            if raw.split('#').next().is_some_and(|base| base.contains('@')) {
                ServerError::bad_request(format!("Invalid time pin in ledger path '{raw}': {e}"))
            } else {
                ServerError::from(e)
            }
        })?;
        if fragment.is_some() && parsed.at().is_some() {
            return Err(combined());
        }
        let ledger = if parsed.graph().is_default() {
            parsed.id().to_string()
        } else {
            format!("{}#{}", parsed.id(), parsed.graph())
        };
        let pin = parsed.at().cloned().map(|spec| {
            // Names cannot contain '@', so with no fragment the pin is
            // everything after the first '@'.
            let (_, at) = raw
                .split_once('@')
                .expect("a parsed pin follows an '@' in the path");
            PathPin {
                raw: at.to_string(),
                spec,
            }
        });
        Ok(Self {
            ledger,
            id: parsed.into_id(),
            pin,
        })
    }

    /// Fold the pin's `t` into the read-after-write wait, as a body `@t:` pin is.
    fn merge_pin_min_t(&self, requirements: &mut BTreeMap<String, i64>) {
        if let Some(PathPin {
            spec: TimeSpec::AtT(t),
            ..
        }) = &self.pin
        {
            merge_min_t_requirement(requirements, &self.ledger, *t);
        }
    }
}

impl PathPin {
    /// A time the query names itself is accepted only when it agrees with the path.
    fn reconcile(&self, own: &TimeSpec, source: impl FnOnce() -> String) -> Result<()> {
        if *own == self.spec {
            return Ok(());
        }
        Err(ServerError::bad_request(format!(
            "Time pin conflict: the ledger path pins '@{}' but {} pins a different time; \
             drop one of them or make them agree",
            self.raw,
            source()
        )))
    }

    /// The pin as JSON-LD source fields. `t` keeps it visible to the min-t wait.
    fn jsonld_field(&self) -> (&'static str, JsonValue) {
        match self.spec {
            TimeSpec::AtT(t) => ("t", JsonValue::from(t)),
            _ => ("at", JsonValue::String(self.raw.clone())),
        }
    }
}

/// The path ledger at its pin, as a dataset: the pinned twin of a query with no
/// dataset clause. A lone default graph keeps `GRAPH ?g` enumerating the
/// ledger's own named graphs (the single-ledger dataset path).
fn pinned_ledger_spec(ledger: &fluree_db_api::LedgerId, pin: &PathPin) -> DatasetSpec {
    DatasetSpec::new().with_default(
        GraphSource::ledger(fluree_db_api::LedgerRef::new(ledger.clone()))
            .with_time(pin.spec.clone()),
    )
}

/// Pin every JSON-LD dataset source that names the path's ledger, so the body
/// reaches the engine as if it had been pinned by hand; a body naming no
/// dataset gets the pinned ledger as its default graph. Run after
/// [`normalize_ledger_scoped_from`].
fn pin_jsonld_dataset(path: &PathLedger, query: &mut JsonValue) -> Result<()> {
    let Some(pin) = &path.pin else {
        return Ok(());
    };
    let Some(obj) = query.as_object_mut() else {
        return Ok(());
    };
    if obj.contains_key("to") || obj.get("opts").and_then(|o| o.get("to")).is_some() {
        return Err(ServerError::bad_request(
            "A history query (`to`) names its own time range and cannot take a \
             time pin in the ledger path",
        ));
    }

    const DATASET_KEYS: [&str; 4] = ["from", "ledger", "fromNamed", "from-named"];
    let mut names_dataset = false;
    let mut pinned = 0;
    for key in DATASET_KEYS {
        if let Some(value) = obj.get_mut(key) {
            names_dataset = true;
            pinned += pin_jsonld_sources(value, key, path, pin)?;
        }
        if let Some(value) = obj.get_mut("opts").and_then(|o| o.get_mut(key)) {
            names_dataset = true;
            pinned += pin_jsonld_sources(value, key, path, pin)?;
        }
    }
    if names_dataset && pinned == 0 {
        return Err(ServerError::bad_request(format!(
            "The ledger path pins '{}@{}', but the query's dataset does not read '{}'",
            path.ledger, pin.raw, path.ledger
        )));
    }

    // A top-level `from` is also what routes the body onto the dataset path.
    if needs_default_graph_injection(query) {
        let (key, value) = pin.jsonld_field();
        if let Some(obj) = query.as_object_mut() {
            let mut from = serde_json::Map::new();
            from.insert("@id".to_string(), JsonValue::String(path.ledger.clone()));
            from.insert(key.to_string(), value);
            obj.insert("from".to_string(), JsonValue::Object(from));
        }
    }
    Ok(())
}

/// Pin the sources in one `from` / `fromNamed` value; returns how many name the
/// path's ledger.
fn pin_jsonld_sources(
    value: &mut JsonValue,
    key: &str,
    path: &PathLedger,
    pin: &PathPin,
) -> Result<usize> {
    let mut pinned = 0;
    match value {
        JsonValue::Array(items) => {
            for item in items {
                pinned += pin_jsonld_source(item, key, path, pin)?;
            }
        }
        // `fromNamed` object form maps aliases to sources.
        JsonValue::Object(map) if matches!(key, "fromNamed" | "from-named") => {
            for item in map.values_mut() {
                pinned += pin_jsonld_source(item, key, path, pin)?;
            }
        }
        other => pinned += pin_jsonld_source(other, key, path, pin)?,
    }
    Ok(pinned)
}

fn pin_jsonld_source(
    source: &mut JsonValue,
    key: &str,
    path: &PathLedger,
    pin: &PathPin,
) -> Result<usize> {
    let invalid = |detail: String| {
        ServerError::bad_request(format!("Invalid time pin in the query's `{key}`: {detail}"))
    };
    // The source when it names the path's ledger. A malformed pin on the
    // path's own ledger is reported as that pin's error.
    let names_path_ledger = |id: &str| -> Result<Option<fluree_db_api::LedgerRef>> {
        match fluree_db_api::LedgerRef::parse(id) {
            Ok(r) => Ok((*r.id() == path.id).then_some(r)),
            Err(e) => match id.split('#').next().and_then(|base| base.split_once('@')) {
                Some((ledger, _))
                    if fluree_db_api::LedgerRef::parse(ledger)
                        .is_ok_and(|r| *r.id() == path.id) =>
                {
                    Err(invalid(e.to_string()))
                }
                _ => Ok(None),
            },
        }
    };
    match source {
        JsonValue::String(id) => {
            let Some(r) = names_path_ledger(id)? else {
                return Ok(0);
            };
            match r.at() {
                Some(own) => {
                    pin.reconcile(own, || format!("the query's `{key}` '{id}'"))?;
                }
                None => {
                    let (field, value) = pin.jsonld_field();
                    let mut obj = serde_json::Map::new();
                    obj.insert("@id".to_string(), JsonValue::String(id.clone()));
                    obj.insert(field.to_string(), value);
                    *source = JsonValue::Object(obj);
                }
            }
            Ok(1)
        }
        JsonValue::Object(obj) => {
            let Some(id) = obj
                .get("@id")
                .or_else(|| obj.get("id"))
                .and_then(JsonValue::as_str)
                .map(str::to_string)
            else {
                return Ok(0);
            };
            let Some(r) = names_path_ledger(&id)? else {
                return Ok(0);
            };
            let mut own: Vec<TimeSpec> = r.at().cloned().into_iter().collect();
            if let Some(t) = obj.get("t") {
                let t = t
                    .as_i64()
                    .ok_or_else(|| invalid(format!("`t` must be an integer, got {t}")))?;
                own.push(TimeSpec::AtT(t));
            }
            if let Some(at) = obj.get("at") {
                let at = at
                    .as_str()
                    .ok_or_else(|| invalid(format!("`at` must be a string, got {at}")))?;
                own.push(TimeSpec::parse_at(at).map_err(|e| invalid(e.to_string()))?);
            }
            for spec in &own {
                pin.reconcile(spec, || format!("the query's `{key}` entry for '{id}'"))?;
            }
            if own.is_empty() {
                let (field, value) = pin.jsonld_field();
                obj.insert(field.to_string(), value);
            }
            Ok(1)
        }
        _ => Ok(0),
    }
}

fn split_graph_fragment(s: &str) -> (&str, Option<&str>) {
    match s.split_once('#') {
        Some((base, frag)) => (base, Some(frag)),
        None => (s, None),
    }
}

fn base_ledger_id(s: &str) -> Result<String> {
    let (no_frag, _frag) = split_graph_fragment(s);
    let (base, _time) = fluree_db_core::ledger_id::split_time_travel_suffix(no_frag)
        .map_err(|e| ServerError::bad_request(format!("Invalid time travel in ledger ref: {e}")))?;
    Ok(base)
}

fn refreshable_ledger_id(s: &str) -> Option<String> {
    if matches!(s, "default" | "txn-meta" | "config") || s.contains("://") || s.starts_with("urn:")
    {
        return None;
    }
    let (no_frag, _frag) = split_graph_fragment(s);
    fluree_db_core::ledger_id::split_time_travel_suffix(no_frag)
        .ok()
        .map(|(base, _time)| base)
        .filter(|base| !base.is_empty())
}

fn refreshable_ledger_id_and_t(s: &str) -> Option<(String, Option<i64>)> {
    if matches!(s, "default" | "txn-meta" | "config") || s.contains("://") || s.starts_with("urn:")
    {
        return None;
    }
    let (no_frag, _frag) = split_graph_fragment(s);
    let (base, time) = fluree_db_core::ledger_id::split_time_travel_suffix(no_frag).ok()?;
    let min_t = match time {
        Some(fluree_db_core::ledger_id::LedgerIdTimeSpec::AtT(t)) => Some(t),
        _ => None,
    };
    if base.is_empty() {
        None
    } else {
        Some((base, min_t))
    }
}

fn collect_refreshable_jsonld_ledgers(query: &JsonValue) -> Vec<String> {
    let mut raw_ids = Vec::new();
    if let Some(from) = query.get("from") {
        collect_ledger_identifiers(from, &mut raw_ids);
    }
    if let Some(named) = query.get("fromNamed").or_else(|| query.get("from-named")) {
        collect_ledger_identifiers(named, &mut raw_ids);
    }
    raw_ids
        .into_iter()
        .filter_map(|id| refreshable_ledger_id(&id))
        .collect()
}

fn parse_non_negative_i64(value: &JsonValue, field: &str) -> Result<i64> {
    let parsed = if let Some(n) = value.as_i64() {
        n
    } else if let Some(s) = value.as_str() {
        s.parse::<i64>().map_err(|_| {
            ServerError::bad_request(format!("{field} must be a non-negative integer"))
        })?
    } else {
        return Err(ServerError::bad_request(format!(
            "{field} must be a non-negative integer"
        )));
    };
    if parsed < 0 {
        return Err(ServerError::bad_request(format!(
            "{field} must be non-negative"
        )));
    }
    Ok(parsed)
}

fn min_t_from_opts(opts: Option<&JsonValue>) -> Result<Option<i64>> {
    let Some(obj) = opts.and_then(JsonValue::as_object) else {
        return Ok(None);
    };
    for key in ["min-t", "min_t", "minT"] {
        if let Some(value) = obj.get(key) {
            return parse_non_negative_i64(value, &format!("opts.{key}")).map(Some);
        }
    }
    Ok(None)
}

fn collect_jsonld_time_min_t(value: &JsonValue, requirements: &mut BTreeMap<String, i64>) {
    match value {
        JsonValue::String(raw) => {
            if let Some((ledger_id, Some(t))) = refreshable_ledger_id_and_t(raw) {
                merge_min_t_requirement(requirements, &ledger_id, t);
            }
        }
        JsonValue::Array(items) => {
            for item in items {
                collect_jsonld_time_min_t(item, requirements);
            }
        }
        JsonValue::Object(obj) => {
            if let Some(raw) = obj
                .get("@id")
                .or_else(|| obj.get("id"))
                .and_then(JsonValue::as_str)
            {
                if let Some((ledger_id, suffix_t)) = refreshable_ledger_id_and_t(raw) {
                    if let Some(t) = obj.get("t").and_then(JsonValue::as_i64).or(suffix_t) {
                        merge_min_t_requirement(requirements, &ledger_id, t);
                    }
                }
            } else {
                for entry in obj.values() {
                    collect_jsonld_time_min_t(entry, requirements);
                }
            }
        }
        _ => {}
    }
}

/// The numeric pins of a JSON-LD body's dataset (`from`, `fromNamed`, `to`),
/// by the ledger each names.
fn collect_jsonld_pin_min_t(query: &JsonValue) -> BTreeMap<String, i64> {
    let mut requirements = BTreeMap::new();
    if let Some(from) = query.get("from") {
        collect_jsonld_time_min_t(from, &mut requirements);
    }
    if let Some(named) = query.get("fromNamed").or_else(|| query.get("from-named")) {
        collect_jsonld_time_min_t(named, &mut requirements);
    }
    if let Some(to) = query.get("to") {
        collect_jsonld_time_min_t(to, &mut requirements);
    }
    requirements
}

pub(crate) fn collect_jsonld_min_t_requirements(
    headers: &FlureeHeaders,
    query: &JsonValue,
    default_ledger: Option<&str>,
) -> Result<BTreeMap<String, i64>> {
    let mut requirements = collect_jsonld_pin_min_t(query);

    let explicit_min_t = min_t_from_opts(query.get("opts"))?.or(headers.min_t);
    if let Some(min_t) = explicit_min_t {
        let mut ledgers = collect_refreshable_jsonld_ledgers(query);
        if ledgers.is_empty() {
            if let Some(ledger_id) = default_ledger {
                ledgers.push(ledger_id.to_string());
            }
        }
        for ledger_id in ledgers {
            merge_min_t_requirement(&mut requirements, &ledger_id, min_t);
        }
    }

    Ok(requirements)
}

pub(crate) fn collect_sparql_min_t_requirements(
    header_min_t: Option<i64>,
    sparql: &str,
    default_ledger: Option<&str>,
) -> Result<BTreeMap<String, i64>> {
    // A min-t requirement can only come from a `Fluree-Min-T` header or an
    // `@t:` snapshot pin in the query. When neither is present there is nothing
    // to collect, so skip the SPARQL parses below — ordinary current-head
    // traffic must not pay the freshness feature's parse cost on every request.
    if header_min_t.is_none() && !sparql.contains("@t:") {
        return Ok(BTreeMap::new());
    }

    let mut requirements = BTreeMap::new();
    let ledger_ids = sparql_dataset_ledger_strings(sparql).unwrap_or_default();

    let parsed = fluree_db_sparql::parse_sparql(sparql);
    if let Some(ast) = parsed.ast.as_ref() {
        let dataset = match &ast.body {
            fluree_db_sparql::ast::QueryBody::Select(q) => q.dataset.as_ref(),
            fluree_db_sparql::ast::QueryBody::Construct(q) => q.dataset.as_ref(),
            fluree_db_sparql::ast::QueryBody::Ask(q) => q.dataset.as_ref(),
            fluree_db_sparql::ast::QueryBody::Describe(q) => q.dataset.as_ref(),
            fluree_db_sparql::ast::QueryBody::Update(_) => None,
        };
        if let Some(dataset) = dataset {
            for iri in dataset
                .default_graphs
                .iter()
                .chain(dataset.named_graphs.iter())
                .chain(dataset.to_graph.iter())
            {
                let raw = iri_to_string(iri);
                if let Some((ledger_id, Some(t))) = refreshable_ledger_id_and_t(&raw) {
                    merge_min_t_requirement(&mut requirements, &ledger_id, t);
                }
            }
        }
    }

    for raw in &ledger_ids {
        if let Some((ledger_id, Some(t))) = refreshable_ledger_id_and_t(raw) {
            merge_min_t_requirement(&mut requirements, &ledger_id, t);
        }
    }

    if let Some(min_t) = header_min_t {
        if ledger_ids.is_empty() {
            match default_ledger {
                Some(ledger_id) => merge_min_t_requirement(&mut requirements, ledger_id, min_t),
                // A read-after-write header with no resolvable ledger would be
                // silently dropped; fail fast instead so the guarantee is never
                // quietly ignored.
                None => {
                    return Err(ServerError::bad_request(
                        "Fluree-Min-T requires a target ledger; add a FROM clause or use a ledger-scoped endpoint",
                    ));
                }
            }
        } else {
            for ledger_id in ledger_ids {
                merge_min_t_requirement(&mut requirements, &ledger_id, min_t);
            }
        }
    }

    Ok(requirements)
}

/// The read-after-write requirement a ledger route waits on before it reads
/// its path ledger's graph registry to resolve the request's dataset.
///
/// Every dataset reference on a ledger route resolves in the path's ledger,
/// so the request's `min-t` (the header, a `# PRAGMA`, or a JSON-LD body's
/// `opts.min-t`), a pinned path, and a numeric pin on the ledger's own
/// address in the dataset (`dataset_pins`, by the ledger each names) are all
/// that ledger's, and only a pin on its own address counts: a graph IRI that
/// also reads as a ledger address (`urn:g1`) names no ledger here. Awaited
/// before the registry is read, a graph the awaited commit registered
/// resolves as that graph rather than as a missing one.
pub(crate) fn path_ledger_min_t(
    path: &PathLedger,
    min_t: Option<i64>,
    dataset_pins: BTreeMap<String, i64>,
) -> BTreeMap<String, i64> {
    let ledger = path.id.as_str();
    let mut requirements = BTreeMap::new();
    for (named, t) in dataset_pins {
        if fluree_db_api::LedgerId::parse(&named).is_ok_and(|id| id == path.id) {
            merge_min_t_requirement(&mut requirements, ledger, t);
        }
    }
    if let Some(min_t) = min_t {
        merge_min_t_requirement(&mut requirements, ledger, min_t);
    }
    if let Some(PathPin {
        spec: TimeSpec::AtT(t),
        ..
    }) = &path.pin
    {
        merge_min_t_requirement(&mut requirements, ledger, *t);
    }
    requirements
}

/// [`path_ledger_min_t`] for a JSON-LD body, awaited. The body's other
/// ledgers (a `fromNamed` naming one) are awaited once its dataset is
/// resolved, from the resolved body; the path ledger's wait is met by then.
pub(crate) async fn await_path_ledger_min_t_for_jsonld(
    state: &AppState,
    path: &PathLedger,
    headers: &FlureeHeaders,
    query: &JsonValue,
) -> Result<()> {
    let min_t = min_t_from_opts(query.get("opts"))?.or(headers.min_t);
    let requirements = path_ledger_min_t(path, min_t, collect_jsonld_pin_min_t(query));
    await_query_min_t_requirements(state, requirements).await
}

/// Resolve a ledger-scoped JSON-LD query's dataset in the path's ledger
/// ([`fluree_db_api::resolve_jsonld_dataset_in_target`], reading the keys the
/// engine's parser reads): a graph of the ledger, named by keyword or IRI,
/// becomes `{"@id": <ledger>, "graph": <graph>}` (a named one keeps its
/// written text as its name), and the ledger's own address in any spelling
/// stays as written. A single `from` must name this ledger (another ledger is
/// a 400); a `from` array and `fromNamed` may also name other ledgers, which
/// stay as written for the dataset to load.
pub(crate) fn normalize_ledger_scoped_from(
    target: &fluree_db_api::LedgerId,
    registry: &ScopeRegistry,
    query: &mut JsonValue,
) -> Result<()> {
    with_graph_lookup(registry, |graphs| {
        fluree_db_api::resolve_jsonld_dataset_in_target(
            query,
            target,
            graphs,
            fluree_db_api::SingleFrom::TargetOnly,
        )
    })
    .map(|_| ())
    .map_err(dataset_reference_error)
}

#[cfg(test)]
mod ledger_scoped_from_tests {
    use super::{
        collect_jsonld_min_t_requirements, collect_sparql_min_t_requirements, get_ledger_id,
        normalize_ledger_scoped_from, refreshable_ledger_id, requires_dataset_features,
        ScopeRegistry,
    };
    use crate::extract::FlureeHeaders;
    use serde_json::json;

    fn id(s: &str) -> fluree_db_api::LedgerId {
        fluree_db_api::LedgerId::parse(s).unwrap()
    }

    /// A loaded ledger's registry holding `graphs`.
    fn registry(graphs: &[&str]) -> ScopeRegistry {
        ScopeRegistry::Fixed(
            graphs
                .iter()
                .zip(3..)
                .map(|(iri, g)| (iri.to_string(), g))
                .collect(),
        )
    }

    #[test]
    fn refreshable_ledger_id_strips_time_and_graph_selectors() {
        assert_eq!(
            refreshable_ledger_id("books:main@t:42#txn-meta").as_deref(),
            Some("books:main")
        );
        assert_eq!(refreshable_ledger_id("books").as_deref(), Some("books"));
        assert!(refreshable_ledger_id("txn-meta").is_none());
        // `config` is a well-known graph selector, not a ledger named "config".
        // Without this arm the twin of the `txn-meta` case above returned
        // `Some("config")` and the refresh path treated a bare
        // `"from": "config"` as a ledger to look up in the nameservice.
        assert!(refreshable_ledger_id("config").is_none());
        assert_eq!(
            refreshable_ledger_id("books:main@t:42#config").as_deref(),
            Some("books:main")
        );
        assert!(refreshable_ledger_id("https://example.org/graph").is_none());
    }

    /// A bare `"from": "config"` on the ledger-scoped endpoint is a graph
    /// selector for THIS ledger, exactly like `"txn-meta"` — not a ledger
    /// named "config" to look up in the nameservice.
    ///
    /// `looks_like_graph_selector_only` already classified it correctly, but by
    /// accident: it fell through to the "no `:`, `@` or `#`" clause rather than
    /// being named. `refreshable_ledger_id` has no such fallback, so the same
    /// string WAS treated as a ledger there. The rewrite below is what makes
    /// `GraphSelector::Config` reachable from the server.
    #[test]
    fn bare_config_from_is_rewritten_as_a_graph_selector() {
        for selector in ["config", "txn-meta", "default"] {
            let mut q = json!({"from": selector, "select": ["?s"], "where": []});
            normalize_ledger_scoped_from(&id("books:main"), &registry(&[]), &mut q)
                .expect("normalize");
            assert_eq!(
                q["from"],
                json!({"@id": "books:main", "graph": selector}),
                "bare \"from\": \"{selector}\" must become a graph selector on this ledger"
            );
        }
    }

    #[test]
    fn jsonld_min_t_requirements_include_header_opts_and_time_pins() {
        let headers = FlureeHeaders {
            min_t: Some(7),
            ..Default::default()
        };
        let q = json!({
            "from": [
                "books:main@t:42",
                {"@id": "users:main", "t": 9}
            ],
            "opts": { "min-t": 11 }
        });

        let requirements =
            collect_jsonld_min_t_requirements(&headers, &q, Some("fallback:main")).unwrap();

        assert_eq!(requirements.get("books:main"), Some(&42));
        assert_eq!(requirements.get("users:main"), Some(&11));
        assert!(!requirements.contains_key("fallback:main"));
    }

    #[test]
    fn jsonld_min_t_header_applies_to_default_ledger() {
        let headers = FlureeHeaders {
            min_t: Some(12),
            ..Default::default()
        };
        let q = json!({ "select": ["*"] });

        let requirements =
            collect_jsonld_min_t_requirements(&headers, &q, Some("books:main")).unwrap();

        assert_eq!(requirements.get("books:main"), Some(&12));
    }

    #[test]
    fn sparql_min_t_requirements_include_header_and_from_t() {
        let headers = FlureeHeaders {
            min_t: Some(15),
            ..Default::default()
        };
        let sparql = "SELECT * FROM <books:main@t:42> WHERE { ?s ?p ?o }";

        let requirements = collect_sparql_min_t_requirements(headers.min_t, sparql, None).unwrap();

        assert_eq!(requirements.get("books:main"), Some(&42));
    }

    #[test]
    fn sparql_min_t_header_without_target_ledger_errors() {
        let sparql = "SELECT * WHERE { ?s ?p ?o }";

        let result = collect_sparql_min_t_requirements(Some(15), sparql, None);

        assert!(result.is_err(), "min-t header with no ledger must error");
    }

    #[test]
    fn sparql_min_t_without_header_or_pin_skips_collection() {
        let sparql = "SELECT * WHERE { ?s ?p ?o }";

        let requirements = collect_sparql_min_t_requirements(None, sparql, None).unwrap();

        assert!(requirements.is_empty());
    }

    #[test]
    fn normalize_from_txn_meta_string_rewrites_to_object() {
        let mut q = json!({"select": ["*"], "from": "txn-meta"});
        normalize_ledger_scoped_from(&id("myledger:main"), &registry(&[]), &mut q).unwrap();
        assert_eq!(
            q.get("from").unwrap(),
            &json!({"@id": "myledger:main", "graph": "txn-meta"})
        );
        assert!(requires_dataset_features(&q));
    }

    #[test]
    fn normalize_from_different_ledger_errors() {
        let mut q = json!({"select": ["*"], "from": "other:main"});
        let err =
            normalize_ledger_scoped_from(&id("myledger:main"), &registry(&[]), &mut q).unwrap_err();
        assert!(err.to_string().contains("Ledger mismatch"));
    }

    /// Every spelling of the path's own ledger stays as written (the dataset
    /// parsers read any spelling); a graph of the ledger, by keyword or IRI and
    /// in `from` or `fromNamed`, names the ledger explicitly; another ledger is
    /// refused whichever key names it (#1982).
    #[test]
    fn scoped_sources_resolve_in_the_paths_ledger() {
        let target = id("b2x:main");
        let reg = registry(&["http://ex.org/g", "urn:ex:doc:1", "urn:x"]);
        for own in [
            "b2x",
            "b2x:main",
            "urn:fluree:b2x:main",
            "b2x@t:1",
            "b2x:main#http://ex.org/g",
            "urn:fluree:b2x:main#config",
        ] {
            let mut q = json!({"from": own});
            normalize_ledger_scoped_from(&target, &reg, &mut q).unwrap();
            assert_eq!(q["from"], json!(own), "{own}");
        }
        for (graph, as_graph) in [
            ("http://ex.org/g", "http://ex.org/g"),
            ("urn:ex:doc:1", "urn:ex:doc:1"),
            ("urn:x", "urn:x"),
            ("config", "config"),
            ("http://ex.org/not-yet", "http://ex.org/not-yet"),
        ] {
            let mut q = json!({"from": graph, "fromNamed": [graph]});
            normalize_ledger_scoped_from(&target, &reg, &mut q).unwrap();
            assert_eq!(
                q["from"],
                json!({"@id": "b2x:main", "graph": as_graph}),
                "{graph}"
            );
            assert_eq!(
                q["fromNamed"],
                json!([{"@id": "b2x:main", "graph": as_graph, "alias": graph}]),
                "{graph}"
            );
        }
        for other in ["other:main", "other", "urn:fluree:other:main#config"] {
            // A single `from` must name this ledger...
            let mut q = json!({ "from": other });
            let err = normalize_ledger_scoped_from(&target, &reg, &mut q).unwrap_err();
            assert!(
                err.to_string().contains("Ledger mismatch"),
                "{other}: {err}"
            );
            // ...while a `from` array and `fromNamed` may name other ledgers too.
            let mut q = json!({ "from": ["b2x", other], "fromNamed": [other] });
            normalize_ledger_scoped_from(&target, &reg, &mut q).unwrap();
            assert_eq!(
                q,
                json!({ "from": ["b2x", other], "fromNamed": [other] }),
                "{other}"
            );
        }
    }

    #[test]
    fn requires_dataset_features_for_time_travel_and_fragment() {
        let q1 = json!({"select": ["*"], "from": "myledger:main@t:1"});
        assert!(requires_dataset_features(&q1));
        let q2 = json!({"select": ["*"], "from": "myledger:main#txn-meta"});
        assert!(requires_dataset_features(&q2));
    }

    /// The routes read a JSON-LD dataset where the engine's parser reads it:
    /// `opts` before the top level. A top-level `from` the parser ignores
    /// cannot vouch for an `opts.from` naming another ledger; an `opts`-only
    /// dataset is resolved in the path's ledger and routed by what it names;
    /// and the connection route's view ledger is the one the parser reads.
    #[test]
    fn the_dataset_is_read_where_the_parser_reads_it() {
        let target = id("b2x:main");
        let reg = registry(&["http://ex.org/g"]);
        let mut q = json!({"from": "b2x", "opts": {"from": "other:main"}});
        let err = normalize_ledger_scoped_from(&target, &reg, &mut q).unwrap_err();
        assert!(err.to_string().contains("Ledger mismatch"), "{err}");

        let mut q = json!({"opts": {"fromNamed": ["http://ex.org/g"]}});
        normalize_ledger_scoped_from(&target, &reg, &mut q).unwrap();
        assert_eq!(
            q["opts"]["fromNamed"],
            json!([{"@id": "b2x:main", "graph": "http://ex.org/g", "alias": "http://ex.org/g"}])
        );
        assert!(requires_dataset_features(&q));
        assert!(!requires_dataset_features(
            &json!({"from": "b2x:main@t:1", "opts": {"from": "b2x"}})
        ));

        let headers = FlureeHeaders::default();
        for (body, ledger) in [
            (json!({"opts": {"from": "a:main"}}), "a:main"),
            (
                json!({"from": "a:main", "opts": {"from": "b:main"}}),
                "b:main",
            ),
            (json!({"from": ["http://ex.org/g", "c@t:1"]}), "c"),
            (
                json!({"fromNamed": {"x": {"@id": "d:dev#config"}}}),
                "d:dev",
            ),
        ] {
            assert_eq!(
                get_ledger_id(None, &headers, &body).unwrap(),
                ledger,
                "{body}"
            );
        }
    }
}

#[cfg(test)]
mod path_pin_tests {
    use super::{pin_jsonld_dataset, PathLedger};
    use fluree_db_api::TimeSpec;
    use serde_json::json;

    #[test]
    fn path_keeps_its_spelling_minus_the_pin() {
        let path = PathLedger::parse("books@t:5").unwrap();
        assert_eq!(path.ledger, "books:main");
        assert_eq!(path.id.as_str(), "books:main");
        let pin = path.pin.unwrap();
        assert_eq!((pin.raw.as_str(), pin.spec), ("t:5", TimeSpec::AtT(5)));

        let path = PathLedger::parse("urn:fluree:books:dev@time:2024-01-01T00:00:00Z").unwrap();
        assert_eq!(path.ledger, "books:dev");
        assert_eq!(
            path.pin.unwrap().spec,
            TimeSpec::AtTime("2024-01-01T00:00:00Z".into())
        );

        let path = PathLedger::parse("books:dev").unwrap();
        assert_eq!(path.ledger, "books:dev");
        assert!(path.pin.is_none());

        // A graph in the path stays with the canonical id.
        let path = PathLedger::parse("urn:fluree:books#txn-meta").unwrap();
        assert_eq!(path.ledger, "books:main#txn-meta");
        assert_eq!(path.id.as_str(), "books:main");

        for bad in ["books@t:x", "books@", "books@t:1#txn-meta"] {
            assert!(PathLedger::parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn opts_from_is_pinned_and_the_dataset_path_is_forced() {
        let path = PathLedger::parse("books@t:5").unwrap();
        let mut q = json!({"select": ["?s"], "where": [], "opts": {"from": "books:main"}});
        pin_jsonld_dataset(&path, &mut q).unwrap();
        assert_eq!(q["opts"]["from"], json!({"@id": "books:main", "t": 5}));
        assert_eq!(q["from"], json!({"@id": "books:main", "t": 5}));
    }

    #[test]
    fn named_sources_of_this_ledger_take_the_pin_and_others_do_not() {
        let path = PathLedger::parse("books@commit:abcdef").unwrap();
        let mut q = json!({
            "fromNamed": ["books#http://ex.org/g", "other:main#http://ex.org/g"],
            "from-named": {"g": {"@id": "books:main", "@graph": "http://ex.org/g"}}
        });
        pin_jsonld_dataset(&path, &mut q).unwrap();
        assert_eq!(
            q["fromNamed"],
            json!([
                {"@id": "books#http://ex.org/g", "at": "commit:abcdef"},
                "other:main#http://ex.org/g"
            ])
        );
        assert_eq!(q["from-named"]["g"]["at"], json!("commit:abcdef"));
        assert!(
            q.get("from").is_none(),
            "fromNamed alone keeps an empty default graph"
        );
    }

    #[test]
    fn an_unreadable_source_time_is_refused() {
        let path = PathLedger::parse("books@t:5").unwrap();
        for from in [
            json!({"@id": "books", "t": "5"}),
            json!({"@id": "books", "at": 5}),
        ] {
            let mut q = json!({ "from": from });
            assert!(pin_jsonld_dataset(&path, &mut q).is_err(), "{from}");
        }
    }
}

/// Delimited format requested by the client (TSV or CSV).
#[derive(Debug, Clone, Copy)]
enum DelimitedFormat {
    Tsv,
    Csv,
}

impl DelimitedFormat {
    fn name(self) -> &'static str {
        match self {
            DelimitedFormat::Tsv => "tsv",
            DelimitedFormat::Csv => "csv",
        }
    }

    /// The format's W3C-profile formatter config.
    fn formatter(self) -> fluree_db_api::FormatterConfig {
        match self {
            DelimitedFormat::Tsv => fluree_db_api::FormatterConfig::tsv(),
            DelimitedFormat::Csv => fluree_db_api::FormatterConfig::csv(),
        }
    }

    /// The response `Content-Type`.
    fn content_type(self) -> &'static str {
        match self {
            DelimitedFormat::Tsv => "text/tab-separated-values; charset=utf-8",
            DelimitedFormat::Csv => "text/csv; charset=utf-8",
        }
    }
}

/// The `Content-Type` of a SPARQL Results XML answer.
const SPARQL_RESULTS_XML: &str = "application/sparql-results+xml; charset=utf-8";

/// A text answer format: one with no JSON body to carry a tracking tally, so
/// a tracked request for one is answered with the text the untracked request
/// gets and the tally in the `x-fdb-*` headers alone.
#[derive(Debug, Clone, Copy)]
enum TextFormat {
    /// CSV or TSV (a solution table).
    Delimited(DelimitedFormat),
    /// SPARQL Results XML (a solution table).
    SparqlXml,
    /// Turtle, N-Triples, RDF/XML, TriG or N-Quads (a CONSTRUCT/DESCRIBE
    /// graph).
    Graph(GraphFormat),
}

impl TextFormat {
    /// The text format a SPARQL request negotiated, if any, in the order the
    /// routes answer them: a graph format, CSV/TSV, SPARQL Results XML.
    fn negotiated(
        graph: Option<GraphFormat>,
        delimited: Option<DelimitedFormat>,
        sparql_xml: bool,
    ) -> Option<Self> {
        graph
            .map(Self::Graph)
            .or(delimited.map(Self::Delimited))
            .or(sparql_xml.then_some(Self::SparqlXml))
    }

    fn formatter(self) -> fluree_db_api::FormatterConfig {
        match self {
            Self::Delimited(fmt) => fmt.formatter(),
            Self::SparqlXml => fluree_db_api::FormatterConfig::sparql_xml(),
            Self::Graph(fmt) => fmt.formatter(),
        }
    }

    fn content_type(self) -> &'static str {
        match self {
            Self::Delimited(fmt) => fmt.content_type(),
            Self::SparqlXml => SPARQL_RESULTS_XML,
            Self::Graph(fmt) => fmt.content_type(),
        }
    }

    /// The format's name, for logs.
    fn label(self) -> &'static str {
        match self {
            Self::Delimited(fmt) => fmt.name(),
            Self::SparqlXml => "sparql-xml",
            Self::Graph(fmt) => fmt.name(),
        }
    }
}

/// A solution-table format (CSV/TSV, SPARQL Results XML) asked of a SPARQL
/// CONSTRUCT/DESCRIBE, whose graph has no such form: a `406`, before the
/// query runs, rather than malformed rows or the formatter's `400` (issue
/// #1274). Tracked or not.
fn refuse_table_format_for_graph_query(
    ast: Option<&fluree_db_sparql::ast::SparqlAst>,
    format: Option<TextFormat>,
) -> Result<()> {
    if !is_graph_query(ast) {
        return Ok(());
    }
    let name = match format {
        Some(TextFormat::Delimited(fmt)) => fmt.name().to_uppercase(),
        Some(TextFormat::SparqlXml) => "SPARQL Results XML".to_string(),
        Some(TextFormat::Graph(_)) | None => return Ok(()),
    };
    Err(ServerError::not_acceptable(format!(
        "{name} is only available for SPARQL SELECT/ASK queries; \
         CONSTRUCT/DESCRIBE return a graph (use the default JSON-LD, \
         Turtle, N-Triples or RDF/XML)"
    )))
}

/// A tracked query's answer in a text format: the text the untracked request
/// gets, with the tally in the `x-fdb-*` headers (a text format has no
/// envelope to carry it) and `extra`.
///
/// Success is reported once the response is built, as for
/// [`tracked_json_response`]. The text is held to the response-size limit
/// as it is written, so an answer past the limit is the response failing:
/// reported as [`response_build_failed`] reports it, not as `error_code`,
/// which names the query failing.
fn tracked_text_response(
    answer: fluree_db_api::Result<fluree_db_api::TrackedText>,
    format: TextFormat,
    extra: HeaderMap,
    span: &tracing::Span,
    error_code: &'static str,
) -> Result<Response> {
    let (text, tally) = answer
        .map_err(|e| match e {
            ApiError::Format(fluree_db_api::FormatError::ResponseTooLarge { .. }) => {
                response_build_failed(span, e)
            }
            e => {
                let server_error = ServerError::Api(e);
                set_span_error_code(span, error_code);
                tracing::error!(error = %server_error, format = format.label(), "tracked query failed");
                server_error
            }
        })?
        .into_parts();
    let mut headers = tally.as_ref().map(tracking_headers).unwrap_or_default();
    headers.extend(extra);
    headers.insert(
        axum::http::header::CONTENT_TYPE,
        axum::http::HeaderValue::from_static(format.content_type()),
    );
    let response = (headers, text.into_bytes()).into_response();
    record_tracker_fields(span, tally.as_ref());
    tracing::info!(
        status = "success",
        tracked = true,
        format = format.label(),
        time = ?tally.as_ref().and_then(|t| t.time.as_deref()),
        fuel = tally.as_ref().and_then(|t| t.fuel)
    );
    Ok(response)
}

/// Record a tracked query's time and fuel on its execution span.
fn record_tracker_fields(span: &tracing::Span, tally: Option<&TrackingTally>) {
    let Some(tally) = tally else { return };
    if let Some(ref time) = tally.time {
        span.record("tracker_time", time.as_str());
    }
    if let Some(fuel) = tally.fuel {
        span.record("tracker_fuel", fuel);
    }
}

/// Check if the client requested a delimited format (TSV or CSV).
fn wants_delimited(headers: &FlureeHeaders) -> Option<DelimitedFormat> {
    if headers.wants_tsv() {
        Some(DelimitedFormat::Tsv)
    } else if headers.wants_csv() {
        Some(DelimitedFormat::Csv)
    } else {
        None
    }
}

/// `result` as TSV/CSV bytes, held to the response-size limit. A formatter
/// error answers as the API reports it (a refused shape or an over-limit
/// answer is the caller's `400`), as the tracked path's does.
fn delimited_bytes(
    result: &fluree_db_api::QueryResult,
    graph: &GraphDb,
    format: DelimitedFormat,
    options: &QueryExecutionOptions,
) -> Result<Vec<u8>> {
    result
        .to_delimited_bytes_within(&graph.snapshot, &format.formatter(), options)
        .map_err(|e| ServerError::Api(ApiError::Format(e)))
}

/// Build an HTTP response with delimited body and appropriate Content-Type.
fn delimited_response(bytes: Vec<u8>, format: DelimitedFormat) -> Response {
    (
        [(axum::http::header::CONTENT_TYPE, format.content_type())],
        bytes,
    )
        .into_response()
}

async fn execute_query(
    state: &AppState,
    ledger_id: &str,
    query_json: &JsonValue,
    delimited: Option<DelimitedFormat>,
) -> Result<Response> {
    // Create execution span
    let span = tracing::debug_span!(
        "query_execute",
        ledger_id = ledger_id,
        query_kind = "jsonld",
        tracker_time = tracing::field::Empty,
        tracker_fuel = tracing::field::Empty,
    );
    async move {
        let span = tracing::Span::current();

        // Check for history query: explicit "to" key indicates history mode
        // History queries must go through the dataset/connection path for correct index selection
        if query_json.get("to").is_some() {
            if let Some(fmt) = delimited {
                return Err(ServerError::not_acceptable(format!(
                    "{} format not supported for history queries",
                    fmt.name().to_uppercase()
                )));
            }
            return execute_history_query(state, ledger_id, query_json, &span).await;
        }

        // Check for dataset features (fromNamed, from array, from object with graph/alias/time)
        // These require the connection execution path for proper dataset handling
        if requires_dataset_features(query_json) {
            if let Some(fmt) = delimited {
                return Err(ServerError::not_acceptable(format!(
                    "{} format not supported for dataset queries",
                    fmt.name().to_uppercase()
                )));
            }
            return execute_dataset_query(state, ledger_id, query_json, &span).await;
        }

        // If identity-based policy enforcement is requested (opts.identity or opts.policy-class),
        // route through the connection path which performs policy lookup and enforcement.
        // The simple GraphDb path does not read opts.identity.
        if has_policy_opts(query_json) {
            if let Some(fmt) = delimited {
                return Err(ServerError::not_acceptable(format!(
                    "{} format not supported for identity-scoped queries",
                    fmt.name().to_uppercase()
                )));
            }
            return execute_dataset_query(state, ledger_id, query_json, &span)
                .await
                .map(IntoResponse::into_response);
        }

        // Load the cached ledger, refreshed against a peer's watermark.
        // The alias may name a mapped graph source (Iceberg, R2RML, SQL, Delta)
        // rather than a ledger; that resolves through the connection/dataset path,
        // which queries it via its source engine instead of loading a ledger
        // (#1369). Resolving a source no query reads as a graph (an index, an
        // unmapped one, one this build has no reader for) is refused with its
        // typed error.
        let ledger = match load_ledger_or_missing(state, ledger_id, &span).await {
            Ok(l) => l,
            Err(e) => {
                // Non-not-found errors (real load failures) propagate unchanged.
                if !matches!(&e, ServerError::Api(api) if api.is_not_found()) {
                    return Err(e);
                }
                // The alias may name a mapped graph source rather than a ledger. A
                // registered one runs through the dataset path (queried via its
                // source engine), and resolving one no query reads as a graph is
                // refused with its typed error; a delimited format on a real
                // source gets the explicit format error (matching the SPARQL
                // handler). A genuinely-missing ledger returns a clean NotFound
                // (404 + NotFound span) instead of being misreported by that path.
                if state.fluree.is_graph_source(ledger_id).await? {
                    if let Some(fmt) = delimited {
                        return Err(ServerError::not_acceptable(format!(
                            "{} format not supported for graph source queries",
                            fmt.name().to_uppercase()
                        )));
                    }
                    return execute_dataset_query(state, ledger_id, query_json, &span).await;
                }
                report_missing_ledger(&span, &e);
                return Err(e);
            }
        };
        let graph = state
            .fluree
            .wrap_policy_defaults(GraphDb::from_ledger_state(&ledger))
            .await?;
        let fluree = &state.fluree;

        // Check if tracking is requested
        if has_tracking_opts(query_json) {
            // CSV/TSV: the text an untracked request gets, with the tally in
            // the headers.
            if let Some(fmt) = delimited {
                let answer = graph
                    .query(fluree.as_ref())
                    .jsonld(query_json)
                    .format(fmt.formatter())
                    .execution_options(query_execution_options(state))
                    .execute_tracked_string()
                    .await;
                return tracked_text_response(
                    answer,
                    TextFormat::Delimited(fmt),
                    HeaderMap::new(),
                    &span,
                    "error:InvalidQuery",
                );
            }
            // Execute tracked query via builder
            let response = match graph
                .query(fluree.as_ref())
                .jsonld(query_json)
                .execution_options(query_execution_options(state))
                .execute_tracked_json()
                .await
            {
                Ok(response) => response,
                Err(e) => {
                    let server_error = ServerError::Api(e);
                    set_span_error_code(&span, "error:InvalidQuery");
                    tracing::error!(error = %server_error, "tracked query failed");
                    return Err(server_error);
                }
            };

            let (response, tally) = tracked_json_response(response, HeaderMap::new(), &span)?;
            // Record tracker fields on the execution span
            record_tracker_fields(&span, tally.as_ref());
            tracing::info!(
                status = "success",
                tracked = true,
                time = ?tally.as_ref().and_then(|t| t.time.as_deref()),
                fuel = tally.as_ref().and_then(|t| t.fuel)
            );
            return Ok(response);
        }

        // Delimited fast path: execute raw query and format as TSV/CSV bytes
        if let Some(fmt) = delimited {
            let options = query_execution_options(state);
            let result = graph
                .query(fluree.as_ref())
                .jsonld(query_json)
                .execution_options(options.clone())
                .execute()
                .await
                .map_err(|e| {
                    let server_error = ServerError::Api(e);
                    set_span_error_code(&span, "error:InvalidQuery");
                    tracing::error!(error = %server_error, "query execution failed");
                    server_error
                })?;

            let row_count = result.row_count();
            let bytes = delimited_bytes(&result, &graph, fmt, &options)?;

            tracing::info!(status = "success", format = fmt.name(), row_count);
            return Ok(delimited_response(bytes, fmt));
        }

        if fluree_db_api::jsonld_requests_result_cache(query_json) {
            let outcome = fluree_db_api::ResultCacheOutcome::new();
            let body = graph
                .query(fluree.as_ref())
                .jsonld(query_json)
                .execution_options(query_execution_options(state))
                .result_cache(&outcome)
                .execute_formatted_json_bytes()
                .await
                .map_err(|e| {
                    let server_error = ServerError::Api(e);
                    set_span_error_code(&span, "error:InvalidQuery");
                    tracing::error!(error = %server_error, "query execution failed");
                    server_error
                })?;
            tracing::info!(status = "success", tracked = false, cache = ?outcome.status());
            let response = (
                [(axum::http::header::CONTENT_TYPE, "application/json")],
                body,
            )
                .into_response();
            return Ok(with_result_cache_header(response, Some(&outcome)));
        }

        // Execute query via builder - formatted JSON-LD output
        let body = match graph
            .query(fluree.as_ref())
            .jsonld(query_json)
            .execution_options(query_execution_options(state))
            .execute_formatted_json_bytes()
            .await
        {
            Ok(body) => {
                tracing::info!(
                    status = "success",
                    tracked = false,
                    response_bytes = body.len()
                );
                body
            }
            Err(e) => {
                let server_error = ServerError::Api(e);
                set_span_error_code(&span, "error:InvalidQuery");
                tracing::error!(error = %server_error, "query execution failed");
                return Err(server_error);
            }
        };
        Ok((
            [(axum::http::header::CONTENT_TYPE, "application/json")],
            body,
        )
            .into_response())
    }
    .instrument(span)
    .await
}

/// The graph registry of a ledger-scoped route's ledger, used to resolve the
/// request's dataset references in the ledger they target, through the table
/// the view path and updates use. Each reference is one lookup in the cached
/// head the route already reads; nothing is copied per request.
pub(crate) enum ScopeRegistry {
    /// The ledger's cached head: its graph names.
    Ledger(fluree_db_api::GraphNames),
    /// A graph source, or a ledger that does not exist: no named graphs.
    Empty,
    /// A fixed table, for unit tests.
    #[cfg(test)]
    Fixed(std::collections::HashMap<String, fluree_db_core::GraphId>),
}

impl ScopeRegistry {
    /// The graph `iri` names in the ledger, if the ledger registers it.
    pub(crate) fn graph_id(&self, iri: &str) -> Option<fluree_db_core::GraphId> {
        match self {
            Self::Ledger(names) => names.assigned_graph_id(iri),
            Self::Empty => None,
            #[cfg(test)]
            Self::Fixed(ids) => ids.get(iri).copied(),
        }
    }
}

/// Run `f` with a borrowed lookup into `registry`.
pub(crate) fn with_graph_lookup<R>(
    registry: &ScopeRegistry,
    f: impl FnOnce(Option<fluree_db_api::GraphLookup<'_>>) -> R,
) -> R {
    f(Some(&|iri: &str| registry.graph_id(iri)))
}

/// The path ledger's [`ScopeRegistry`]: its cached head's graph names, found
/// by the path's id as parsed. Nothing else of the head is read here; the
/// query's own load reads the rest. A proxy-storage peer reads it the same
/// way: its queries load through the same cached handle. A ledger that does
/// not exist (a graph source, or nothing) has no named graphs; any other
/// failure to read the head fails the request, as loading it would.
pub(crate) async fn scope_registry(
    state: &AppState,
    target: &fluree_db_api::LedgerId,
) -> Result<ScopeRegistry> {
    match state.fluree.ledger_handle(target).await {
        Ok(handle) => Ok(ScopeRegistry::Ledger(handle.graph_names().await)),
        Err(e) if e.is_not_found() => Ok(ScopeRegistry::Empty),
        Err(e) => Err(ServerError::Api(e)),
    }
}

/// A dataset reference the route cannot read: the 400 it has always been.
fn dataset_reference_error(e: ApiError) -> ServerError {
    match e {
        ApiError::Query(fluree_db_query::QueryError::InvalidQuery(msg)) => {
            ServerError::bad_request(msg)
        }
        other => ServerError::Api(other),
    }
}

/// Resolve one dataset reference of a ledger-scoped request (a SPARQL `FROM` /
/// `FROM NAMED` IRI after prefix and BASE expansion) in the path's ledger:
/// [`fluree_db_api::resolve_in_target`] against the route's registry.
pub(crate) fn resolve_scoped_reference(
    target: &fluree_db_api::LedgerId,
    registry: &ScopeRegistry,
    written: &str,
) -> Result<fluree_db_api::InTarget> {
    with_graph_lookup(registry, |graphs| {
        fluree_db_api::resolve_in_target(target, graphs, written)
    })
    .map_err(dataset_reference_error)
}

/// The query's dataset clause with its IRIs expanded against the prologue
/// (prefixed names, BASE-relative references), as the embedded API reads it.
pub(crate) fn resolved_sparql_dataset(
    ast: Option<&fluree_db_sparql::SparqlAst>,
) -> Result<Option<fluree_db_sparql::ResolvedDatasetClause>> {
    match ast {
        Some(ast) => fluree_db_sparql::resolve_dataset_clause(ast)
            .map_err(|e| ServerError::bad_request(e.to_string())),
        None => Ok(None),
    }
}

/// Build a `DatasetSpec` from a ledger-scoped SPARQL `FROM`/`FROM NAMED` clause.
///
/// FROM/FROM NAMED select graphs *within this ledger*, each resolved by
/// [`resolve_scoped_reference`]. Shared by `/query` and the streaming endpoint
/// so both interpret FROM identically.
///
/// A dataset clause with `FROM NAMED` but no `FROM` yields an EMPTY default
/// graph (SPARQL 1.1 §13.2), matching `build_within_ledger_dataset_from_ast` on
/// the embedded path. This function is only reached when the query carries a
/// dataset clause, so a query with no `FROM`/`FROM NAMED` at all still reads
/// the ledger's default graph as before.
///
/// `pin` is a time pin from the ledger path: it applies to every source that
/// names no time of its own, and one that does must agree with it.
pub(crate) fn ledger_scoped_sparql_dataset_spec(
    target: &fluree_db_api::LedgerId,
    clause: &fluree_db_sparql::ResolvedDatasetClause,
    pin: Option<&PathPin>,
    registry: &ScopeRegistry,
) -> Result<DatasetSpec> {
    let member = |graph: GraphSel| {
        GraphSource::ledger(fluree_db_api::LedgerRef::new(target.clone()).with_graph(graph))
    };
    let timed = |src: GraphSource, own: Option<TimeSpec>, raw: &str| -> Result<GraphSource> {
        let time = match (own, pin) {
            (Some(own), Some(pin)) => {
                pin.reconcile(&own, || format!("SPARQL FROM <{raw}>"))?;
                Some(own)
            }
            (None, Some(pin)) => Some(pin.spec.clone()),
            (own, None) => own,
        };
        Ok(match time {
            Some(ts) => src.with_time(ts),
            None => src,
        })
    };

    let mut spec = DatasetSpec::new();
    for raw in &clause.default_graphs {
        let scoped = resolve_scoped_reference(target, registry, raw)?;
        spec.default_graphs
            .push(timed(member(scoped.graph), scoped.at, raw)?);
    }
    for raw in &clause.named_graphs {
        let scoped = resolve_scoped_reference(target, registry, raw)?;
        spec.named_graphs.push(timed(
            member(scoped.graph).with_alias(raw.as_ref()),
            scoped.at,
            raw,
        )?);
    }
    Ok(spec)
}

/// Response header carrying a non-fatal advisory about how a request was
/// interpreted. The response body is the normal (successful) result.
///
/// **This is a permanent advisory, not a migration aid, and has no sunset.**
/// It describes a query *shape* whose §13.2 semantics reliably surprise people
/// — naming only named graphs and then writing patterns outside them — which
/// stays just as surprising once the 4.1.4 change is old news. The name is
/// `warning` rather than `deprecation` for that reason: nothing here is going
/// away, and a caller who writes that shape in 4.3 deserves the same nudge as
/// one who wrote it during the upgrade. Clients must treat an unrecognized
/// `x-fdb-warning` as informational and never as an error signal; the status is
/// always the status the request earned on its own.
pub(crate) const X_FDB_WARNING: &str = "x-fdb-warning";

/// Advisory headers for a SPARQL dataset response — empty unless the query
/// names only named graphs while also matching against the default graph.
///
/// `FROM NAMED <g>` with no `FROM` leaves the default graph empty (§13.2), so
/// patterns written outside `GRAPH { }` match nothing. That is correct and
/// permanent behavior, not a transitional state: the advisory fires wherever
/// the shape appears, including the connection-scoped route where §13.2 was
/// already in force before 4.1.4 and nothing changed. What makes it worth
/// saying on the wire is not that the answer *changed* but that this shape
/// fails by returning fewer (often zero) rows under a 200, which is exactly
/// the failure a caller is least likely to notice unaided.
pub(crate) fn dataset_semantics_warning_headers(
    dc: &fluree_db_sparql::ast::DatasetClause,
    ast: Option<&fluree_db_sparql::SparqlAst>,
) -> HeaderMap {
    let mut headers = HeaderMap::new();
    if !dc.default_graphs.is_empty() || dc.named_graphs.is_empty() {
        return headers;
    }
    let reads_default_graph = ast
        .and_then(query_where_pattern)
        .is_some_and(pattern_reads_default_graph);
    if !reads_default_graph {
        return headers;
    }
    headers.insert(
        axum::http::HeaderName::from_static(X_FDB_WARNING),
        axum::http::HeaderValue::from_static(
            "FROM NAMED without FROM leaves the default graph empty (SPARQL 1.1 13.2); \
             patterns outside GRAPH { } match nothing. Add a FROM clause to name a \
             default graph.",
        ),
    );
    headers
}

/// [`dataset_semantics_warning_headers`] for a whole AST, pulling the dataset
/// clause out itself. Used where the caller has an AST but no separate clause
/// (the connection-scoped SPARQL route).
pub(crate) fn sparql_dataset_warning_headers(
    ast: Option<&fluree_db_sparql::SparqlAst>,
) -> HeaderMap {
    use fluree_db_sparql::ast::QueryBody;
    let clause = ast.and_then(|a| match &a.body {
        QueryBody::Select(q) => q.dataset.as_ref(),
        QueryBody::Construct(q) => q.dataset.as_ref(),
        QueryBody::Ask(q) => q.dataset.as_ref(),
        QueryBody::Describe(q) => q.dataset.as_ref(),
        QueryBody::Update(_) => None,
    });
    match clause {
        Some(dc) => dataset_semantics_warning_headers(dc, ast),
        None => HeaderMap::new(),
    }
}

/// Whether a JSON-LD query body needs this endpoint's ledger injected as its
/// default graph.
///
/// Only when the body names no dataset at all. `fromNamed` without `from` is a
/// dataset clause that deliberately leaves the default graph empty (§13.2);
/// injecting there used to give the ledger endpoint a different answer than its
/// own SPARQL surface, and on the connection endpoint it promoted whichever
/// `fromNamed` entry `get_ledger_id` happened to pick into the default graph.
/// Mirrors the guard the connection streaming path already uses.
pub(crate) fn needs_default_graph_injection(query: &JsonValue) -> bool {
    query.get("from").is_none()
        && query.get("fromNamed").is_none()
        && query.get("from-named").is_none()
}

/// The JSON-LD counterpart of [`dataset_semantics_warning_headers`]: warn when
/// a `fromNamed`-only body also carries patterns outside `["graph", ...]`,
/// which the empty default graph matches with nothing. Permanent advisory on
/// the same terms — see [`X_FDB_WARNING`].
pub(crate) fn jsonld_dataset_semantics_warning_headers(query: &JsonValue) -> HeaderMap {
    let mut headers = HeaderMap::new();
    if query.get("from").is_some() {
        return headers;
    }
    if query.get("fromNamed").is_none() && query.get("from-named").is_none() {
        return headers;
    }
    let reads_default_graph = query
        .get("where")
        .is_some_and(jsonld_where_reads_default_graph);
    if !reads_default_graph {
        return headers;
    }
    headers.insert(
        axum::http::HeaderName::from_static(X_FDB_WARNING),
        axum::http::HeaderValue::from_static(
            "fromNamed without from leaves the default graph empty (SPARQL 1.1 13.2); \
             patterns outside [\"graph\", ...] match nothing. Add a \"from\" to name a \
             default graph.",
        ),
    );
    headers
}

/// Whether a JSON-LD `where` value matches against the default graph — i.e. it
/// has a node pattern reached without passing through a `["graph", ...]` form.
///
/// `graph` re-scopes to a named graph and `query` is a sub-SELECT carrying its
/// own `where`; the remaining keywords either bind no triples (`filter`,
/// `bind`, `values`, `unwind`) or wrap patterns that are walked through.
fn jsonld_where_reads_default_graph(where_val: &JsonValue) -> bool {
    match where_val {
        // A bare pattern object is a default-graph node pattern.
        JsonValue::Object(_) => true,
        JsonValue::Array(items) => {
            // `["keyword", ...]` is one clause; anything else is a pattern list.
            match items.first().and_then(JsonValue::as_str) {
                Some(kw) => match kw.to_lowercase().as_str() {
                    "graph" => false,
                    // A sub-SELECT's own `where` is evaluated against the same
                    // dataset, so recurse into it rather than through the form.
                    "query" => items
                        .get(1)
                        .and_then(|q| q.get("where"))
                        .is_some_and(jsonld_where_reads_default_graph),
                    "filter" | "bind" | "values" | "unwind" => false,
                    // optional / union / minus / exists / not-exists /
                    // shortestpath: walk the operand patterns.
                    _ => items[1..].iter().any(jsonld_where_reads_default_graph),
                },
                None => items.iter().any(jsonld_where_reads_default_graph),
            }
        }
        _ => false,
    }
}

/// The top-level WHERE pattern of a query, if it has one.
fn query_where_pattern(
    ast: &fluree_db_sparql::SparqlAst,
) -> Option<&fluree_db_sparql::ast::GraphPattern> {
    use fluree_db_sparql::ast::QueryBody;
    match &ast.body {
        QueryBody::Select(q) => Some(&q.where_clause.pattern),
        QueryBody::Construct(q) => Some(&q.where_clause.pattern),
        QueryBody::Ask(q) => Some(&q.where_clause.pattern),
        QueryBody::Describe(q) => q.where_clause.as_ref().map(|w| &w.pattern),
        QueryBody::Update(_) => None,
    }
}

/// Whether a pattern matches against the dataset's default graph — i.e. it has
/// a triple/path leaf reached without passing through a `GRAPH { }` block.
///
/// `GRAPH` re-scopes its body to a named graph and `SERVICE` evaluates
/// remotely, so neither reads the local default graph; everything else is
/// walked through. FILTER/BIND/VALUES bind no triples and are not leaves.
fn pattern_reads_default_graph(pattern: &fluree_db_sparql::ast::GraphPattern) -> bool {
    use fluree_db_sparql::ast::GraphPattern as P;
    match pattern {
        P::Bgp { patterns, .. } => !patterns.is_empty(),
        P::Path { .. } | P::AnnotationTarget { .. } => true,
        P::Group { patterns, .. } => patterns.iter().any(pattern_reads_default_graph),
        P::Optional { pattern, .. } => pattern_reads_default_graph(pattern),
        P::Union { left, right, .. } | P::Minus { left, right, .. } => {
            pattern_reads_default_graph(left) || pattern_reads_default_graph(right)
        }
        P::SubSelect { query, .. } => pattern_reads_default_graph(&query.pattern),
        P::Graph { .. } | P::Service { .. } => false,
        P::Filter { .. } | P::Bind { .. } | P::Values { .. } => false,
    }
}

async fn execute_cypher_ledger(
    state: &AppState,
    path: &PathLedger,
    cypher: &str,
    identity: Option<&str>,
    headers: &FlureeHeaders,
    span: &tracing::Span,
) -> Result<Response> {
    let ledger_id = path.ledger.as_str();
    let (cypher, params) = fluree_db_api::extract_cypher_envelope(cypher);

    // Build policy options from the resolved identity + headers. Cypher has no
    // body `opts` block, so headers are the only transport for `policy-class`,
    // `policy`, `policy-values`, and `default-allow` (same as SPARQL).
    let qc_opts = crate::routes::policy_auth::bound_governance(identity, headers)?;

    // The id may name a graph source: Cypher reads one as it does a ledger.
    let spec = path
        .pin
        .as_ref()
        .map_or(TimeSpec::Latest, |pin| pin.spec.clone());
    let view = state
        .fluree
        .db_with_default_context_or_graph_source(ledger_id, spec)
        .await
        .map_err(ServerError::Api)?;
    // Wrap the view with policy when any policy input is present (identity,
    // policy-class, inline policy, etc.), so restricted data is filtered.
    let view = if qc_opts.has_any_policy_inputs() {
        state
            .fluree
            .wrap_policy(view, &qc_opts)
            .await
            .map_err(ServerError::Api)?
    } else {
        state.fluree.wrap_policy_defaults(view).await?
    };

    let options = query_execution_options(state);
    let result = state
        .fluree
        .query_cypher_with_options(&view, &cypher, params.as_ref(), &options)
        .await
        .map_err(|e| {
            set_span_error_code(span, "error:InvalidQuery");
            ServerError::Api(e)
        })?;
    // Cypher defaults to cypher-json (Neo4j-compatible, native scalars);
    // `Accept: application/ld+json` opts into the RDF JSON-LD form.
    let (json, content_type) = if headers.wants_jsonld() {
        (
            result
                .to_jsonld_async(view.as_graph_db_ref())
                .await
                .map_err(|e| ServerError::Api(e.into()))?,
            "application/ld+json; charset=utf-8",
        )
    } else {
        (
            result
                .to_cypher_json_async(view.as_graph_db_ref())
                .await
                .map_err(|e| ServerError::Api(e.into()))?,
            "application/vnd.fluree.cypher+json; charset=utf-8",
        )
    };
    let body = options.json_text(&json).map_err(ServerError::Api)?;
    tracing::info!(
        status = "success",
        query_kind = "cypher",
        response_bytes = body.len()
    );
    Ok(([(axum::http::header::CONTENT_TYPE, content_type)], body).into_response())
}

/// The ledger endpoint's SPARQL dataset, policy-wrapped when the request
/// carries policy. `default_context_ledger` attaches that ledger's stored
/// default context to the default graph.
async fn ledger_dataset_view(
    state: &AppState,
    spec: &DatasetSpec,
    qc_opts: &fluree_db_api::GovernanceOptions,
    default_context_ledger: Option<&str>,
) -> Result<fluree_db_api::DataSetDb> {
    let mut dataset = if qc_opts.has_any_policy_inputs() {
        state
            .fluree
            .build_dataset_view_with_policy(spec, qc_opts)
            .await
    } else {
        state
            .fluree
            .build_dataset_view_as(spec, qc_opts.server_identity.as_ref())
            .await
    }
    .map_err(ServerError::Api)?;
    if let (Some(ledger_id), Some(view)) = (default_context_ledger, dataset.default.first_mut()) {
        *view = attach_default_context_to_graph(state, ledger_id, view.clone(), true).await?;
    }
    Ok(dataset)
}

/// Execute a SPARQL query against a specific ledger and return result
async fn execute_sparql_ledger(
    state: &AppState,
    path: &PathLedger,
    sparql: &str,
    parsed: Arc<fluree_db_api::SparqlParse>,
    delimited: Option<DelimitedFormat>,
    headers: &FlureeHeaders,
    params: &SparqlParams,
) -> Result<Response> {
    let use_default_context = params.default_context;
    let (ledger_id, pin) = (path.ledger.as_str(), path.pin.as_ref());
    // Create span for peer mode loading
    let span = tracing::debug_span!(
        "sparql_execute",
        ledger_id = ledger_id,
        tracker_time = tracing::field::Empty,
        tracker_fuel = tracing::field::Empty,
    );
    async move {
        let span = tracing::Span::current();
        // The request's one parse, for routing below and for execution: each
        // execution option set hands it to the run.
        let execution = || {
            params
                .bind(query_execution_options(state).with_rdf_list_view(headers.rdf_list_view))
                .with_sparql_parse(std::sync::Arc::clone(&parsed))
        };

        // If the SPARQL includes FROM/FROM NAMED, interpret them as dataset clauses
        // selecting named graphs *within this ledger* (multi-named-graph support).
        //
        // - `FROM <ledger>` selects the default graph (ledger is optional in this route).
        // - `FROM <txn-meta>` selects the txn-meta graph within this ledger.
        // - `FROM <graphIRI>` selects the named graph IRI within this ledger.
        // - `FROM NAMED <graphIRI>` makes that named graph available via GRAPH <graphIRI>.
        //
        // If a FROM IRI looks like another ledger ID, reject with a ledger mismatch error.
        let dataset_clause = parsed.ast().and_then(|ast| match &ast.body {
            fluree_db_sparql::ast::QueryBody::Select(q) => q.dataset.as_ref(),
            fluree_db_sparql::ast::QueryBody::Construct(q) => q.dataset.as_ref(),
            fluree_db_sparql::ast::QueryBody::Ask(q) => q.dataset.as_ref(),
            fluree_db_sparql::ast::QueryBody::Describe(q) => q.dataset.as_ref(),
            fluree_db_sparql::ast::QueryBody::Update(_) => None,
        });

        let has_dataset_clause = dataset_clause
            .map(|d| !d.default_graphs.is_empty() || !d.named_graphs.is_empty() || d.to_graph.is_some())
            .unwrap_or(false);
        // A time pin in the path reads through the dataset path, which is where
        // a pinned ledger loads (as it does for `FROM <ledger@t:N>`).
        let dataset_lane = has_dataset_clause || pin.is_some();

        // Build GovernanceOptions from the resolved identity plus header-supplied
        // policy fields. SPARQL has no body `opts` block, so headers are the only
        // transport for `policy-class`, `policy`, `policy-values`, and `default-allow`.
        let qc_opts = crate::routes::policy_auth::bound_governance(headers.identity.as_deref(), headers).inspect_err(|e| {
            set_span_error_code(&span, "error:BadRequest");
            tracing::warn!(error = %e, "invalid fluree-policy-values header");
        })?;

        let graph_format = sparql_graph_format(parsed.ast(), headers)?;
        let wants_sparql_xml = graph_format.is_none() && headers.wants_sparql_results_xml();
        let delimited = delimited.filter(|_| graph_format.is_none());

        // Formatter config + Content-Type for the JSON response paths below.
        // CONSTRUCT/DESCRIBE always render as JSON-LD; SELECT/ASK opt in via
        // `Accept: application/ld+json` (issue #1274). XML / delimited / AgentJson
        // are negotiated separately on their own branches and ignore this.
        let (json_fmt_config, json_content_type) =
            sparql_json_response_format(parsed.ast(), headers);

        // Policy-scoped queries (identity or explicit policy inputs) without a
        // dataset clause go through the connection path (returns pre-formatted
        // JSON). Dataset-clause queries with policy are handled in the dataset
        // branch below via build_dataset_view_with_policy.
        if qc_opts.has_any_policy_inputs() && !dataset_lane {
            if wants_sparql_xml {
                return Err(ServerError::not_acceptable(
                    "SPARQL Results XML is not supported for identity-scoped SPARQL queries"
                        .to_string(),
                ));
            }
            if let Some(fmt) = delimited {
                return Err(ServerError::not_acceptable(format!(
                    "{} format not supported for identity-scoped SPARQL queries",
                    fmt.name().to_uppercase()
                )));
            }
            maybe_refresh_ledger_for_query(state, ledger_id).await;
            let view = state.fluree.db_with_policy(ledger_id, &qc_opts).await
                .inspect_err(|_| { set_span_error_code(&span, "error:QueryFailed"); })?;
            let view = attach_default_context_to_graph(state, ledger_id, view, use_default_context)
                .await?;
            // Tracked: the tally in the headers of a graph text format, the
            // tracked response around a JSON answer, as on the other lanes.
            if headers.has_tracking() {
                let builder = view
                    .query(state.fluree.as_ref())
                    .sparql(sparql)
                    .tracking(headers.to_tracking_options())
                    .execution_options(execution());
                if let Some(fmt) = graph_format {
                    let answer = builder.format(fmt.formatter()).execute_tracked_string().await;
                    return tracked_text_response(
                        answer,
                        TextFormat::Graph(fmt),
                        HeaderMap::new(),
                        &span,
                        "error:QueryFailed",
                    );
                }
                let response = builder
                    .format(json_fmt_config.clone())
                    .execute_tracked_json()
                    .await
                    .map_err(|e| {
                    let server_error = ServerError::Api(e);
                    set_span_error_code(&span, "error:QueryFailed");
                    tracing::error!(error = %server_error, "tracked identity-scoped SPARQL query failed");
                    server_error
                })?;
                let (response, tally) = tracked_json_response(response, HeaderMap::new(), &span)?;
                record_tracker_fields(&span, tally.as_ref());
                tracing::info!(
                    status = "success",
                    tracked = true,
                    time = ?tally.as_ref().and_then(|t| t.time.as_deref()),
                    fuel = tally.as_ref().and_then(|t| t.fuel)
                );
                return Ok(response);
            }
            if let Some(fmt) = graph_format {
                let body = view
                    .query(state.fluree.as_ref())
                    .sparql(sparql)
                    .format(fmt.formatter())
                    .execution_options(execution())
                    .execute_formatted_string()
                    .await
                    .inspect_err(|_| {
                        set_span_error_code(&span, "error:QueryFailed");
                    })?;
                return Ok((
                    [(axum::http::header::CONTENT_TYPE, fmt.content_type())],
                    body.into_bytes(),
                )
                    .into_response());
            }
            let body = view.query(state.fluree.as_ref())
                .sparql(sparql)
                .format(json_fmt_config.clone())
                .execution_options(execution())
                .execute_formatted_json_bytes()
                .await
                .inspect_err(|_| {
                    set_span_error_code(&span, "error:QueryFailed");
                })?;
            return Ok(([(axum::http::header::CONTENT_TYPE, json_content_type)], body).into_response());
        }

        // Ledger-scoped SPARQL with dataset clauses (FROM/FROM NAMED) or a pinned
        // path: build a dataset of graphs within this ledger and execute as a
        // dataset query.
        if dataset_lane {
            if let Some(fmt) = delimited {
                return Err(ServerError::not_acceptable(format!(
                    "{} format not supported for SPARQL dataset clauses or a time-pinned \
                     ledger path on the ledger endpoint",
                    fmt.name().to_uppercase()
                )));
            }

            let dc = dataset_clause.filter(|_| has_dataset_clause);
            if dc.is_some_and(|dc| dc.to_graph.is_some()) {
                return Err(ServerError::bad_request(
                    "SPARQL history range (FROM <...> TO <...>) is not supported on the ledger-scoped endpoint; use /fluree/query instead",
                ));
            }

            // Ensure the head is fresh before time-travel view loading.
            // The URL alias may name a graph source rather than a ledger; a graph
            // source is a genesis view with no ledger head to refresh, so a clean
            // not-found there is expected — let the dataset build resolve it (it
            // already supports graph sources via `load_view_from_source`). A
            // genuinely-missing ledger still propagates its not-found.
            if let Err(e) = load_ledger_or_missing(state, ledger_id, &span).await {
                let is_not_found = matches!(&e, ServerError::Api(api) if api.is_not_found());
                if !(is_not_found && state.fluree.is_graph_source(ledger_id).await?)
                {
                    report_missing_ledger(&span, &e);
                    return Err(e);
                }
            }

            let spec = match (dc, pin) {
                (Some(_), _) => {
                    let clause = resolved_sparql_dataset(parsed.ast())?
                        .ok_or_else(|| ServerError::bad_request("Invalid SPARQL dataset clause"))?;
                    let registry = scope_registry(state, &path.id).await?;
                    ledger_scoped_sparql_dataset_spec(&path.id, &clause, pin, &registry)?
                }
                (None, Some(pin)) => pinned_ledger_spec(&path.id, pin),
                (None, None) => {
                    return Err(ServerError::bad_request("Invalid SPARQL dataset clause"));
                }
            };
            let warn_headers = dc
                .map(|dc| dataset_semantics_warning_headers(dc, parsed.ast()))
                .unwrap_or_default();
            // A pinned query with no dataset clause stands in for the
            // single-graph path, which honours `default-context`.
            let default_context_ledger =
                (use_default_context && dc.is_none()).then_some(ledger_id);

            let text_format = TextFormat::negotiated(graph_format, None, wants_sparql_xml);
            refuse_table_format_for_graph_query(parsed.ast(), text_format)?;

            // Tracked dataset query: if tracking headers are present, use tracked path
            if headers.has_tracking() {
                let tracking_opts = headers.to_tracking_options();
                let dataset =
                    ledger_dataset_view(state, &spec, &qc_opts, default_context_ledger).await?;
                let builder = dataset
                    .query(state.fluree.as_ref())
                    .sparql(sparql)
                    .tracking(tracking_opts)
                    .execution_options(execution());
                // SPARQL Results XML, Turtle, N-Triples, ...: the text an
                // untracked request gets, with the tally in the headers.
                if let Some(text) = text_format {
                    let answer = builder.format(text.formatter()).execute_tracked_string().await;
                    return tracked_text_response(
                        answer,
                        text,
                        warn_headers,
                        &span,
                        "error:QueryFailed",
                    );
                }
                let response = builder
                    .format(json_fmt_config.clone())
                    .execute_tracked_json()
                    .await;
                let response = match response {
                    Ok(r) => r,
                    Err(e) => {
                        let server_error = ServerError::Api(e);
                        set_span_error_code(&span, "error:QueryFailed");
                        tracing::error!(error = %server_error, "tracked SPARQL dataset query failed");
                        return Err(server_error);
                    }
                };

                let (response, tally) = tracked_json_response(response, warn_headers, &span)?;
                tracing::info!(
                    status = "success",
                    tracked = true,
                    time = ?tally.as_ref().and_then(|t| t.time.as_deref()),
                    fuel = tally.as_ref().and_then(|t| t.fuel)
                );
                return Ok(response);
            }

            // SPARQL Results XML: execute and format as XML string (SELECT/ASK
            // only; a CONSTRUCT/DESCRIBE was refused above).
            if wants_sparql_xml {
                let dataset =
                    ledger_dataset_view(state, &spec, &qc_opts, default_context_ledger).await?;
                let xml = dataset
                    .query(state.fluree.as_ref())
                    .sparql(sparql)
                    .format(fluree_db_api::FormatterConfig::sparql_xml())
                    .execution_options(execution())
                    .execute_formatted_string()
                    .await
                    .map_err(ServerError::Api)?;
                return Ok((
                    warn_headers,
                    [(axum::http::header::CONTENT_TYPE, SPARQL_RESULTS_XML)],
                    xml.into_bytes(),
                )
                    .into_response());
            }

            // Turtle / N-Triples / RDF/XML: a CONSTRUCT/DESCRIBE graph
            if let Some(fmt) = graph_format {
                let dataset =
                    ledger_dataset_view(state, &spec, &qc_opts, default_context_ledger).await?;
                let body = dataset
                    .query(state.fluree.as_ref())
                    .sparql(sparql)
                    .format(fmt.formatter())
                    .execution_options(execution())
                    .execute_formatted_string()
                    .await
                    .map_err(ServerError::Api)?;
                return Ok((
                    warn_headers,
                    [(axum::http::header::CONTENT_TYPE, fmt.content_type())],
                    body.into_bytes(),
                )
                    .into_response());
            }

            // AgentJson: dataset query with agent-optimized envelope
            if headers.wants_agent_json() {
                if is_graph_query(parsed.ast()) {
                    return Err(ServerError::not_acceptable(
                        "AgentJson is not available for SPARQL CONSTRUCT/DESCRIBE queries; \
                         use the default JSON-LD, Turtle, N-Triples or RDF/XML"
                            .to_string(),
                    ));
                }
                let from_count = dc.map_or(0, |dc| dc.default_graphs.len());
                let agent_ctx = fluree_db_api::AgentJsonContext {
                    sparql_text: Some(sparql.to_string()),
                    from_count,
                    iso_timestamp: Some(chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)),
                    binds_params: params.binds_params(),
                    ..Default::default()
                };
                let mut config = fluree_db_api::FormatterConfig::agent_json()
                    .with_agent_json_context(agent_ctx);
                if let Some(max_bytes) = headers.max_bytes() {
                    config = config.with_max_bytes(max_bytes);
                }
                let dataset =
                    ledger_dataset_view(state, &spec, &qc_opts, default_context_ledger).await?;
                let body = dataset
                    .query(state.fluree.as_ref())
                    .sparql(sparql)
                    .format(config)
                    .execution_options(execution())
                    .execute_formatted_json_bytes()
                    .await
                    .map_err(ServerError::Api)?;
                let content_type = "application/vnd.fluree.agent+json; charset=utf-8";
                return Ok((
                    warn_headers,
                    [(axum::http::header::CONTENT_TYPE, content_type)],
                    body,
                )
                    .into_response());
            }

            let dataset =
                ledger_dataset_view(state, &spec, &qc_opts, default_context_ledger).await?;
            let body = dataset
                .query(state.fluree.as_ref())
                .sparql(sparql)
                .format(json_fmt_config.clone())
                .execution_options(execution())
                .execute_formatted_json_bytes()
                .await
                .map_err(ServerError::Api)?;

            return Ok((
                warn_headers,
                [(axum::http::header::CONTENT_TYPE, json_content_type)],
                body,
            )
                .into_response());
        }

        // Shared storage mode: use load_ledger_or_missing with freshness checking.
        // The alias may name a graph source (Iceberg/R2RML) rather than a ledger;
        // on a clean not-found, resolve it through the graph-source-aware single
        // target path (`graph().query()` auto-enables R2RML), which queries it via
        // its source engine (#1369). Mirrors the JSON-LD `execute_query` ->
        // `execute_dataset_query` fallback. Graph sources support JSON output only.
        let ledger = match load_ledger_or_missing(state, ledger_id, &span).await {
            Ok(ledger) => ledger,
            Err(e) => {
                // Non-not-found errors (real load failures) were reported by the loader.
                if !matches!(&e, ServerError::Api(api) if api.is_not_found()) {
                    return Err(e);
                }
                // As in execute_query: resolve the alias as a graph source; only a
                // registered source reports the JSON-only format errors before
                // running via the R2RML-aware single-target path. A genuinely-
                // missing ledger returns a clean NotFound.
                if state.fluree.is_graph_source(ledger_id).await? {
                    if wants_sparql_xml || graph_format.is_some() {
                        return Err(ServerError::not_acceptable(
                            "Only JSON output is supported for graph source queries".to_string(),
                        ));
                    }
                    if let Some(fmt) = delimited {
                        return Err(ServerError::not_acceptable(format!(
                            "{} format not supported for graph source queries",
                            fmt.name().to_uppercase()
                        )));
                    }
                    // Tracked: the tracked response and its `x-fdb-*` headers,
                    // as on a ledger's lanes.
                    if headers.has_tracking() {
                        let response = state
                            .fluree
                            .graph(ledger_id)
                            .query()
                            .sparql(sparql)
                            .format(json_fmt_config.clone())
                            .tracking(headers.to_tracking_options())
                            .execution_options(execution())
                            .execute_tracked_json()
                            .await
                            .map_err(|e| {
                                set_span_error_code(&span, "error:QueryFailed");
                                ServerError::Api(e)
                            })?;
                        let (response, tally) =
                            tracked_json_response(response, HeaderMap::new(), &span)?;
                        record_tracker_fields(&span, tally.as_ref());
                        tracing::info!(
                            status = "success",
                            graph_source = true,
                            tracked = true,
                            time = ?tally.as_ref().and_then(|t| t.time.as_deref()),
                            fuel = tally.as_ref().and_then(|t| t.fuel)
                        );
                        return Ok(response);
                    }
                    let body = state
                        .fluree
                        .graph(ledger_id)
                        .query()
                        .sparql(sparql)
                        .format(json_fmt_config.clone())
                        .execution_options(execution())
                        .execute_formatted_json_bytes()
                        .await
                        .map_err(|e| {
                            set_span_error_code(&span, "error:QueryFailed");
                            ServerError::Api(e)
                        })?;
                    tracing::info!(
                        status = "success",
                        graph_source = true,
                        response_bytes = body.len()
                    );
                    return Ok((
                        [(axum::http::header::CONTENT_TYPE, json_content_type)],
                        body,
                    )
                        .into_response());
                }
                report_missing_ledger(&span, &e);
                return Err(e);
            }
        };
        let graph = attach_default_context_to_graph(
            state,
            ledger_id,
            GraphDb::from_ledger_state(&ledger),
            use_default_context,
        )
        .await?;
        let graph = state.fluree.wrap_policy_defaults(graph).await?;
        let fluree = &state.fluree;
        let result_cache = headers
            .wants_result_cache()
            .then(fluree_db_api::ResultCacheOutcome::new);

        let text_format = TextFormat::negotiated(graph_format, delimited, wants_sparql_xml);
        refuse_table_format_for_graph_query(parsed.ast(), text_format)?;

        // Tracked SPARQL: if tracking headers are present, use tracked execution path
        if headers.has_tracking() {
            let tracking_opts = headers.to_tracking_options();
            let builder = graph
                .query(fluree.as_ref())
                .sparql(sparql)
                .tracking(tracking_opts)
                .execution_options(execution());
            // CSV/TSV, SPARQL Results XML, Turtle, N-Triples, ...: the text an
            // untracked request gets, with the tally in the headers.
            if let Some(text) = text_format {
                let answer = builder.format(text.formatter()).execute_tracked_string().await;
                return tracked_text_response(
                    answer,
                    text,
                    HeaderMap::new(),
                    &span,
                    "error:InvalidQuery",
                );
            }
            let response = match builder
                .format(json_fmt_config.clone())
                .execute_tracked_json()
                .await
            {
                Ok(response) => response,
                Err(e) => {
                    let server_error = ServerError::Api(e);
                    set_span_error_code(&span, "error:InvalidQuery");
                    tracing::error!(error = %server_error, "tracked SPARQL query failed");
                    return Err(server_error);
                }
            };

            let (response, tally) = tracked_json_response(response, HeaderMap::new(), &span)?;
            // Record tracker fields on the execution span
            record_tracker_fields(&span, tally.as_ref());
            tracing::info!(
                status = "success",
                tracked = true,
                time = ?tally.as_ref().and_then(|t| t.time.as_deref()),
                fuel = tally.as_ref().and_then(|t| t.fuel)
            );
            return Ok(response);
        }

        // Delimited fast path: execute raw query and format as TSV/CSV bytes
        // (a CONSTRUCT/DESCRIBE was refused above).
        if let Some(fmt) = delimited {
            let options = execution();
            let result = graph
                .query(fluree.as_ref())
                .sparql(sparql)
                .execution_options(options.clone())
                .execute()
                .await
                .map_err(|e| {
                    set_span_error_code(&span, "error:InvalidQuery");
                    tracing::error!(error = %e, "SPARQL query execution failed");
                    ServerError::Api(e)
                })?;

            let row_count = result.row_count();
            let bytes = delimited_bytes(&result, &graph, fmt, &options)?;

            tracing::info!(status = "success", format = fmt.name(), row_count);
            return Ok(delimited_response(bytes, fmt));
        }

        // SPARQL Results XML: execute and format as XML string (SELECT/ASK
        // only; a CONSTRUCT/DESCRIBE was refused above).
        if wants_sparql_xml {
            let builder = graph
                .query(fluree.as_ref())
                .sparql(sparql)
                .format(fluree_db_api::FormatterConfig::sparql_xml())
                .execution_options(execution());
            let builder = match &result_cache {
                Some(outcome) => builder.result_cache(outcome),
                None => builder,
            };
            let xml = builder
                .execute_formatted_string()
                .await
                .inspect_err(|_| {
                    set_span_error_code(&span, "error:QueryFailed");
                })
                .map_err(ServerError::Api)?;
            let response = (
                [(axum::http::header::CONTENT_TYPE, SPARQL_RESULTS_XML)],
                xml.into_bytes(),
            )
                .into_response();
            return Ok(with_result_cache_header(response, result_cache.as_ref()));
        }

        // Turtle / N-Triples / RDF/XML: a CONSTRUCT/DESCRIBE graph
        if let Some(fmt) = graph_format {
            let builder = graph
                .query(fluree.as_ref())
                .sparql(sparql)
                .format(fmt.formatter())
                .execution_options(execution());
            let builder = match &result_cache {
                Some(outcome) => builder.result_cache(outcome),
                None => builder,
            };
            let body = builder
                .execute_formatted_string()
                .await
                .inspect_err(|_| {
                    set_span_error_code(&span, "error:QueryFailed");
                })
                .map_err(ServerError::Api)?;
            let response = (
                [(axum::http::header::CONTENT_TYPE, fmt.content_type())],
                body.into_bytes(),
            )
                .into_response();
            return Ok(with_result_cache_header(response, result_cache.as_ref()));
        }

        // AgentJson: execute with agent-optimized envelope format
        if headers.wants_agent_json() {
            if is_graph_query(parsed.ast()) {
                return Err(ServerError::not_acceptable(
                    "AgentJson is not available for SPARQL CONSTRUCT/DESCRIBE queries; \
                     use the default JSON-LD, Turtle, N-Triples or RDF/XML"
                        .to_string(),
                ));
            }
            let from_count = dataset_clause
                .map(|d| d.default_graphs.len())
                .unwrap_or(0);
            let agent_ctx = fluree_db_api::AgentJsonContext {
                sparql_text: Some(sparql.to_string()),
                from_count,
                iso_timestamp: Some(chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)),
                binds_params: params.binds_params(),
                ..Default::default()
            };
            let mut config = fluree_db_api::FormatterConfig::agent_json()
                .with_agent_json_context(agent_ctx);
            if let Some(max_bytes) = headers.max_bytes() {
                config = config.with_max_bytes(max_bytes);
            }
            let builder = graph
                .query(fluree.as_ref())
                .sparql(sparql)
                .format(config)
                .execution_options(execution());
            // Agent JSON is never cached; asked, the response says so.
            let builder = match &result_cache {
                Some(outcome) => builder.result_cache(outcome),
                None => builder,
            };
            let body = builder.execute_formatted_json_bytes().await.inspect_err(|_| {
                set_span_error_code(&span, "error:QueryFailed");
            })?;
            let content_type = "application/vnd.fluree.agent+json; charset=utf-8";
            let response = (
                [(axum::http::header::CONTENT_TYPE, content_type)],
                body,
            )
                .into_response();
            return Ok(with_result_cache_header(response, result_cache.as_ref()));
        }

        if let Some(outcome) = &result_cache {
            let body = graph
                .query(fluree.as_ref())
                .sparql(sparql)
                .format(json_fmt_config)
                .execution_options(execution())
                .result_cache(outcome)
                .execute_formatted_json_bytes()
                .await
                .inspect_err(|_| {
                    set_span_error_code(&span, "error:QueryFailed");
                })?;
            let response =
                ([(axum::http::header::CONTENT_TYPE, json_content_type)], body).into_response();
            return Ok(with_result_cache_header(response, Some(outcome)));
        }

        // Execute SPARQL query via builder - formatted JSON output
        let body = graph
            .query(fluree.as_ref())
            .sparql(sparql)
            .format(json_fmt_config)
            .execution_options(execution())
            .execute_formatted_json_bytes()
            .await
            .inspect_err(|_| {
                set_span_error_code(&span, "error:QueryFailed");
            })?;
        Ok(([(axum::http::header::CONTENT_TYPE, json_content_type)], body).into_response())
    }
    .instrument(span)
    .await
}

/// Explain a query
///
/// POST /fluree/explain
/// GET /fluree/explain
///
/// Returns the query execution plan without executing.
/// Supports signed requests (JWS/VC format).
pub async fn explain(
    State(state): State<Arc<AppState>>,
    mut params: SparqlParams,
    headers: FlureeHeaders,
    bearer: MaybeDataBearer,
    mut credential: MaybeCredential,
) -> Result<Json<JsonValue>> {
    let headers = crate::routes::policy_auth::bind_authorization(
        &state,
        headers,
        bearer.0.as_ref(),
        credential.did(),
    )?;
    // Create request span with correlation context
    let request_id = extract_request_id(&credential.headers, &state.telemetry_config);
    let trace_id = extract_trace_id(&credential.headers);

    params.absorb_form_body(&mut credential)?;
    params.reject_outside_sparql(is_sparql_request(&headers, &credential, &params))?;
    params.refuse_analyze("the connection explain endpoint")?;
    let input_format = if is_sparql_request(&headers, &credential, &params) {
        "sparql"
    } else {
        "json-ld"
    };

    let span = create_request_span(
        "explain",
        request_id.as_deref(),
        trace_id.as_deref(),
        None, // ledger ID determined later
        None, // tenant_id not yet supported
        Some(input_format),
    );
    async move {
        let span = tracing::Span::current();

        tracing::info!(status = "start", "explain request received");

        // Enforce data auth if configured (Bearer token OR signed request)
        let data_auth = state.config.data_auth();
        if data_auth.mode == crate::config::DataAuthMode::Required
            && !credential.is_signed()
            && bearer.0.is_none()
        {
            set_span_error_code(&span, "error:Unauthorized");
            return Err(ServerError::unauthorized(
                "Authentication required (signed request or Bearer token)",
            ));
        }

        // SPARQL UPDATE should use the update endpoint, not explain
        if headers.is_sparql_update() || credential.is_sparql_update {
            let error = ServerError::bad_request(
                "SPARQL UPDATE requests should use the /v1/fluree/update endpoint, not /v1/fluree/explain",
            );
            set_span_error_code(&span, "error:BadRequest");
            tracing::warn!(error = %error, "SPARQL UPDATE sent to explain endpoint");
            return Err(error);
        }

        // Cypher needs an explicit ledger; the connection-scoped endpoint
        // can't resolve one — direct callers at the ledger-scoped route.
        if headers.is_cypher_query() {
            set_span_error_code(&span, "error:BadRequest");
            return Err(ServerError::bad_request(
                "Cypher explain must target a ledger; use the /v1/fluree/explain/<ledger> endpoint.",
            ));
        }

        // Handle SPARQL explain (connection-scoped: ledger must be discoverable via header or FROM)
        if is_sparql_request(&headers, &credential, &params) {
            let sparql = resolve_sparql_text(&params, &credential)?;
            log_query_text(&sparql, &state.telemetry_config, &span);
            // Merge the `# PRAGMA` options into the headers (see `with_sparql_pragmas`).
            let headers = headers.clone().with_sparql_request_pragmas(&sparql)?;

            // Determine target ledger: header wins, otherwise require a single FROM ledger id.
            // FROM may carry a time-travel suffix (`@t:N` / `@iso:` / `@commit:`);
            // strip it for the auth check so a scoped read token still authorizes.
            let from_ids_raw = sparql_dataset_ledger_strings(&sparql)
                .unwrap_or_default();
            let ledger_id_raw = if let Some(ref l) = headers.ledger {
                l.clone()
            } else if from_ids_raw.len() == 1 {
                from_ids_raw[0].clone()
            } else if from_ids_raw.is_empty() {
                return Err(ServerError::bad_request(format!(
                    "Unable to determine ledger for SPARQL explain; include a FROM clause (e.g., FROM <myledger:main>) or send '{}' header.",
                    FlureeHeaders::LEDGER,
                )));
            } else {
                return Err(ServerError::bad_request(
                    "SPARQL explain requires exactly one target ledger (single FROM <ledger>); multi-ledger explain is not supported"
                        .to_string(),
                ));
            };
            let ledger_id = base_ledger_id(&ledger_id_raw)?;
            span.record("ledger_id", ledger_id.as_str());

            // Enforce bearer ledger scope for unsigned requests: the header
            // ledger, and every FROM ledger — the dataset path below explains
            // against FROM, so authorizing only the header would let a
            // `fluree-ledger: allowed@t:1` header explain `FROM <secret>`.
            if let Some(p) = bearer.0.as_ref() {
                if !credential.is_signed() {
                    if !p.can_read(&crate::error::scope_id(&ledger_id)?) {
                        set_span_error_code(&span, "error:Forbidden");
                        // Avoid existence leak
                        return Err(ServerError::not_found("Ledger not found"));
                    }
                    authorize_sparql_reads(p, &sparql, &span)?;
                }
            }

            let min_t_requirements =
                collect_sparql_min_t_requirements(headers.min_t, &sparql, Some(&ledger_id))?;
            await_query_min_t_requirements(state.as_ref(), min_t_requirements).await?;

            // If FROM carries a time-travel suffix, route through the
            // dataset-aware connection-explain path so snapshot selection
            // honors `@t:N` / ISO / commit-prefix. Otherwise keep the
            // simple HEAD-load fast path.
            if ledger_id_raw != ledger_id {
                let result = state
                    .fluree
                    .explain_connection_sparql_with_opts_and_params(
                        &sparql,
                        &crate::routes::policy_auth::bound_governance(headers.identity.as_deref(), &headers)?,
                        params.params.as_ref(),
                    )
                    .await
                    .map_err(ServerError::Api)?;
                tracing::info!(status = "success", "explain completed (dataset path)");
                return Ok(Json(result));
            }

            let loaded = match load_ledger_or_missing(&state, &ledger_id, &span).await {
                Ok(loaded) => loaded,
                Err(e) => {
                    return Err(explain_refuses_graph_source(&state, &ledger_id, e, &span).await)
                }
            };
            let db = fluree_db_api::GraphDb::from_ledger_state(&loaded);
            let db = crate::routes::policy_auth::wrap_authorized_view(&state, db, &headers).await?;
            let result = {
                match state
                    .fluree
                    .explain_sparql_with_params(&db, &sparql, params.params.as_ref())
                    .await
                {
                    Ok(result) => {
                        tracing::info!(status = "success", "explain completed");
                        result
                    }
                    Err(e) => {
                        let server_error = ServerError::Api(e);
                        set_span_error_code(&span, "error:InvalidQuery");
                        tracing::error!(error = %server_error, "explain execution failed");
                        return Err(server_error);
                    }
                }
            };
            return Ok(Json(result));
        }

        // Parse body as JSON
        let mut query_json = match credential.body_json() {
            Ok(json) => json,
            Err(e) => {
                set_span_error_code(&span, "error:BadRequest");
                tracing::warn!(error = %e, "invalid JSON in request body");
                return Err(e);
            }
        };

        // Log query text according to configuration (only serialize if needed)
        if should_log_query_text(&state.telemetry_config) {
            if let Ok(query_text) = serde_json::to_string(&query_json) {
                log_query_text(&query_text, &state.telemetry_config, &span);
            }
        }

        // Get ledger id (may include `@t:N` suffix when body's `from` is
        // time-travelled). Use the base for the bearer scope check so
        // scoped read tokens still authorize.
        let ledger_id_raw = match get_ledger_id(None, &headers, &query_json) {
            Ok(ledger_id) => {
                span.record("ledger_id", ledger_id.as_str());
                ledger_id
            }
            Err(e) => {
                set_span_error_code(&span, "error:BadRequest");
                tracing::warn!(error = %e, "missing ledger ID");
                return Err(e);
            }
        };
        let ledger_id = base_ledger_id(&ledger_id_raw)?;

        // Inject header values into query opts
        inject_headers_into_query(&mut query_json, &headers);
        enforce_bearer_dataset_scope(&query_json, &bearer, credential.is_signed(), &span)?;

        // Enforce bearer ledger scope for unsigned requests (base id only).
        if let Some(p) = bearer.0.as_ref() {
            if !credential.is_signed() && !p.can_read(&crate::error::scope_id(&ledger_id)?) {
                set_span_error_code(&span, "error:Forbidden");
                return Err(ServerError::not_found("Ledger not found"));
            }
        }

        let min_t_requirements =
            collect_jsonld_min_t_requirements(&headers, &query_json, Some(&ledger_id))?;
        await_query_min_t_requirements(state.as_ref(), min_t_requirements).await?;

        // Bind all policy options to verified authority after header merging.

        crate::routes::policy_auth::apply_authorization_to_opts(&mut query_json, &headers)?;

        // When the body carries time-travel `from` (or any other dataset
        // feature parse_dataset_spec recognizes), route through the
        // dataset-aware connection-explain path so snapshot selection
        // honors `@t:N` rather than silently loading HEAD.
        if requires_dataset_features(&query_json) {
            let result = match state.fluree.explain_connection_with_opts(&query_json, headers.server_identity.as_ref()).await {
                Ok(result) => {
                    tracing::info!(status = "success", "explain completed (dataset path)");
                    result
                }
                Err(e) => {
                    let server_error = ServerError::Api(e);
                    set_span_error_code(&span, "error:InvalidQuery");
                    tracing::error!(error = %server_error, "explain execution failed");
                    return Err(server_error);
                }
            };
            return Ok(Json(result));
        }

        // Execute explain (HEAD fast path)
        let loaded = match load_ledger_or_missing(&state, &ledger_id, &span).await {
            Ok(loaded) => loaded,
            Err(e) => {
                return Err(explain_refuses_graph_source(&state, &ledger_id, e, &span).await)
            }
        };
        let db = fluree_db_api::GraphDb::from_ledger_state(&loaded);
        let db = crate::routes::policy_auth::wrap_jsonld_view(&state, db, &query_json, &headers).await?;
        let result = match state.fluree.explain(&db, &query_json).await {
            Ok(result) => {
                tracing::info!(status = "success", "explain completed");
                result
            }
            Err(e) => {
                let server_error = ServerError::Api(e);
                set_span_error_code(&span, "error:InvalidQuery");
                tracing::error!(error = %server_error, "explain execution failed");
                return Err(server_error);
            }
        };

        Ok(Json(result))
    }
    .instrument(span)
    .await
}

// ===== Peer mode support =====

/// [`load_ledger_or_missing`] for a path that also serves graph sources: the
/// ledger's state, or `None` when no ledger has the id and a graph source
/// does. A name that is neither keeps the ledger's not-found.
pub(crate) async fn load_ledger_or_graph_source(
    state: &AppState,
    ledger_id: &str,
    span: &tracing::Span,
) -> Result<Option<LedgerState>> {
    match load_ledger_or_missing(state, ledger_id, span).await {
        Ok(ledger) => Ok(Some(ledger)),
        Err(ServerError::Api(e))
            if e.is_not_found() && state.fluree.is_graph_source(ledger_id).await? =>
        {
            Ok(None)
        }
        Err(e) => {
            report_missing_ledger(span, &e);
            Err(e)
        }
    }
}

/// Marks the request failed for want of a ledger. Does nothing for any other
/// error.
pub(crate) fn report_missing_ledger(span: &tracing::Span, error: &ServerError) {
    if let ServerError::Api(e) = error {
        if e.is_not_found() {
            set_span_error_code(span, "error:NotFound");
            tracing::error!(error = %e, "ledger not found");
        }
    }
}

/// Load a ledger for query execution.
///
/// In transaction mode, simply loads the ledger via ledger_cached().
/// In peer mode, either storage access mode, checks if the local ledger is stale vs SSE
/// watermarks and reloads if needed using LedgerManager::reload() for coalesced reloading.
///
/// Every query path can name a graph source as well as a ledger, so a clean
/// not-found is returned unreported: the caller tries the name as a graph
/// source and reports it with [`report_missing_ledger`] only if the name turns
/// out to be nothing at all.
pub(crate) async fn load_ledger_or_missing(
    state: &AppState,
    ledger_id: &str,
    span: &tracing::Span,
) -> Result<LedgerState> {
    let fluree = &state.fluree;

    maybe_refresh_ledger_for_query(state, ledger_id).await;

    // Get cached handle (loads if not cached)
    let handle = fluree.ledger_cached(ledger_id).await.map_err(|e| {
        if !e.is_not_found() {
            set_span_error_code(span, "error:LedgerLoad");
            tracing::error!(error = %e, "ledger load failed");
        }
        ServerError::Api(e)
    })?;

    // In transaction mode, return the cached state after the serving gate:
    // the origin honors the ledger's f:serveQuery posture. Peer-role servers
    // skip the gate — they serve queries from their own replicated copy by
    // design (see routes/serving.rs).
    if state.config.server_role != ServerRole::Peer {
        let ledger_state = handle.snapshot().await.to_ledger_state();
        let serving = crate::routes::serving::effective_serving_from_state(&ledger_state).await?;
        if !serving.query {
            set_span_error_code(span, "error:QueryServingDisabled");
            return Err(ServerError::Api(fluree_db_api::ApiError::http(
                403,
                "Query serving is disabled for this ledger".to_string(),
            )));
        }
        return Ok(ledger_state);
    }

    // In peer mode, check freshness and potentially reload
    let peer_state = state
        .peer_state
        .as_ref()
        .expect("peer_state should exist in peer mode");

    // Check freshness using FreshnessSource trait, keyed by the id the handle
    // actually loaded: SSE watermarks carry canonical ids, and a request that
    // spelled the ledger `mydb` would otherwise never find one.
    // If no watermark available (SSE hasn't seen ledger), treat as current (lenient policy)
    let mut handle = handle;
    if let Some(watermark) = peer_state.watermark(handle.id()) {
        match handle.check_freshness(&watermark).await {
            FreshnessCheck::Stale => {
                // Remote is ahead - reload ledger from storage
                // Uses LedgerManager::reload() which handles coalescing
                tracing::info!(
                    ledger_id = ledger_id,
                    remote_index_t = watermark.index_t,
                    "Refreshing ledger for peer query"
                );

                if let Some(mgr) = fluree.ledger_manager() {
                    mgr.reload(handle.id()).await.map_err(ServerError::Api)?;
                    state.refresh_counter.fetch_add(1, Ordering::Relaxed);
                    // A reload swaps the cached handle's state in place, but one
                    // evicted meanwhile leaves this handle as it was: the cache's
                    // current handle is the reloaded one, or loads afresh.
                    handle = fluree
                        .ledger_cached(handle.id())
                        .await
                        .map_err(ServerError::Api)?;
                }
            }
            FreshnessCheck::Current => {
                // Local is fresh, use cached
            }
        }
    } else {
        // No watermark = lenient policy: proceed with cached state
        tracing::debug!(
            ledger_id = ledger_id,
            "Ledger not yet seen in SSE, using cached state"
        );
    }

    Ok(handle.snapshot().await.to_ledger_state())
}

// Note: reload_ledger_coalesced has been removed in favor of LedgerManager::reload()
// which provides built-in coalescing of concurrent reload requests.

/// Execute a history query (query with explicit `to` key)
///
/// History queries must go through the connection/dataset path to properly handle:
/// - Dataset parsing with `from` and `to` keys for history time ranges
/// - Correct index selection for history mode (includes retracted data)
/// - `@op` binding population (true = assert, false = retract)
///
/// If the query doesn't have a `from` key, the ledger ID from the URL path is injected.
async fn execute_history_query(
    state: &AppState,
    ledger_id: &str,
    query_json: &JsonValue,
    span: &tracing::Span,
) -> Result<Response> {
    // Clone the query so we can potentially inject the `from` key
    let mut query = query_json.clone();

    // If query doesn't have a `from` key, inject the ledger ID from the URL path
    // This allows users to POST to /:ledger/query with just `{ "to": "...", ... }`
    if query.get("from").is_none() {
        if let Some(obj) = query.as_object_mut() {
            obj.insert("from".to_string(), JsonValue::String(ledger_id.to_string()));
        }
    }

    // Execute through the connection path which handles dataset/history parsing
    if has_tracking_opts(&query) {
        let response = match state
            .fluree
            .query_from()
            .jsonld(&query)
            .execution_options(query_execution_options(state))
            .execute_tracked_json()
            .await
        {
            Ok(response) => response,
            Err(e) => {
                let server_error = ServerError::Api(e);
                set_span_error_code(span, "error:InvalidQuery");
                tracing::error!(
                    error = %server_error,
                    query_kind = "history",
                    "tracked history query failed"
                );
                return Err(server_error);
            }
        };

        let (response, tally) = tracked_json_response(response, HeaderMap::new(), span)?;
        // Record tracker fields on the execution span
        record_tracker_fields(span, tally.as_ref());
        tracing::info!(
            status = "success",
            tracked = true,
            query_kind = "history",
            time = ?tally.as_ref().and_then(|t| t.time.as_deref()),
            fuel = tally.as_ref().and_then(|t| t.fuel)
        );
        Ok(response)
    } else {
        match state
            .fluree
            .query_from()
            .jsonld(&query)
            .execution_options(query_execution_options(state))
            .execute_formatted_json_bytes()
            .await
        {
            Ok(body) => {
                tracing::info!(
                    status = "success",
                    query_kind = "history",
                    response_bytes = body.len()
                );
                Ok((
                    [(axum::http::header::CONTENT_TYPE, "application/json")],
                    body,
                )
                    .into_response())
            }
            Err(e) => {
                let server_error = ServerError::Api(e);
                set_span_error_code(span, "error:InvalidQuery");
                tracing::error!(
                    error = %server_error,
                    query_kind = "history",
                    "history query failed"
                );
                Err(server_error)
            }
        }
    }
}

/// Execute a dataset query (query with fromNamed, from array, or structured from object)
///
/// Dataset queries must go through the connection/dataset path to properly handle:
/// - Multiple default graphs (from array)
/// - Named graphs (fromNamed)
/// - Graph selectors (from object with graph field)
/// - Dataset-local aliases for GRAPH patterns
///
/// A query that names NO dataset at all gets this ledger as its default graph,
/// so `POST /:ledger/query` with a bare `select`/`where` still works. A query
/// that DOES carry a dataset clause defines its own dataset exhaustively —
/// `fromNamed` alone means an empty default graph (SPARQL 1.1 §13.2), the same
/// answer the SPARQL surface gives for `FROM NAMED` with no `FROM`.
async fn execute_dataset_query(
    state: &AppState,
    ledger_id: &str,
    query_json: &JsonValue,
    span: &tracing::Span,
) -> Result<Response> {
    // Clone the query so we can potentially inject the `from` key
    let mut query = query_json.clone();

    if needs_default_graph_injection(&query) {
        if let Some(obj) = query.as_object_mut() {
            obj.insert("from".to_string(), JsonValue::String(ledger_id.to_string()));
        }
    }
    // Computed after injection so a body that got a default graph never warns.
    let warn_headers = jsonld_dataset_semantics_warning_headers(&query);

    maybe_refresh_query_ledgers(state, collect_refreshable_jsonld_ledgers(&query)).await;

    // Delegate the actual execution to the connection-scoped sub-query helper —
    // the same path the multi-query dispatcher uses for each sub-query alias.
    let tracked = has_tracking_opts(&query);
    let outcome = fluree_db_api::query::multi::run_jsonld_subquery_json(
        state.fluree.as_ref(),
        &query,
        None,
        query_execution_options(state),
    )
    .await
    .map_err(|e| {
        let server_error = ServerError::Api(e);
        set_span_error_code(span, "error:InvalidQuery");
        tracing::error!(
            error = %server_error,
            query_kind = "dataset",
            tracked,
            "dataset query failed"
        );
        server_error
    })?;

    if let Some(tally) = outcome.tally.clone() {
        let mut headers = tracking_headers(&tally);
        headers.extend(warn_headers);
        headers.insert(
            axum::http::header::CONTENT_TYPE,
            axum::http::HeaderValue::from_static("application/json"),
        );
        let parts = outcome
            .into_tracked_response_parts()
            .map_err(|e| response_build_failed(span, e))?;
        let (length, body) = json_parts_body(parts);
        headers.extend(length);
        // Record tracker fields on the execution span (parity with prior behavior).
        record_tracker_fields(span, Some(&tally));
        tracing::info!(
            status = "success",
            tracked = true,
            query_kind = "dataset",
            time = ?tally.time,
            fuel = tally.fuel
        );
        Ok((headers, body).into_response())
    } else {
        tracing::info!(
            status = "success",
            query_kind = "dataset",
            response_bytes = outcome.text.len()
        );
        Ok((
            warn_headers,
            [(axum::http::header::CONTENT_TYPE, "application/json")],
            outcome.text,
        )
            .into_response())
    }
}

// =============================================================================
// Multi-query envelope handler
// =============================================================================

use fluree_db_api::query::multi::response::ResponseAssemblyError;
use fluree_db_api::query::multi::MultiQueryError;
use fluree_db_api::query::multi::{
    AsOf, EnvelopeLedgers, MultiQueryBounds, MultiQueryRequest, MultiQuerySubquery,
    MultiQueryValidationError, SubqueryLanguage,
};

fn collect_multi_query_min_t_requirements(
    headers: &FlureeHeaders,
    envelope: &MultiQueryRequest,
    ledgers: &EnvelopeLedgers,
) -> Result<BTreeMap<String, i64>> {
    let distinct_ledgers = &ledgers.distinct;
    let mut requirements = BTreeMap::new();

    let envelope_min_t = min_t_from_opts(envelope.opts.as_ref())?.or(headers.min_t);
    if let Some(min_t) = envelope_min_t {
        for ledger_id in distinct_ledgers {
            merge_min_t_requirement(&mut requirements, ledger_id, min_t);
        }
    }

    if let Some(AsOf::T(t)) = envelope.as_of.as_ref() {
        for ledger_id in distinct_ledgers {
            merge_min_t_requirement(&mut requirements, ledger_id, *t);
        }
    }

    for (alias, sub) in &envelope.queries {
        let sub_min_t = min_t_from_opts(sub.opts.as_ref())?;
        // The alias's own min-t options, each applied to every member.
        let alias_min_t = match sub.language {
            // The body's `opts` min-t (else the `Fluree-Min-T` header, as on a
            // single query), and the alias's `opts` min-t.
            SubqueryLanguage::JsonLd => [
                min_t_from_opts(sub.query.get("opts"))?.or(headers.min_t),
                sub_min_t,
            ],
            // `# PRAGMA min-t` is the alias's body option, so it wins over the
            // alias's `opts`.
            SubqueryLanguage::Sparql => {
                let pragma_min_t = match sub.query.as_str() {
                    Some(sparql) => {
                        fluree_db_sparql::request_pragmas(sparql)
                            .map_err(ServerError::bad_request)?
                            .min_t
                    }
                    None => None,
                };
                [pragma_min_t.or(sub_min_t), None]
            }
        };
        // The envelope already applied any `Fluree-Min-T` header to every
        // distinct ledger. Per alias: each member's own `@t:` / `t` pin, and
        // the alias's min-t on every member — the members validation read,
        // which are the ledgers the envelope pins.
        for member in ledgers.members.get(alias).into_iter().flatten() {
            if let Some(TimeSpec::AtT(t)) = member.at {
                merge_min_t_requirement(&mut requirements, &member.ledger, t);
            }
            for min_t in alias_min_t.into_iter().flatten() {
                merge_min_t_requirement(&mut requirements, &member.ledger, min_t);
            }
        }
    }

    Ok(requirements)
}

/// `POST /v1/fluree/multi-query`
///
/// Execute a bundle of independent queries against a single resolved
/// snapshot moment, in parallel under bounded concurrency.
///
/// Wire format documented in `fluree_db_api::query::multi`. Envelope-level
/// validation (bounds, asOf collision, opts.t rejection, history-query
/// rejection, envelope max-fuel rejection) runs before any sub-query
/// executes; per-alias outcomes (success, error, timeout) are assembled
/// into the response body's `results` / `errors` map and the top-level
/// `status` field summarizes the aggregate.
///
/// HTTP status mapping:
/// - **4xx** — envelope validation failed (bounds violation, asOf
///   collision, malformed entry, etc.). No `results` / `errors` keys.
/// - **400** — the response passed its size limit
///   (`err:db/ResponseTooLarge`).
/// - **5xx** — envelope infra failed (snapshot resolution dies).
/// - **200** — anything else, including all-sub-queries-failed. Clients
///   branch on `body.status` (`"ok"` | `"partial"` | `"all_failed"`)
///   rather than HTTP code for per-alias outcomes.
pub async fn multi_query(
    State(state): State<Arc<AppState>>,
    headers: FlureeHeaders,
    bearer: MaybeDataBearer,
    credential: MaybeCredential,
) -> Result<Response> {
    let headers = crate::routes::policy_auth::bind_authorization(
        &state,
        headers,
        bearer.0.as_ref(),
        credential.did(),
    )?;
    let request_id = extract_request_id(&credential.headers, &state.telemetry_config);
    let trace_id = extract_trace_id(&credential.headers);
    let span = create_request_span(
        "multi_query",
        request_id.as_deref(),
        trace_id.as_deref(),
        None,
        None,
        Some("multi-query"),
    );

    let timeout_ms = state.config.query_timeout_ms;
    let server_identity = headers.server_identity.clone();
    crate::query_control::run_query_task(timeout_ms, server_identity, move || async move {
        async move {
            let span = tracing::Span::current();
            tracing::info!(status = "start", "multi-query request received");

            // Auth: bearer or signed credential. Mirrors single-query
            // /fluree/query top-level handler.
            let data_auth = state.config.data_auth();
            if data_auth.mode == crate::config::DataAuthMode::Required
                && !credential.is_signed()
                && bearer.0.is_none()
            {
                set_span_error_code(&span, "error:Unauthorized");
                return Err(ServerError::unauthorized(
                    "data auth required: provide a bearer token or signed request",
                ));
            }

            // Negotiate output format from request headers. Multi-query
            // assembles each alias's result inside a JSON envelope, so
            // byte-/string-shaped formats (TSV/CSV/SPARQL XML/RDF/XML) are
            // rejected with 406; unknown `Fluree-Output-Format` values are
            // rejected with 400. Tag the span with the error class that
            // actually fired (not a constant) so trace dashboards filter
            // correctly.
            let envelope_format = match negotiate_multi_query_format(&headers) {
                Ok(f) => f,
                Err(err) => {
                    let code = match &err {
                        ServerError::NotAcceptable(_) => "error:NotAcceptable",
                        ServerError::BadRequest(_) => "error:BadRequest",
                        _ => "error:NotAcceptable",
                    };
                    set_span_error_code(&span, code);
                    return Err(err);
                }
            };

            // Parse envelope body via credential to honor JWS-wrapped requests.
            let body: JsonValue = credential.body_json()?;
            let mut envelope: MultiQueryRequest = serde_json::from_value(body).map_err(|e| {
                set_span_error_code(&span, "error:BadRequest");
                ServerError::bad_request(format!("invalid multi-query envelope: {e}"))
            })?;

            // Inject fluree-* headers (policy-class, policy, policy-values,
            // max-fuel, etc.) into the envelope's top-level opts *before*
            // validation. This way the envelope-level rejections (max-fuel
            // unsupported, maxConcurrency bounds) catch values supplied via
            // headers the same as they catch body opts, and the merged opts
            // carry the headers into every sub-query as defaults — parity
            // with single-query `inject_headers_into_query`.
            envelope = inject_headers_into_envelope(envelope, &headers);

            let bounds = multi_query_bounds(&state);

            // Validation — we re-run it inside the api crate's dispatcher,
            // but pre-validating here gives us the ledgers the envelope reads
            // (the set its snapshot pins) for the bearer-scope check and the
            // freshness wait before any execution starts. It reads each
            // JSON-LD body with its outer `opts` merged in, as the premerge
            // below builds it and the dispatcher runs it; it runs on the
            // envelope as submitted, before that premerge, because a body
            // whose dataset the outer `opts` would change is refused, and
            // the premerge folds those layers together.
            let envelope_ledgers =
                match fluree_db_api::query::multi::validate_envelope_ledgers(&envelope, &bounds) {
                    Ok(ledgers) => ledgers,
                    Err(err) => {
                        set_span_error_code(&span, "error:BadRequest");
                        return Err(validation_error_to_server(&err));
                    }
                };
            let distinct_ledgers = &envelope_ledgers.distinct;

            // Bearer ledger-scope enforcement — parity with single-query
            // /query and /query/:ledger. Unsigned bearer tokens may carry a
            // scope that limits which ledgers they can read; any envelope
            // reading a ledger outside that scope (in a sub-query's dataset,
            // or beyond it, as a `rulesFrom` does) is rejected with 404
            // (avoiding existence leak), matching the single-query response.
            if let Some(principal) = bearer.0.as_ref() {
                if !credential.is_signed() {
                    for ledger_id in envelope_ledgers.read() {
                        if !principal.can_read(&crate::error::scope_id(ledger_id)?) {
                            set_span_error_code(&span, "error:Forbidden");
                            return Err(ServerError::not_found("Ledger not found"));
                        }
                    }
                }
            }

            let min_t_requirements =
                collect_multi_query_min_t_requirements(&headers, &envelope, &envelope_ledgers)?;
            if min_t_requirements.is_empty() {
                maybe_refresh_query_ledgers(state.as_ref(), distinct_ledgers.iter().cloned()).await;
            } else {
                await_query_min_t_requirements(state.as_ref(), min_t_requirements.clone()).await?;
                refresh_ledgers_without_min_t(
                    state.as_ref(),
                    distinct_ledgers.iter().cloned(),
                    &min_t_requirements,
                )
                .await;
            }

            // Merge first, then bind each alias to the verified request context.
            // Canonical nulls in the most specific layer also shadow any outer
            // untrusted defaults when the dispatcher merges again.
            let envelope_opts_owned = envelope.opts.clone();

            for sub in envelope.queries.values_mut() {
                if matches!(sub.language, SubqueryLanguage::JsonLd) {
                    premerge_opts_into_subquery_body(envelope_opts_owned.as_ref(), sub);
                    enforce_bearer_dataset_scope(
                        &sub.query,
                        &bearer,
                        credential.is_signed(),
                        &span,
                    )?;
                    apply_envelope_subquery_auth(sub, &headers)?;
                } else if matches!(sub.language, SubqueryLanguage::Sparql) {
                    // SPARQL aliases are policy-enforced too: resolve identity /
                    // policy-class through the same authorization binding and stash the
                    // decision in `sub.opts`, which the api crate's SPARQL path reads
                    // (`run_sparql_subquery` → `connection_opts`). Without this a
                    // SPARQL alias would run unrestricted while its JSON-LD twin is
                    // gated.
                    apply_envelope_sparql_auth(sub, envelope_opts_owned.as_ref(), &headers)?;
                }
            }

            // Hand off to the api crate: validate (again, cheaply) →
            // resolve snapshot → dispatch → assemble. Per-alias outcomes
            // are folded into the response body; only envelope-level
            // failures bubble up as `MultiQueryError`.
            let mut builder = state
                .fluree
                .multi_query()
                .envelope(envelope)
                .bounds(bounds)
                .execution_options(query_execution_options(&state));
            if let Some(cfg) = envelope_format {
                builder = builder.format(cfg);
            }
            let response = match builder.execute_json().await {
                Ok(r) => r,
                Err(MultiQueryError::Validation(err)) => {
                    set_span_error_code(&span, "error:BadRequest");
                    return Err(validation_error_to_server(&err));
                }
                Err(MultiQueryError::Snapshot(api_err)) => {
                    set_span_error_code(&span, "error:SnapshotResolutionFailed");
                    tracing::error!(error = %api_err, "multi-query snapshot resolution failed");
                    return Err(ServerError::Api(api_err));
                }
                Err(MultiQueryError::ResponseAssembly(
                    err @ ResponseAssemblyError::ResponseSizeExceeded { .. },
                )) => {
                    set_span_error_code(&span, "error:ResponseTooLarge");
                    return Err(ServerError::ResponseTooLarge(err.to_string()));
                }
                Err(MultiQueryError::ResponseAssembly(err)) => {
                    set_span_error_code(&span, "error:Internal");
                    return Err(ServerError::internal(err.to_string()));
                }
                Err(MultiQueryError::EnvelopeRequired) => {
                    set_span_error_code(&span, "error:Internal");
                    return Err(ServerError::internal(
                        "multi-query envelope was not provided to the dispatcher".to_string(),
                    ));
                }
                Err(MultiQueryError::UnsupportedFormat { format }) => {
                    set_span_error_code(&span, "error:NotAcceptable");
                    return Err(ServerError::not_acceptable(format!(
                        "multi-query format {format:?} produces non-JSON output \
                     and cannot be used inside a multi-query envelope"
                    )));
                }
            };

            tracing::info!(
                status = "success",
                query_kind = "multi",
                response_status = ?response.status,
                response_bytes = response.body.len(),
            );
            let (mut headers, body) = json_parts_body(response.body);
            headers.insert(
                axum::http::header::CONTENT_TYPE,
                axum::http::HeaderValue::from_static("application/json"),
            );
            Ok((headers, body).into_response())
        }
        .instrument(span)
        .await
    })
    .await
}

/// The multi-query bounds this server applies: the defaults, with the
/// response size limit from its configuration (`0`: none, there as here).
fn multi_query_bounds(state: &AppState) -> MultiQueryBounds {
    MultiQueryBounds {
        max_response_size_bytes: state.config.multi_query_max_response_bytes,
        ..MultiQueryBounds::DEFAULT
    }
}

/// Map a validation error to the appropriate `ServerError`, preserving the
/// structured discriminator in the message so clients can branch on it.
fn validation_error_to_server(err: &MultiQueryValidationError) -> ServerError {
    let msg = err.to_string();
    // Validation errors are always client-fault — surface as 4xx.
    ServerError::bad_request(msg)
}

/// Negotiate the per-alias output format from the request headers.
///
/// Precedence (most specific wins):
///
/// 1. **`Fluree-Output-Format` header** — opt-in fluree-specific selector
///    that mirrors the CLI's `--format` flag (`json` | `typed-json`).
///    `Fluree-Normalize-Arrays: true` layers on top of either value, the
///    same as `fluree query --format ... --normalize-arrays`.
/// 2. **`Accept` header** — standard HTTP content negotiation.
///    `application/vnd.fluree.agent+json` selects
///    [`FormatterConfig::agent_json`] (honouring `Fluree-Max-Bytes`).
/// 3. **Default** — no format set, so the api crate's per-language
///    defaults (JSON-LD aliases → JSON-LD, SPARQL aliases → SPARQL JSON).
///
/// Byte-/string-shaped Accept values (TSV/CSV/SPARQL XML/RDF XML) are
/// explicit requests for a shape the envelope cannot satisfy — reject
/// with 406 Not Acceptable so the client gets a clear error rather than
/// a silent downgrade.
fn negotiate_multi_query_format(
    headers: &FlureeHeaders,
) -> std::result::Result<Option<fluree_db_api::FormatterConfig>, ServerError> {
    // Precedence (must match docs/api/multi-query.md): `Fluree-Output-Format`
    // is the most specific selector and wins over `Accept`. We resolve it
    // first; only if it's absent do we look at `Accept`. The byte-shape
    // Accept rejection (TSV / CSV / XML / RDF XML → 406) only fires when
    // the caller hasn't already pinned a format via `Fluree-Output-Format` —
    // otherwise a header pair like `Accept: text/csv` +
    // `Fluree-Output-Format: typed-json` would return 406 instead of
    // honouring the explicit selector.
    let output_format = header_value(&headers.raw, "fluree-output-format");
    let normalize_arrays = header_is_true(&headers.raw, "fluree-normalize-arrays");

    // Fluree-Output-Format is the CLI-facing selector. Recognised values
    // mirror `fluree query --format`: `json` (per-language default) and
    // `typed-json` (always-typed literal/IRI shape). Unknown values are
    // rejected before any sub-query runs.
    if let Some(value) = output_format {
        let lower = value.to_ascii_lowercase();
        match lower.as_str() {
            "json" => {
                if normalize_arrays {
                    return Ok(Some(
                        fluree_db_api::FormatterConfig::jsonld().with_normalize_arrays(),
                    ));
                }
                return Ok(None);
            }
            "typed-json" | "typed_json" | "typedjson" => {
                let mut config = fluree_db_api::FormatterConfig::typed_json();
                if normalize_arrays {
                    config = config.with_normalize_arrays();
                }
                return Ok(Some(config));
            }
            other => {
                return Err(ServerError::bad_request(format!(
                    "unknown Fluree-Output-Format value '{other}'; \
                     valid values for multi-query: json, typed-json"
                )));
            }
        }
    }
    // No `Fluree-Output-Format`, but `Fluree-Normalize-Arrays: true` alone
    // still flips the default JSON-LD config — same behaviour as
    // `fluree query --normalize-arrays` without `--format`.
    if normalize_arrays {
        return Ok(Some(
            fluree_db_api::FormatterConfig::jsonld().with_normalize_arrays(),
        ));
    }

    // No explicit Fluree-Output-Format — fall back to Accept negotiation.
    // Byte-shape values can't be embedded in the envelope's JSON results
    // map, so a TSV/CSV/XML/RDF graph request without an explicit selector
    // is a clear "wrong endpoint" — return 406 with a clear error.
    if headers.wants_tsv()
        || headers.wants_csv()
        || headers.wants_sparql_results_xml()
        || headers
            .graph_format(GraphFormat::ALL)
            .is_some_and(|f| f != GraphFormat::JsonLd)
    {
        return Err(ServerError::not_acceptable(
            "multi-query envelopes can only return JSON results; \
             TSV / CSV / SPARQL XML / Turtle / N-Triples / RDF XML are not supported here",
        ));
    }

    if headers.wants_agent_json() {
        let mut config = fluree_db_api::FormatterConfig::agent_json();
        if let Some(max_bytes) = headers.max_bytes() {
            config = config.with_max_bytes(max_bytes);
        }
        return Ok(Some(config));
    }
    Ok(None)
}

fn header_value<'a>(headers: &'a axum::http::HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|v| v.to_str().ok())
}

fn header_is_true(headers: &axum::http::HeaderMap, name: &str) -> bool {
    match header_value(headers, name) {
        Some(v) => v.eq_ignore_ascii_case("true") || v == "1" || v.is_empty(),
        None => false,
    }
}

/// Inject `fluree-*` headers (policy-class, policy, policy-values, etc.)
/// into the envelope's top-level `opts`. Sub-query opts merge against
/// these envelope defaults during dispatch, so the headers reach every
/// alias without per-sub-query repetition.
fn inject_headers_into_envelope(
    mut envelope: MultiQueryRequest,
    headers: &FlureeHeaders,
) -> MultiQueryRequest {
    let mut opts = envelope
        .opts
        .take()
        .unwrap_or_else(|| JsonValue::Object(serde_json::Map::new()));
    if let Some(obj) = opts.as_object_mut() {
        headers.inject_into_opts(obj);
    }
    envelope.opts = Some(opts);
    envelope
}

/// Apply the same verified context after merging each alias's final options.
fn apply_envelope_subquery_auth(
    sub: &mut MultiQuerySubquery,
    headers: &FlureeHeaders,
) -> Result<()> {
    crate::routes::policy_auth::apply_authorization_to_opts(&mut sub.query, headers)
}

/// SPARQL carries policy options outside its text. Canonical nulls in sub.opts
/// prevent the dispatcher from restoring untrusted envelope defaults.
fn apply_envelope_sparql_auth(
    sub: &mut MultiQuerySubquery,
    envelope_opts: Option<&JsonValue>,
    headers: &FlureeHeaders,
) -> Result<()> {
    use fluree_db_api::query::multi::merged_opts;

    let selection = |opts: Option<JsonValue>| {
        fluree_db_api::GovernanceOptions::from_json(&serde_json::json!({ "opts": opts }))
            .map_err(|e| ServerError::bad_request(e.to_string()))
    };

    // The alias's `# PRAGMA` options are its body opts, which the dispatcher
    // lays over `sub.opts`: authorize the selection it will actually run with.
    // Under a bound credential the envelope's selection is the holder's, and
    // the pragmas may only repeat it, as they may only repeat its headers.
    let pragma_opts = sparql_alias_pragma_opts(sub)?;
    let outer = merged_opts(envelope_opts, sub.opts.as_ref());
    if let (Some(pragma_opts), Some(_)) = (&pragma_opts, &headers.policy_authorization) {
        crate::extract::validate_pragma_selection(
            &selection(Some(pragma_opts.clone()))?,
            &selection(outer.clone())?,
        )?;
    }
    let mut merged = merged_opts(outer.as_ref(), pragma_opts.as_ref());
    fluree_db_api::query::multi::hold_pragma_tracking(&mut merged, outer.as_ref());
    let mut synthetic = serde_json::json!({"opts": merged});
    crate::routes::policy_auth::apply_authorization_to_opts(&mut synthetic, headers)?;
    sub.opts = synthetic.get("opts").cloned();

    // Authorization accepts a pragma selection only where it matches the
    // bound one, so laying the pragmas back over the result changes nothing.
    // Hold that here rather than lean on it: a difference would be a pragma
    // replacing the authorized selection.
    if let Some(pragma_opts) = &pragma_opts {
        let authorized = selection(sub.opts.clone())?;
        let dispatched = selection(merged_opts(sub.opts.as_ref(), Some(pragma_opts)))?;
        if !same_policy_selection(&authorized, &dispatched) {
            return Err(fluree_db_api::ApiError::http(
                403,
                "Credential does not permit policy selection: a SPARQL alias's pragmas \
                 conflict with the authorized selection",
            )
            .into());
        }
    }
    Ok(())
}

/// A SPARQL alias's pragmas as `opts`, with a malformed pragma as a 400.
fn sparql_alias_pragma_opts(sub: &MultiQuerySubquery) -> Result<Option<JsonValue>> {
    fluree_db_api::query::multi::sparql_pragma_opts(sub.query.as_str().unwrap_or_default())
        .map_err(ServerError::bad_request)
}

/// Whether two policy selections pick the same policies; class order and
/// repeats do not change the set.
fn same_policy_selection(
    a: &fluree_db_api::GovernanceOptions,
    b: &fluree_db_api::GovernanceOptions,
) -> bool {
    fn classes(o: &fluree_db_api::GovernanceOptions) -> Option<BTreeSet<&String>> {
        o.policy_class.as_ref().map(|c| c.iter().collect())
    }
    a.identity == b.identity
        && classes(a) == classes(b)
        && a.policy == b.policy
        && a.policy_values == b.policy_values
        && a.default_allow == b.default_allow
}

/// Merge envelope, alias, and body options before authorization, with the
/// function the dispatcher runs and validation reads
/// ([`effective_jsonld_body`](fluree_db_api::query::multi::effective_jsonld_body)).
/// The trusted result is stored in the most specific layer so subsequent
/// merges preserve it.
fn premerge_opts_into_subquery_body(
    envelope_opts: Option<&JsonValue>,
    sub: &mut MultiQuerySubquery,
) {
    let body = std::mem::take(&mut sub.query);
    sub.query =
        fluree_db_api::query::multi::effective_jsonld_body(envelope_opts, sub.opts.as_ref(), body);
}
