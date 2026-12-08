//! Per-sub-query execution helpers used by the multi-query dispatcher.
//!
//! Each helper takes a pre-merged sub-query body (envelope `@context` /
//! `opts` already folded in) and dispatches it
//! through the connection-scoped query path
//! ([`Fluree::query_from`](crate::Fluree::query_from)) which both
//! single-query and multi-query share.
//!
//! These helpers are also useful directly — e.g., a custom dispatcher or
//! a test fixture can run one sub-query at a time without involving the
//! envelope dispatcher.
//!
//! Each comes in two forms: the result as a value ([`SubqueryOutput`]), or
//! as the JSON text `serde_json` writes for that value ([`SubqueryJson`]),
//! written without building the value where the string formatter writes
//! the same text and held to the response-size limit of the execution
//! options as it is written. The dispatcher runs the text form.

use crate::format::{ByteLimit, FormatterConfig, JsonParts};
use crate::query::builder::FromQueryBuilder;
use crate::{
    ApiError, Fluree, GovernanceOptions, QueryExecutionOptions, Result, TrackingOptions,
    TrackingTally,
};
use serde_json::Value as JsonValue;

/// Output of a single sub-query execution.
///
/// The caller is responsible for assembling either a transport response
/// (HTTP) or a per-alias entry inside a multi-query envelope response
/// (in-process / dispatcher).
#[derive(Debug)]
pub struct SubqueryOutput {
    /// JSON-formatted query result. For JSON-LD: the formatted query
    /// JSON. For SPARQL: SPARQL 1.1 Results JSON (or whichever format
    /// the connection builder produced).
    pub data: JsonValue,
    /// Tracking telemetry. Populated when `opts.meta` (JSON-LD) or the
    /// caller-supplied tracking options (SPARQL) requested tracking;
    /// `None` otherwise.
    pub tally: Option<TrackingTally>,
}

/// [`SubqueryOutput`] with the result as JSON text.
#[derive(Debug)]
pub struct SubqueryJson {
    /// The compact JSON text `serde_json` writes for
    /// [`SubqueryOutput::data`].
    pub text: String,
    /// Tracking telemetry, as [`SubqueryOutput::tally`].
    pub tally: Option<TrackingTally>,
    /// The response-size limit the sub-query ran under.
    limit: ByteLimit,
}

impl SubqueryJson {
    /// The [`TrackedQueryResponse`](crate::TrackedQueryResponse) a tracked
    /// single query answers with, around this result, as `serde_json` writes
    /// it: in pieces so the result is not copied, held to the response-size
    /// limit the sub-query ran under.
    pub fn into_tracked_response_parts(self) -> Result<JsonParts> {
        crate::query::tracked_response_parts(self.text, self.tally, self.limit)
    }
}

/// Execute a JSON-LD sub-query through the connection (`query_from()`)
/// path.
///
/// The caller is expected to:
///
/// - Have already merged envelope-level `@context` and `opts` into
///   `query_json` (multi-query dispatcher path) or to have processed
///   headers / policy into `opts` (single-query HTTP handler path).
/// - Be inside whichever tracing span the caller chose to attribute this
///   execution to — this function does not create its own span.
///
/// Tracking is enabled implicitly when the query body's `opts` carry a
/// recognised tracking trigger (matches the single-query convention).
///
/// `format` overrides the default per-language output format when set.
/// `None` preserves the original JSON-LD default.
pub async fn run_jsonld_subquery(
    fluree: &Fluree,
    query_json: &JsonValue,
    format: Option<FormatterConfig>,
    execution: QueryExecutionOptions,
) -> Result<SubqueryOutput> {
    let builder = jsonld_builder(fluree, query_json, format, execution);
    if has_tracking_opts(query_json) {
        let response = builder
            .execute_tracked()
            .await
            .map_err(|e| ApiError::http(e.status, e.error))?;
        let tally = TrackingTally {
            time: response.time.clone(),
            fuel: response.fuel,
            policy: response.policy.clone(),
            policy_enforcement: response.policy_enforcement.clone(),
            reasoning: response.reasoning.clone().map(Box::new),
            sql: response.sql.clone(),
            sql_elided: response.sql_elided,
        };
        Ok(SubqueryOutput {
            data: response.result,
            tally: Some(tally),
        })
    } else {
        let data = builder.execute_formatted().await?;
        Ok(SubqueryOutput { data, tally: None })
    }
}

/// [`run_jsonld_subquery`], with the result as JSON text.
pub async fn run_jsonld_subquery_json(
    fluree: &Fluree,
    query_json: &JsonValue,
    format: Option<FormatterConfig>,
    execution: QueryExecutionOptions,
) -> Result<SubqueryJson> {
    let builder = jsonld_builder(fluree, query_json, format, execution);
    run_json(builder, has_tracking_opts(query_json)).await
}

/// The connection-scoped builder a JSON-LD sub-query runs on.
fn jsonld_builder<'a>(
    fluree: &'a Fluree,
    query_json: &'a JsonValue,
    format: Option<FormatterConfig>,
    execution: QueryExecutionOptions,
) -> FromQueryBuilder<'a> {
    let builder = fluree
        .query_from()
        .jsonld(query_json)
        .execution_options(execution);
    match format {
        Some(cfg) => builder.format(cfg),
        None => builder,
    }
}

/// Execute a SPARQL sub-query through the connection (`query_from()`)
/// path.
///
/// The SPARQL string carries its own `FROM <ledger>` dataset clause; the
/// connection builder routes through nameservice / snapshot loading
/// without extra wiring.
///
/// `tracking` accepts the full [`TrackingOptions`] surface (selective
/// `meta` flags, `max_fuel`). `None` runs the non-tracked builder path;
/// `Some(opts)` runs the tracked path with those options applied.
///
/// `policy` carries the per-alias policy inputs (identity / policy-class /
/// inline policy) the dispatcher resolved from the merged envelope/sub opts.
/// SPARQL bodies have no `opts` block, so this is the only channel that can
/// enforce per-identity policy on a SPARQL alias. When it carries any policy
/// input, execution routes through the opts-aware connection path
/// (`query_connection_sparql_with_opts`); otherwise it's the plain path.
///
/// `format` overrides the default per-language output format when set.
/// `None` preserves the original SPARQL Results JSON default.
pub async fn run_sparql_subquery(
    fluree: &Fluree,
    sparql: &str,
    policy: Option<GovernanceOptions>,
    tracking: Option<TrackingOptions>,
    format: Option<FormatterConfig>,
    execution: QueryExecutionOptions,
) -> Result<SubqueryOutput> {
    let tracked = tracking.is_some();
    let builder = sparql_builder(fluree, sparql, policy, tracking, format, execution);
    if tracked {
        let response = builder
            .execute_tracked()
            .await
            .map_err(|e| ApiError::http(e.status, e.error))?;
        let tally = TrackingTally {
            time: response.time.clone(),
            fuel: response.fuel,
            policy: response.policy.clone(),
            policy_enforcement: response.policy_enforcement.clone(),
            reasoning: response.reasoning.clone().map(Box::new),
            sql: response.sql.clone(),
            sql_elided: response.sql_elided,
        };
        Ok(SubqueryOutput {
            data: response.result,
            tally: Some(tally),
        })
    } else {
        let data = builder.execute_formatted().await?;
        Ok(SubqueryOutput { data, tally: None })
    }
}

/// [`run_sparql_subquery`], with the result as JSON text.
pub async fn run_sparql_subquery_json(
    fluree: &Fluree,
    sparql: &str,
    policy: Option<GovernanceOptions>,
    tracking: Option<TrackingOptions>,
    format: Option<FormatterConfig>,
    execution: QueryExecutionOptions,
) -> Result<SubqueryJson> {
    let tracked = tracking.is_some();
    let builder = sparql_builder(fluree, sparql, policy, tracking, format, execution);
    run_json(builder, tracked).await
}

/// The connection-scoped builder a SPARQL sub-query runs on.
fn sparql_builder<'a>(
    fluree: &'a Fluree,
    sparql: &'a str,
    policy: Option<GovernanceOptions>,
    tracking: Option<TrackingOptions>,
    format: Option<FormatterConfig>,
    execution: QueryExecutionOptions,
) -> FromQueryBuilder<'a> {
    // Only attach the policy channel when there's an actual policy input —
    // an empty `GovernanceOptions` would needlessly divert from the
    // plain path (and `connection_opts` takes precedence over it).
    let policy = policy.filter(GovernanceOptions::has_any_policy_inputs);

    let mut builder = fluree.query_from().sparql(sparql);
    if let Some(opts) = tracking {
        builder = builder.tracking(opts);
    }
    builder = builder.execution_options(execution);
    if let Some(qc) = policy {
        builder = builder.connection_opts(qc);
    }
    if let Some(cfg) = format {
        builder = builder.format(cfg);
    }
    builder
}

/// Run `builder` for its result as JSON text, tracked when `tracked`.
async fn run_json(builder: FromQueryBuilder<'_>, tracked: bool) -> Result<SubqueryJson> {
    let limit = builder.byte_limit();
    if tracked {
        let answer = builder.execute_tracked_json().await?;
        // As the value form reports it: a tally whatever the tracker kept.
        let tally = answer.tally().cloned().unwrap_or(TrackingTally {
            time: None,
            fuel: None,
            policy: None,
            policy_enforcement: None,
            reasoning: None,
            sql: None,
            sql_elided: None,
        });
        Ok(SubqueryJson {
            text: answer.into_result(),
            tally: Some(tally),
            limit,
        })
    } else {
        let text = builder.execute_formatted_json_text().await?;
        Ok(SubqueryJson {
            text,
            tally: None,
            limit,
        })
    }
}

/// Does this JSON-LD query body request tracking via `opts.meta` or
/// `opts.max-fuel` (in any spelling)?
///
/// Mirrors the same shapes the single-query HTTP handler recognises so a
/// caller can hand-roll an `opts` block without learning a new vocab.
fn has_tracking_opts(query_json: &JsonValue) -> bool {
    let Some(opts) = query_json.get("opts") else {
        return false;
    };
    if let Some(meta) = opts.get("meta") {
        match meta {
            JsonValue::Bool(true) => return true,
            JsonValue::Object(obj) if !obj.is_empty() => return true,
            _ => {}
        }
    }
    opts.get("max-fuel").is_some()
        || opts.get("max_fuel").is_some()
        || opts.get("maxFuel").is_some()
}
