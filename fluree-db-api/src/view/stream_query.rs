//! Streaming SELECT query execution: NDJSON record output.
//!
//! This is the API-side producer behind the server's `/v1/fluree/stream/query`
//! endpoint. It shares the engine (planner + operators) with the buffered
//! [`query`](crate::Fluree::query) path and diverges only at the driver: instead
//! of collecting batches into a `Vec`, it formats and flushes each batch as an
//! NDJSON `row` record via a [`BatchSink`], so rows reach the client
//! incrementally and a long-running query can keep bytes flowing.
//!
//! Flow: the handler calls [`Fluree::plan_stream_query`] first (parse +
//! eligibility + plan) so parse errors and unsupported query shapes surface as
//! a clean `4xx` *before* the `200 OK` stream is committed; it then `spawn`s
//! [`Fluree::run_stream_query`] with the plan, wiring the receiver into the
//! response body. Heartbeats are injected by the
//! transport layer (the server), not here.

use bytes::Bytes;
use tokio::sync::mpsc;

use crate::format::iri::IriCompactor;
use crate::format::ndjson_stream;
use crate::format::sparql;
use crate::query::helpers::build_query_result;
use crate::view::{GraphDb, QueryInput};
use crate::{
    ApiError, DataSetDb, ExecutableQuery, Fluree, QueryExecutionOptions, QueryResult, Result,
    Tracker, VarRegistry,
};

use fluree_db_query::execute::{
    execute_prepared_streaming, BatchSink, ContextConfig, PrepareConfig,
};

/// An owned query body for a streaming request.
///
/// Owned (not borrowed) so the producer can run inside a `spawn`ed `'static`
/// task after the request body has been consumed.
pub enum OwnedStreamQuery {
    /// SPARQL query text.
    Sparql(String),
    /// JSON-LD query document.
    JsonLd(serde_json::Value),
}

impl OwnedStreamQuery {
    fn as_input(&self) -> QueryInput<'_> {
        match self {
            OwnedStreamQuery::Sparql(s) => QueryInput::Sparql(s),
            OwnedStreamQuery::JsonLd(j) => QueryInput::JsonLd(j),
        }
    }
}

/// A parsed, validated, planned streaming query, ready to execute.
///
/// Produced by [`Fluree::plan_stream_query`] and consumed by
/// [`Fluree::run_stream_query`]. All fields are owned so the plan can move into
/// a spawned task.
pub struct StreamQueryPlan {
    vars: VarRegistry,
    parsed: fluree_db_query::ir::Query,
    executable: ExecutableQuery,
    /// The view execution reads: the one planned against, or a reasoning
    /// index's generation answering in its place with that view's policy.
    view: GraphDb,
    /// When a reasoning index answers, the reasoning outcome naming it: the
    /// run reports it in its tracker, as a buffered query does when it plans.
    served_reasoning: Option<fluree_db_core::ReasoningTally>,
}

/// A parsed, validated, planned streaming query against a dataset (connection /
/// multi-ledger / policy path). Produced by [`Fluree::plan_stream_query_dataset`]
/// and consumed by [`Fluree::run_stream_query_dataset`].
pub struct StreamDatasetPlan {
    vars: VarRegistry,
    parsed: fluree_db_query::ir::Query,
    executable: ExecutableQuery,
    /// The dataset over a reasoning index's generation, when one answers:
    /// execution reads it in place of the dataset handed to the run, and the
    /// run reports the index in its tracker.
    served: Option<super::query::IndexAnswer<DataSetDb>>,
}

impl StreamDatasetPlan {
    /// The head record's variable names, before the run, for a query that
    /// names its columns; `None` for `SELECT *`, whose head the run gives.
    pub fn named_head(&self) -> Option<Vec<String>> {
        sparql::named_head(&self.parsed.output, &self.vars)
    }
}

impl Fluree {
    /// Parse, validate, and plan a streaming SELECT query.
    ///
    /// Returns an error (for the handler to map to `4xx`) on parse failure, on
    /// SPARQL dataset clauses, or for query shapes the streaming endpoint does
    /// not support: ASK, CONSTRUCT/DESCRIBE, `selectOne`, and hydration queries
    /// (which need async database access during formatting). Those remain on
    /// the buffered `/query` endpoint.
    pub async fn plan_stream_query(
        &self,
        db: &GraphDb,
        input: &OwnedStreamQuery,
    ) -> Result<StreamQueryPlan> {
        self.plan_stream_query_with_options(db, input, &QueryExecutionOptions::default())
            .await
    }

    /// [`Fluree::plan_stream_query`] with execution options. Planning consults
    /// `server_identity`, the auth-layer-verified caller identity that
    /// `f:overrideControl` gates on; the default is anonymous.
    pub async fn plan_stream_query_with_options(
        &self,
        db: &GraphDb,
        input: &OwnedStreamQuery,
        options: &QueryExecutionOptions,
    ) -> Result<StreamQueryPlan> {
        let input = input.as_input();
        let params = options.sparql_params(&input)?;

        let (vars, mut parsed) = match &input {
            QueryInput::JsonLd(json) => {
                if !options.view_is_the_dataset {
                    super::query::refuse_cross_ledger_from(db, json)?;
                }
                crate::query::helpers::parse_jsonld_query(
                    json,
                    &db.snapshot,
                    db.default_context.as_ref(),
                    None,
                )?
            }
            QueryInput::Sparql(sparql) => {
                self.validate_sparql_for_view(options.sparql_parse(), sparql)?;
                crate::query::helpers::parse_sparql_to_ir(
                    options.sparql_parse(),
                    sparql,
                    &db.snapshot,
                    db.default_context.as_ref(),
                    params,
                    options.rdf_list_view(),
                )?
            }
        };

        super::query::maybe_wrap_for_graph_source(db, &mut parsed);
        super::query::guard_graph_source_patterns(
            db,
            &parsed,
            super::query::QuerySyntax::of(&input),
        )?;

        ensure_streamable(&mut parsed, &vars)?;

        let mut executable = self
            .build_executable_for_view(db, &parsed, options.server_identity.as_ref())
            .await?;
        // Planned before the run has a tracker: the run reports the index. A
        // streamed run is tracked (its `end` record carries the tally), so the
        // answer names the rules too.
        let (view, served_reasoning) = match self.index_answer(db, &mut executable, true).await? {
            Some(answer) => (answer.view, Some(answer.reasoning)),
            None => (db.clone(), None),
        };

        Ok(StreamQueryPlan {
            vars,
            parsed,
            executable,
            view,
            served_reasoning,
        })
    }

    /// Execute a planned streaming query, emitting NDJSON records into `tx`.
    ///
    /// Sends the `head` record, then one `row` record per result row as batches
    /// arrive, then exactly one terminal record (`end` on success, `error` on
    /// failure). Backpressure is natural: a full channel suspends the producer
    /// at the next `tx.send`, pausing execution.
    ///
    /// Intended to be `tokio::spawn`ed by the HTTP handler. Reads the view the
    /// plan holds, so it runs under the policy the query was planned with.
    ///
    /// NOT wrapped by the residency retry loop (`query_with_options`): rows
    /// are emitted before execution completes, so a residency miss
    /// mid-stream cannot be re-run transparently. Residency-mode peers
    /// (wasm32 browser) must use the buffered query entry instead.
    pub async fn run_stream_query(
        &self,
        plan: StreamQueryPlan,
        tracker: Tracker,
        options: QueryExecutionOptions,
        tx: mpsc::Sender<Bytes>,
    ) {
        // Charge the one-time query floor for fuel-model parity with the
        // buffered `/query` path. A sub-floor `max-fuel` surfaces as an
        // immediate error terminal.
        if let Err(e) = crate::query::helpers::charge_query_floor(&tracker) {
            let _ = tx
                .send(bytes::Bytes::from(ndjson_stream::error_record(
                    "fuel_exhausted",
                    &e.to_string(),
                    0,
                )))
                .await;
            return;
        }

        let graph = plan.view;
        if let Some(reasoning) = plan.served_reasoning {
            tracker.record_reasoning(reasoning);
        }

        // Metadata-only result: carries vars/output/context/binary_graph for the
        // formatter; batches stream separately and are never collected here.
        let meta = build_query_result(
            plan.vars,
            plan.parsed,
            Vec::new(),
            Some(graph.t),
            Some(graph.overlay.clone()),
            graph.binary_graph(),
        );

        let (var_names, head_vars) = sparql::compute_head(&meta);
        let compactor = row_compactor(graph.snapshot.shared_namespaces(), &meta.context);

        // Head first: flushes an immediate first byte and starts the idle clock
        // fresh before any (potentially slow) batch pull.
        if tx
            .send(Bytes::from(ndjson_stream::head_record(&var_names)))
            .await
            .is_err()
        {
            return; // client already gone
        }

        let mut sink = NdjsonRowSink {
            result: &meta,
            compactor: &compactor,
            head_vars: &head_vars,
            var_names: &var_names,
            tx: tx.clone(),
            rows: 0,
            buf: String::new(),
        };

        let exec = self
            .execute_view_streaming(
                &graph,
                &meta.vars,
                &plan.executable,
                &tracker,
                &options,
                &mut sink,
            )
            .await;

        let terminal = match exec {
            Ok(()) => {
                let tally = tracker.tally();
                ndjson_stream::end_record(
                    sink.rows,
                    meta.t,
                    tracker.current_fuel(),
                    tally.as_ref().and_then(|t| t.time.as_deref()),
                    tally.as_ref().and_then(|t| t.policy_enforcement.as_ref()),
                    tally.as_ref().and_then(|t| t.reasoning.as_deref()),
                )
            }
            Err(err) => {
                ndjson_stream::error_record(query_error_code(&err), &err.to_string(), sink.rows)
            }
        };
        let _ = tx.send(Bytes::from(terminal)).await;
    }

    /// Streaming sibling of `execute_view_internal_with_r2rml`: builds the same
    /// single-ledger execution context (via the shared `view_context_config!`
    /// macro), but drives `execute_prepared_streaming` with `sink` instead of
    /// collecting batches.
    async fn execute_view_streaming<S: BatchSink>(
        &self,
        db: &GraphDb,
        vars: &VarRegistry,
        executable: &ExecutableQuery,
        tracker: &Tracker,
        options: &QueryExecutionOptions,
        sink: &mut S,
    ) -> std::result::Result<(), fluree_db_query::QueryError> {
        // Sibling of the buffered `execute_view_tracked_with_r2rml`: record
        // whether policy governs this request before executing, so the terminal
        // `end` record answers "was this enforced?" the same way the buffered
        // response does.
        tracker.record_policy_enforcement(super::policy_enforcement(
            db,
            executable.graph_policies.as_deref(),
        ));

        let db_ref = db.as_graph_db_ref();
        let union = super::union_default_dataset(db, executable);
        // Wire R2RML so a graph-source query that routed through the
        // single-ledger streaming path applies its mapping (parity with the
        // buffered `execute_view_internal_with_r2rml`); no-op without `iceberg`
        // and never consulted for plain queries.
        let r2rml = crate::r2rml_provider!(self);
        crate::graph_source::prepare_graph_sources(
            [db],
            executable.graph_policies.as_deref(),
            &r2rml,
            options,
        )?;
        let mut prepare_config = PrepareConfig::current(db.binary_store.as_ref());
        prepare_config.planning = prepare_config.planning.with_dataset_scope(union.as_ref());
        let prepare_config = prepare_config
            .with_graph_sources(&r2rml)
            .with_target(db.member_kind())
            .with_view(super::view_reads(db, executable, union.as_ref()))
            .for_request(Some(tracker), options.cancellation.as_ref());
        let prepared = fluree_db_query::execute::prepare_execution_with_config(
            db_ref,
            executable,
            &prepare_config,
        )
        .await
        .map_err(|e| e.name_variables(vars))?;

        view_context_config!(
            config,
            self,
            db,
            executable,
            tracker,
            options,
            Some((&r2rml, &r2rml)),
        );
        config.dataset = union.as_ref();

        execute_prepared_streaming(db_ref, vars, prepared, config, sink).await
    }

    /// Build a policy-wrapped `DataSetDb` for a streaming connection/dataset
    /// query (handles `from`/`fromNamed`, multi-ledger, and identity/policy via
    /// the same builder as `/query`'s connection path). Always returns a dataset
    /// — single-source specs yield a single-graph dataset — so the streaming
    /// producer is uniform.
    pub async fn build_stream_dataset(&self, query_json: &serde_json::Value) -> Result<DataSetDb> {
        self.build_stream_dataset_with_options(query_json, &QueryExecutionOptions::default())
            .await
    }

    /// [`Fluree::build_stream_dataset`] with execution options, whose
    /// `server_identity` is stamped onto the parsed governance so global and
    /// per-source policy overrides are gated on the verified caller.
    pub async fn build_stream_dataset_with_options(
        &self,
        query_json: &serde_json::Value,
        options: &QueryExecutionOptions,
    ) -> Result<DataSetDb> {
        let (spec, qc_opts) = crate::query::helpers::parse_dataset_spec_as(
            query_json,
            options.server_identity.as_ref(),
        )?;
        if spec.is_empty() {
            return Err(ApiError::invalid_query(
                "Missing ledger specification in connection query",
            ));
        }
        self.build_dataset_for_connection(&spec, &qc_opts).await
    }

    /// Build a policy-wrapped `DataSetDb` from an explicit spec + connection
    /// options. Used by the ledger-scoped streaming SPARQL path, where the
    /// server builds the `DatasetSpec` from `FROM`/`FROM NAMED` clauses and the
    /// `GovernanceOptions` from the resolved identity + policy headers.
    pub async fn build_stream_dataset_from_spec(
        &self,
        spec: &crate::DatasetSpec,
        qc_opts: &crate::GovernanceOptions,
    ) -> Result<DataSetDb> {
        self.build_dataset_for_connection(spec, qc_opts).await
    }

    /// Build a policy-wrapped `DataSetDb` for a connection-scoped SPARQL query
    /// by extracting the (cross-ledger) dataset from its `FROM`/`FROM NAMED`
    /// clauses — the no-ledger `/stream/query` SPARQL form.
    pub async fn build_stream_dataset_for_sparql(
        &self,
        sparql: &str,
        qc_opts: &crate::GovernanceOptions,
    ) -> Result<DataSetDb> {
        self.build_stream_dataset_for_sparql_with_options(
            sparql,
            qc_opts,
            &QueryExecutionOptions::default(),
        )
        .await
    }

    /// [`Self::build_stream_dataset_for_sparql`], reading the parse `options`
    /// hands over (see [`QueryExecutionOptions::with_sparql_parse`]) rather
    /// than parsing the text again.
    pub async fn build_stream_dataset_for_sparql_with_options(
        &self,
        sparql: &str,
        qc_opts: &crate::GovernanceOptions,
        options: &QueryExecutionOptions,
    ) -> Result<DataSetDb> {
        let ast = options.parse_sparql(sparql, None)?;
        let spec = crate::query::helpers::extract_sparql_dataset_spec(&ast)?;
        if spec.is_empty() {
            return Err(ApiError::invalid_query(
                "Missing dataset specification in SPARQL connection query (no FROM / FROM NAMED)",
            ));
        }
        self.build_dataset_for_connection(&spec, qc_opts).await
    }

    /// Parse, validate, and plan a streaming SELECT against a dataset. SPARQL
    /// FROM/FROM NAMED are allowed here (validated at dataset build); the
    /// unsupported shapes ([`ensure_streamable`]) are still rejected.
    pub async fn plan_stream_query_dataset(
        &self,
        dataset: &DataSetDb,
        input: &OwnedStreamQuery,
    ) -> Result<StreamDatasetPlan> {
        self.plan_stream_query_dataset_with_options(
            dataset,
            input,
            &QueryExecutionOptions::default(),
        )
        .await
    }

    /// [`Fluree::plan_stream_query_dataset`] with execution options. Planning
    /// consults `server_identity`, the auth-layer-verified caller identity that
    /// `f:overrideControl` gates on; the default is anonymous.
    pub async fn plan_stream_query_dataset_with_options(
        &self,
        dataset: &DataSetDb,
        input: &OwnedStreamQuery,
        options: &QueryExecutionOptions,
    ) -> Result<StreamDatasetPlan> {
        let primary = dataset
            .primary()
            .ok_or_else(|| ApiError::query("Dataset has no graphs for query execution"))?;
        let input = input.as_input();
        let params = options.sparql_params(&input)?;

        let (vars, mut parsed) = match &input {
            QueryInput::JsonLd(json) => crate::query::helpers::parse_jsonld_query_for_dataset(
                json,
                &primary.snapshot,
                primary.default_context.as_ref(),
                None,
                dataset,
            )?,
            QueryInput::Sparql(sparql) => crate::query::helpers::parse_sparql_to_ir(
                options.sparql_parse(),
                sparql,
                &primary.snapshot,
                primary.default_context.as_ref(),
                params,
                options.rdf_list_view(),
            )?,
        };

        super::query::maybe_wrap_for_graph_source(primary, &mut parsed);
        super::query::guard_dataset_graph_source_patterns(
            dataset,
            &parsed,
            super::query::QuerySyntax::of(&input),
        )?;
        ensure_streamable(&mut parsed, &vars)?;

        let mut executable = self
            .build_executable_for_dataset(dataset, &parsed, options.server_identity.as_ref())
            .await?;
        // Planned before the run has a tracker: the run reports the index,
        // with its rules, as for a single view.
        let served = self
            .dataset_index_answer(dataset, &mut executable, true)
            .await?;
        Ok(StreamDatasetPlan {
            vars,
            parsed,
            executable,
            served,
        })
    }

    /// Execute a planned streaming dataset query, emitting NDJSON records into
    /// `tx`. Same record protocol as [`run_stream_query`](Self::run_stream_query);
    /// policy enforcers ride on the runtime dataset's per-graph refs and are
    /// applied identically to the buffered dataset path. Owns the `DataSetDb`
    /// (Arc-backed) so it can run in a spawned task.
    pub async fn run_stream_query_dataset(
        &self,
        dataset: DataSetDb,
        mut plan: StreamDatasetPlan,
        tracker: Tracker,
        options: QueryExecutionOptions,
        tx: mpsc::Sender<Bytes>,
    ) {
        let dataset = match plan.served.take() {
            Some(answer) => answer.report(Some(&tracker)),
            None => dataset,
        };
        if let Err(e) = crate::query::helpers::charge_query_floor(&tracker) {
            let _ = tx
                .send(Bytes::from(ndjson_stream::error_record(
                    "fuel_exhausted",
                    &e.to_string(),
                    0,
                )))
                .await;
            return;
        }

        let Some(primary) = dataset.primary() else {
            let _ = tx
                .send(Bytes::from(ndjson_stream::error_record(
                    "internal",
                    "dataset has no graphs",
                    0,
                )))
                .await;
            return;
        };

        // Metadata-only result with the dataset-wide t/overlay and the primary
        // view's binary graph + namespaces — matching how the buffered dataset
        // path builds its result and formats SELECT rows against the primary.
        let meta = build_query_result(
            plan.vars,
            plan.parsed,
            Vec::new(),
            dataset.result_t(),
            dataset.composite_overlay(),
            primary.binary_graph(),
        );
        let (var_names, head_vars) = sparql::compute_head(&meta);
        let compactor = row_compactor(primary.snapshot.shared_namespaces(), &meta.context);

        if tx
            .send(Bytes::from(ndjson_stream::head_record(&var_names)))
            .await
            .is_err()
        {
            return;
        }

        let mut sink = NdjsonRowSink {
            result: &meta,
            compactor: &compactor,
            head_vars: &head_vars,
            var_names: &var_names,
            tx: tx.clone(),
            rows: 0,
            buf: String::new(),
        };

        // Mirror the buffered dataset path's R2RML wiring: with `iceberg` on,
        // a mapped graph source resolves through `FlureeR2rmlProvider` (the
        // provider is only consulted for graph-source patterns, so plain
        // queries pay nothing); otherwise the no-op provider stands in.
        let r2rml = crate::r2rml_provider!(self);
        let exec = self
            .execute_dataset_into_with_r2rml(
                &dataset,
                &meta.vars,
                &plan.executable,
                &tracker,
                crate::R2rmlProviders {
                    provider: &r2rml,
                    table_provider: &r2rml,
                },
                &options,
                &mut sink,
            )
            .await
            .map(|_| ());

        let terminal = match exec {
            Ok(()) => {
                let tally = tracker.tally();
                ndjson_stream::end_record(
                    sink.rows,
                    meta.t,
                    tracker.current_fuel(),
                    tally.as_ref().and_then(|t| t.time.as_deref()),
                    tally.as_ref().and_then(|t| t.policy_enforcement.as_ref()),
                    tally.as_ref().and_then(|t| t.reasoning.as_deref()),
                )
            }
            Err(err) => {
                ndjson_stream::error_record(api_error_code(&err), &err.to_string(), sink.rows)
            }
        };
        let _ = tx.send(Bytes::from(terminal)).await;
    }
}

/// Machine-readable terminal `error` code for a query-engine error, so clients
/// can distinguish a timeout from fuel exhaustion from an invalid query.
fn query_error_code(e: &fluree_db_query::QueryError) -> &'static str {
    use fluree_db_core::QueryCancellationReason as Reason;
    use fluree_db_query::QueryError as QE;
    match e {
        QE::FuelLimitExceeded(_) => "fuel_exhausted",
        QE::Cancelled {
            reason: Reason::Timeout,
        } => "timeout",
        QE::Cancelled { .. } => "cancelled",
        QE::ResourceLimit(_) => "resource_limit",
        // Virtual-dataset (R2RML) unsupported-pattern refusal — a distinct code
        // (mirrors the server `@type` `err:r2rml/UnsupportedPattern`) so the
        // streaming path is as machine-discriminable as the buffered one.
        QE::R2rmlUnsupportedPattern { .. } => "r2rml_unsupported_pattern",
        QE::GraphSourceUnmapped { .. } => "graph_source_unmapped",
        QE::GraphSourceUnsupported { .. } => "graph_source_unsupported",
        QE::GraphSourceCall(_) => "graph_source_call",
        QE::GraphSourceNotAGraph { .. } => "graph_source_not_a_graph",
        QE::InvalidQuery(_)
        | QE::UngroupedRead(_)
        | QE::LookupInput(_)
        | QE::InvalidFilter(_)
        | QE::InvalidExpression(_) => "invalid_query",
        _ => "internal",
    }
}

/// Terminal `error` code for the dataset path, whose errors are `ApiError`
/// (usually wrapping a `QueryError`).
fn api_error_code(e: &ApiError) -> &'static str {
    match e {
        ApiError::Query(qe) => query_error_code(qe),
        _ => "internal",
    }
}

/// Buffered [`BatchSink`] that collects batches into a `Vec` — the dataset
/// buffered path's collector, mirroring the query crate's internal `VecSink`.
#[derive(Default)]
pub(crate) struct CollectSink {
    pub(crate) batches: Vec<fluree_db_query::binding::Batch>,
}

impl BatchSink for CollectSink {
    async fn push(
        &mut self,
        batch: fluree_db_query::binding::Batch,
    ) -> std::result::Result<(), fluree_db_query::QueryError> {
        self.batches.push(batch);
        Ok(())
    }
}

/// The compactor for streamed rows. Rows are the `bindings` entries `/query`
/// returns, so they take its SPARQL-results profile: absolute IRIs, since a
/// row carries no prefix map to expand a compact one against.
fn row_compactor(
    namespaces: std::sync::Arc<fluree_db_core::NamespaceTable>,
    context: &crate::ParsedContext,
) -> IriCompactor {
    IriCompactor::new(namespaces, context)
        .with_absolute_iris(crate::format::FormatterConfig::sparql_json().absolute_iris)
}

/// Reject query shapes the streaming endpoint does not support, before the
/// response starts, and make the rest safe to stream.
///
/// Uses `QueryError::InvalidQuery` (not `ApiError::query`, which maps to a 500)
/// so these client mistakes surface as a `4xx`.
///
/// Stream rows are SPARQL-results bindings, which have no list type, so a
/// JSON-LD query that projects a per-group list (a variable the WHERE binds
/// that its grouping neither keys, aggregates nor binds) is refused here:
/// explicitly, or through `select *` when `/query` would return one (the
/// grouping does not run on the streaming lane). It used to stream one row per
/// list element — a cartesian product across list columns. A projected
/// variable nothing binds is refused as unbound. The plan's output is then set
/// to refuse per-group lists outright.
///
/// A grouped query whose HAVING, SELECT expressions or ORDER BY read a
/// variable its grouping does not produce is refused here too, with the error
/// `/query` returns: the plan that finds it is built after the response starts.
fn ensure_streamable(query: &mut fluree_db_query::ir::Query, vars: &VarRegistry) -> Result<()> {
    use fluree_db_query::ir::UngroupedProjection;
    let reject = |what: &str| {
        Err(ApiError::Query(fluree_db_query::QueryError::InvalidQuery(
            format!("{what} queries are not supported on the streaming endpoint; use /query"),
        )))
    };
    let invalid = |message: String| {
        Err(ApiError::Query(fluree_db_query::QueryError::InvalidQuery(
            message,
        )))
    };
    let output = &query.output;
    if output.is_ask() {
        return reject("ASK");
    }
    if output.construct_template().is_some() {
        return reject("CONSTRUCT/DESCRIBE");
    }
    if output.is_select_one() {
        return reject("selectOne");
    }
    if output.has_hydration() {
        return reject("hydration");
    }
    let Some(grouping) = &query.grouping else {
        query
            .output
            .set_ungrouped_projection(UngroupedProjection::Reject);
        return Ok(());
    };
    // The variables the plan's WHERE binds, trailing VALUES included.
    let where_vars: std::collections::HashSet<fluree_db_query::VarId> =
        fluree_db_query::ir::pattern::produced_vars_of(&query.patterns)
            .into_iter()
            .chain(
                query
                    .post_values
                    .iter()
                    .flat_map(fluree_db_query::ir::PostValues::produced_vars),
            )
            .collect();
    let where_list: Vec<fluree_db_query::VarId> = where_vars.iter().copied().collect();
    if let Some(read) = grouping.first_ungrouped_read(
        &where_list,
        &query.order_binds,
        &query.ordering,
        output.projected_vars().as_deref(),
        output.ungrouped_projection(),
    ) {
        return Err(ApiError::Query(
            fluree_db_query::QueryError::UngroupedRead(read).name_variables(vars),
        ));
    }
    if output.ungrouped_projection() == UngroupedProjection::PerGroupList {
        let produced: std::collections::HashSet<fluree_db_query::VarId> = grouping
            .group_by_vars()
            .chain(grouping.aggregates().map(|spec| spec.output_var))
            .chain(grouping.binds().map(|(var, _)| *var))
            .collect();
        match output.projected_vars() {
            Some(projected) => {
                if let Some(var) = projected.iter().find(|v| !produced.contains(v)) {
                    return if where_vars.contains(var) {
                        invalid(format!(
                            "list-valued column {} cannot be streamed as SPARQL-results \
                             rows: it is neither a groupBy key nor an aggregate; aggregate it \
                             (e.g. with group-concat) or use /query",
                            vars.name(*var)
                        ))
                    } else {
                        // The plan-time error `/query` returns for it.
                        invalid(
                            fluree_db_query::ir::UngroupedRead {
                                var: *var,
                                stage: fluree_db_query::ir::ReadStage::UnboundProjection,
                            }
                            .named_message(vars),
                        )
                    };
                }
            }
            // `select *` under `groupBy` on `/query`: the streaming lane
            // returns the keys and aggregates only, and streams the same. The
            // `GroupByOperator` lane also returns every other variable the
            // WHERE binds, as a per-group list.
            None if grouping.aggregates_stream() => {}
            None => {
                let mut lists: Vec<&str> = where_vars
                    .iter()
                    .filter(|v| !produced.contains(v))
                    .map(|v| vars.name(*v))
                    .filter(|name| !crate::format::is_internal_var_name(name))
                    .collect();
                if !lists.is_empty() {
                    lists.sort_unstable();
                    return invalid(format!(
                        "select * under groupBy includes list-valued columns ({}), which cannot \
                         be streamed as SPARQL-results rows; project the groupBy keys and \
                         aggregates, or use /query",
                        lists.join(", ")
                    ));
                }
            }
        }
    }
    query
        .output
        .set_ungrouped_projection(UngroupedProjection::Reject);
    Ok(())
}

/// [`BatchSink`] that formats each batch as NDJSON `row` records and flushes
/// them to the response channel. Reuses one `String` buffer across batches.
struct NdjsonRowSink<'a> {
    result: &'a QueryResult,
    compactor: &'a IriCompactor,
    head_vars: &'a [fluree_db_query::VarId],
    var_names: &'a [String],
    tx: mpsc::Sender<Bytes>,
    rows: u64,
    buf: String,
}

impl BatchSink for NdjsonRowSink<'_> {
    async fn push(
        &mut self,
        batch: fluree_db_query::binding::Batch,
    ) -> std::result::Result<(), fluree_db_query::QueryError> {
        self.buf.clear();
        let n = sparql::stream_ndjson_rows(
            &mut self.buf,
            self.result,
            &batch,
            self.head_vars,
            self.var_names,
            self.compactor,
        )
        .map_err(|e| fluree_db_query::QueryError::Internal(format!("stream format error: {e}")))?;
        self.rows += n as u64;

        let bytes = Bytes::from(std::mem::take(&mut self.buf));
        self.tx.send(bytes).await.map_err(|_| {
            // Receiver dropped — the client disconnected. Abort execution.
            fluree_db_query::QueryError::Cancelled {
                reason: fluree_db_core::QueryCancellationReason::ClientDisconnected,
            }
        })?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::ensure_streamable;
    use fluree_db_query::ir::{ConstructTemplate, Query, QueryOutput};
    use fluree_db_query::VarRegistry;

    fn query_with(output: QueryOutput) -> Query {
        let mut query = Query::new(Default::default());
        query.output = output;
        query
    }

    /// The WHERE-dedup license for CONSTRUCT and ASK (#1700 follow-up;
    /// `result_is_multiplicity_blind` in fluree-db-query's
    /// `execute::operator_tree`) counts on this endpoint refusing both output
    /// forms: a streaming serializer emits solutions as they arrive and cannot
    /// canonicalize after the fact, so if either rejection is ever lifted the
    /// new path must dedup its triples itself — or the license must be
    /// revoked. See `every_output_format_collapses_or_rejects_construct` in
    /// `it_query_construct.rs` for the non-streaming half of the same gate.
    #[test]
    fn streaming_endpoint_keeps_rejecting_construct_and_ask() {
        let vars = VarRegistry::new();
        assert!(
            ensure_streamable(
                &mut query_with(QueryOutput::Construct(ConstructTemplate::new(Vec::new()))),
                &vars
            )
            .is_err(),
            "streaming CONSTRUCT would bypass Graph::canonicalize and observe \
             WHERE-level dedup"
        );
        assert!(
            ensure_streamable(&mut query_with(QueryOutput::Ask), &vars).is_err(),
            "streaming ASK has no row stream to emit; its boolean is computed \
             from solution-sequence emptiness on the buffered path"
        );
    }
}
