//! Query execution against GraphDb
//!
//! Provides `query` and related methods that execute queries against
//! a GraphDb, respecting policy and reasoning wrappers.

use crate::query::helpers::{
    build_query_result, charge_query_floor, input_fuel_limit, limits_tracker, lower_sparql_ast,
    parse_and_validate_sparql, parse_and_validate_sparql_from, parse_cypher_to_ir,
    parse_jsonld_query, prepare_for_execution, sparql_ast_has_dataset, tracked_query_tracker,
    tracker_for_input_limits,
};
use crate::view::{DataSetDb, GraphDb, QueryInput};
use crate::{
    ApiError, ExecutableQuery, Fluree, QueryExecutionOptions, QueryResult, Result, Tracker,
    TrackingOptions,
};
use fluree_db_core::VerifiedIdentity;
use fluree_db_query::execute::{
    execute_prepared, prepare_execution_with_config, ContextConfig, PrepareConfig,
};
use fluree_db_query::ir::{GraphName, Pattern};
use fluree_db_query::r2rml::{R2rmlProvider, R2rmlTableProvider};
use fluree_db_query::temporal_mode::DefaultGraphShape;
use serde_json::Value as JsonValue;

/// A query lowered for one view, before planning.
pub(crate) enum LoweredViewQuery {
    /// A SPARQL `FROM` naming graphs of this ledger: a within-ledger dataset.
    Dataset {
        dataset: Box<DataSetDb>,
        ast: Box<fluree_db_sparql::SparqlAst>,
    },
    View(Box<LoweredView>),
}

pub(crate) struct LoweredView {
    pub(crate) vars: crate::VarRegistry,
    pub(crate) parsed: fluree_db_query::ir::Query,
    fuel_limit: Option<u64>,
    tracker: Tracker,
    parse_ms: f64,
}

/// A lowered query's run: executed, or answered by the check that runs once
/// its executable is built.
pub(crate) enum ViewRun<E, T> {
    Executed(E),
    Answered(T),
}

/// A `before_execute` check that never answers: the query executes.
pub(crate) fn always_execute(_: &ExecutableQuery) -> Option<std::convert::Infallible> {
    None
}

impl<E> ViewRun<E, std::convert::Infallible> {
    pub(crate) fn into_executed(self) -> E {
        match self {
            Self::Executed(executed) => executed,
            Self::Answered(never) => match never {},
        }
    }
}

/// What an explain says besides the plan: which properties of the graph an attached
/// source supplies, as the plan is of the stored ones, and that a policy hides the
/// statistics.
fn explain_notices(mut result: JsonValue, view: &GraphDb) -> JsonValue {
    if let (Some(attached), Some(result)) = (view.attached(), result.as_object_mut()) {
        let sources = attached.sources.iter().map(|source| {
            let live: std::collections::BTreeSet<&str> = source.supplies().collect();
            serde_json::json!({"source": &*source.graph_source_id, "properties": live})
        });
        result.insert("live".into(), sources.collect());
    }
    if view.is_root() {
        return result;
    }
    // Every explain surface emits `plan` as an object; tolerate a different
    // shape rather than panicking inside a diagnostics path.
    if let Some(plan) = result.get_mut("plan").and_then(JsonValue::as_object_mut) {
        plan.insert(
            "reason".into(),
            JsonValue::String(
                "Statistics hidden from this explain by policy; execution still plans \
                 with them. Estimates shown are heuristic."
                    .into(),
            ),
        );
    }
    result
}

/// The content store backing `db`'s binary index, when it participates in
/// the sync residency tier (exposes a miss register): the handle the
/// query-entry retry loop drains misses from, fetches through, and holds
/// the in-flight guard on. `None` on non-residency stores keeps the loop
/// arm dormant even when compiled in.
///
/// Resolved from the snapshot's range provider rather than the connection's
/// backend so the loop uses exactly the store the sync reads went through.
#[cfg(any(target_arch = "wasm32", feature = "residency"))]
fn residency_content_store(
    db: &GraphDb,
) -> Option<std::sync::Arc<dyn fluree_db_core::ContentStore>> {
    crate::residency::content_store(&db.snapshot)
}

/// A JSON-LD query on a view reads that view's ledger, whole, at the view's
/// time. Its dataset, read as the engine's parser reads it (`opts` first), may
/// name only that: the ledger's own address in any spelling, as a default
/// graph, with nothing of its own beside the address (no graph, time, alias
/// or other member option). The view reads nothing else a dataset can say
/// (another ledger, a graph of this one, a pin, named graphs, a history range)
/// and would answer from itself instead, so each is refused, as is a dataset
/// that does not parse: the connection query (`query_from()`) reads them.
pub(super) fn refuse_cross_ledger_from(db: &GraphDb, json: &JsonValue) -> Result<()> {
    let target = &db.snapshot.ledger_id;
    let refuse = |what: String| {
        ApiError::invalid_query(format!(
            "{what}, but this query runs on a view of '{target}', which reads only that \
             ledger, whole, at the view's time. Use query_from() to query a dataset"
        ))
    };
    let spec = crate::dataset::DatasetSpec::from_json(json)
        .map_err(|e| refuse(format!("The query's dataset does not parse ({e})")))?;
    if spec.history_range.is_some() {
        return Err(refuse("The query names a history range (`to`)".to_string()));
    }
    if let Some(named) = spec.named_graphs.first() {
        return Err(refuse(format!(
            "JSON-LD fromNamed '{}' names a named graph",
            named.written()
        )));
    }
    for source in &spec.default_graphs {
        let whole_ledger = source
            .address()
            .is_some_and(|address| address.is_own_address(target))
            && source.time_spec().is_none()
            && source.alias().is_none()
            && source.policy_override().is_none();
        if !whole_ledger {
            return Err(refuse(format!(
                "JSON-LD from '{}' {}",
                source.written(),
                match source.address() {
                    Some(address) if address.id() != target => {
                        format!("names ledger '{}'", address.id())
                    }
                    Some(_) => "names more than this ledger's own address (a graph, a time, \
                                or another option of its own)"
                        .to_string(),
                    None => "names a graph, not this ledger".to_string(),
                }
            )));
        }
    }
    Ok(())
}

/// If the view was created from a graph source, wrap all top-level patterns
/// in `GRAPH <gs_id> { ... }` so the R2RML provider handles them.
///
/// Skips wrapping if the query already contains a top-level GRAPH pattern
/// (the user explicitly scoped it). Whatever is left outside a `GRAPH` scope
/// after this runs is covered by [`guard_graph_source_patterns`].
pub(crate) fn maybe_wrap_for_graph_source(db: &GraphDb, parsed: &mut fluree_db_query::ir::Query) {
    if let Some(ref gs_id) = db.graph_source_id {
        let has_graph_pattern = parsed
            .patterns
            .iter()
            .any(|p| matches!(p, Pattern::Graph { .. }));
        if !has_graph_pattern {
            let inner = std::mem::take(&mut parsed.patterns);
            parsed.patterns = vec![Pattern::Graph {
                name: GraphName::Iri(gs_id.to_string().into()),
                patterns: inner,
            }];
        }
    }
}

/// Refuse the patterns a graph source cannot evaluate, on the route where the
/// per-scope guard inside `GraphOperator` can never see them.
///
/// A graph-source view is a `LedgerSnapshot::genesis` — zero flakes — because
/// its data lives behind a provider that only the `GRAPH <gs_id>` execution path
/// consults. `maybe_wrap_for_graph_source` puts the query on that path, but it
/// bails out for the *whole* query when the user wrote any `GRAPH` block of
/// their own, leaving the remaining top-level patterns to read the empty native
/// index. Property paths, shortest paths, and subqueries are the patterns the
/// R2RML rewrite cannot lower, so out there they answer with silently-wrong
/// results — `p+` with nothing at all, `p*`/`p?` with the zero-length identity
/// match only — as HTTP 200. This check makes the refusal independent of the
/// query's `GRAPH` structure.
///
/// A plain triple stranded out there is refused too, by
/// [`unroutable_top_level_error`]. It is scoped deliberately to triples in
/// *conjunctive* top-level position, where an empty match provably zeroes the
/// whole result and no query can be returning correct rows today. It does not
/// descend into `OPTIONAL`, `MINUS`, `UNION`, or `EXISTS` bodies: those degrade
/// rather than zero (a vacuous `OPTIONAL` still emits its left side, a vacuous
/// `MINUS` excludes nothing), and a `UNION` branch may carry a nested `GRAPH`
/// block that routes and contributes real rows — so refusing there would reject
/// queries that answer today. Those shapes stay silently degraded pending the
/// routing work; see the graph-source docs.
///
/// Call it *after* the wrap: everything the wrap moved into the graph scope is
/// then already covered by the rewrite guard, so a query with no `GRAPH` block
/// of its own keeps refusing on exactly the route it refuses on today, with the
/// same message. It also means a surviving top-level triple is itself proof the
/// wrap declined — no separate flag needed.
pub(crate) fn guard_graph_source_patterns(
    db: &GraphDb,
    parsed: &fluree_db_query::ir::Query,
    syntax: QuerySyntax,
) -> Result<()> {
    let Some(gs_id) = db.graph_source_id.as_deref() else {
        return Ok(());
    };
    guard_graph_source_patterns_for(&[gs_id], parsed, syntax)
}

/// [`guard_graph_source_patterns`] over an explicit source list, so a dataset
/// can name every graph source it is querying rather than just the primary's.
fn guard_graph_source_patterns_for(
    gs_ids: &[&str],
    parsed: &fluree_db_query::ir::Query,
    syntax: QuerySyntax,
) -> Result<()> {
    let mut unsupported =
        fluree_db_query::r2rml::unsupported_outside_graph_scopes(&parsed.patterns);
    // HAVING, ORDER BY and the binds after a trailing VALUES run outside
    // every graph scope, wrapped or not.
    unsupported.extend(fluree_db_query::r2rml::unsupported_query_modifiers(
        parsed.grouping.as_ref(),
        &parsed.order_binds,
        parsed
            .post_values
            .as_ref()
            .map_or(&[], |pv| pv.then.as_slice()),
    ));
    if !unsupported.is_empty() {
        return Err(ApiError::Query(
            fluree_db_query::r2rml::unsupported_subscope_error(gs_ids, &unsupported),
        ));
    }
    let unroutable = parsed
        .patterns
        .iter()
        .filter(|p| matches!(p, Pattern::Triple(_)))
        .count();
    if unroutable > 0 {
        return Err(ApiError::Query(unroutable_top_level_error(
            gs_ids, unroutable, syntax,
        )));
    }
    Ok(())
}

/// Which surface a query arrived on, so a refusal can name a scoping construct
/// the user could actually have typed.
///
/// The three surfaces spell graph scoping differently, and one of them cannot
/// spell it at all — see [`unroutable_top_level_error`].
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum QuerySyntax {
    Sparql,
    JsonLd,
    Cypher,
}

impl QuerySyntax {
    pub(crate) fn of(input: &QueryInput<'_>) -> Self {
        match input {
            QueryInput::Sparql(_) => Self::Sparql,
            QueryInput::JsonLd(_) => Self::JsonLd,
        }
    }
}

/// The refusal for a triple pattern the wrap left stranded at the top level of a
/// graph-source query.
///
/// Unlike the property-path family this is *lowerable* — it would convert to an
/// R2RML scan perfectly well — but only inside a graph scope, and on this plan
/// it is not in one. "Lowerable in principle" is no comfort to a user whose
/// pattern will not be lowered on the plan actually running, so it refuses for
/// the same reason: it would otherwise read the graph source's empty native
/// index and return no rows as a success.
///
/// The wording names the workaround rather than the internals, because both
/// fixes are entirely in the user's hands — which means it has to be spelled in
/// the language the user is actually writing. SPARQL scopes with
/// `GRAPH <iri> { … }` and JSON-LD with a `"graph"` object; telling a JSON-LD
/// user to write SPARQL is the same defect as telling them nothing.
///
/// The `Cypher` arm is defensive, not reachable today: Cypher lowering emits no
/// `Pattern::Graph`, so `maybe_wrap_for_graph_source` always wraps a Cypher
/// query whole and never leaves a top-level triple behind (pinned by
/// `cypher_over_a_graph_source_cannot_reach_the_graph_block_advice`). If Cypher
/// ever gains a graph-scoping construct, this must stop claiming there is none.
///
/// With several sources in play the "drop the explicit block" escape is omitted
/// deliberately: dropping it would scope the whole query to one source and
/// silently drop the rest, which is not what the user asked for.
fn unroutable_top_level_error(
    gs_ids: &[&str],
    count: usize,
    syntax: QuerySyntax,
) -> fluree_db_query::QueryError {
    let names = gs_ids
        .iter()
        .map(|id| format!("'{id}'"))
        .collect::<Vec<_>>()
        .join(", ");
    let subject = if gs_ids.len() == 1 {
        format!("graph source {names}")
    } else {
        format!("graph sources {names}")
    };
    let scope_syntax = match syntax {
        QuerySyntax::Sparql => "a `GRAPH <source> { … }` block",
        QuerySyntax::JsonLd => "a `{\"graph\": \"source\", \"where\": [ … ]}` block",
        QuerySyntax::Cypher => "a graph-scoping block",
    };
    let advice = match (syntax, gs_ids.len()) {
        // Cypher has no way to scope a pattern to one graph, so there is no
        // rewrite to suggest — only a different way to address the source.
        (QuerySyntax::Cypher, _) => {
            "Cypher has no graph-scoping syntax, so these patterns cannot be routed from a \
             query that also addresses another graph — query the graph source on its own."
                .to_string()
        }
        (_, 1) => format!(
            "Move them inside {scope_syntax} naming {names}, or drop the explicit block so \
             the whole query is scoped to the graph source."
        ),
        (_, _) => format!(
            "Move each pattern inside {scope_syntax} naming the source it belongs to \
             ({names}). Dropping the explicit block is not an option here: it would scope \
             the whole query to one source and silently exclude the others."
        ),
    };
    fluree_db_query::QueryError::InvalidQuery(format!(
        "{subject} cannot evaluate {count} top-level triple pattern(s) in this query. \
         Patterns reach a graph source only inside {scope_syntax}; Fluree adds that block \
         automatically, but not to a query that already scopes a block of its own — so these \
         patterns would read an empty index and silently return no rows. {advice}"
    ))
}

/// [`guard_graph_source_patterns`] for a dataset query.
///
/// Gated on *every* default graph being a graph source. A dataset that mixes a
/// graph source with a native ledger (`from: ["sales:main", "warehouse-gs"]`)
/// evaluates its top-level patterns over the union of both, so a property path
/// out there has a real index to traverse and refusing it would reject a query
/// that works. With no native member in the union there is no such index, and
/// the single-view reasoning applies unchanged.
///
/// Every default graph's source id is passed to the refusal, not just the
/// primary's. The message tells the user where to move a stranded pattern, and
/// a message naming one id out of several would be advice to silently exclude
/// the rest.
///
/// # Empty default set
///
/// An empty `default` returns `Ok` — the query is not refused. This is the
/// `fromNamed`-only shape, and post-#1631 (which stopped injecting the ledger as
/// a default graph for such bodies) it is the *correct* answer rather than a gap
/// in the gate. SPARQL §13.2 gives a `FROM NAMED`-only query an empty default
/// graph, so its top-level patterns are supposed to match nothing: an empty
/// result is the specified answer, not the silent-wrong one this guard exists to
/// catch. Refusing here would reject a conformant query. Pinned by
/// `a_named_only_body_leaves_the_default_graph_empty` and its end-to-end
/// companion `a_named_only_graph_source_query_is_answered_not_refused`.
pub(crate) fn guard_dataset_graph_source_patterns(
    dataset: &DataSetDb,
    parsed: &fluree_db_query::ir::Query,
    syntax: QuerySyntax,
) -> Result<()> {
    if dataset.default.is_empty() {
        return Ok(());
    }
    let mut gs_ids = Vec::with_capacity(dataset.default.len());
    for view in &dataset.default {
        match view.graph_source_id.as_deref() {
            Some(id) => {
                if !gs_ids.contains(&id) {
                    gs_ids.push(id);
                }
            }
            // A native member can answer top-level patterns — see above.
            None => return Ok(()),
        }
    }
    guard_graph_source_patterns_for(&gs_ids, parsed, syntax)
}

// ============================================================================
// Query Execution
// ============================================================================

impl Fluree {
    /// Execute a query against a GraphDb.
    ///
    /// Accepts JSON-LD or SPARQL via `QueryInput`. Wrapper settings
    /// (policy, reasoning) are applied automatically.
    ///
    /// # Example
    ///
    /// ```ignore
    /// use serde_json::json;
    ///
    /// let db = fluree.db("mydb:main").await?
    ///     .with_reasoning(ReasoningModes::owl2ql());
    ///
    /// // JSON-LD query
    /// let query = json!({"select": ["?s"], "where": [["?s", "?p", "?o"]]});
    /// let result = fluree.query(&db, &query).await?;
    ///
    /// // SPARQL query
    /// let result = fluree.query(&db, "SELECT * WHERE { ?s ?p ?o }").await?;
    /// ```
    ///
    /// # SPARQL Dataset Clauses (`FROM` / `FROM NAMED`)
    ///
    /// A `GraphDb` is one ledger, but a `FROM` / `FROM NAMED` clause whose IRIs
    /// name graphs *within this ledger* (the ledger alias addresses the default
    /// graph; registered named-graph IRIs address named graphs) builds a
    /// within-ledger dataset over the one snapshot and runs through the dataset
    /// execution path. A clause IRI that is not a graph in this ledger is
    /// rejected — use `query_connection_sparql` for cross-ledger datasets.
    pub async fn query(&self, db: &GraphDb, q: impl Into<QueryInput<'_>>) -> Result<QueryResult> {
        self.query_with_options(db, q, QueryExecutionOptions::default())
            .await
    }

    /// Execute a query against a GraphDb with explicit execution controls.
    pub async fn query_with_options(
        &self,
        db: &GraphDb,
        q: impl Into<QueryInput<'_>>,
        options: QueryExecutionOptions,
    ) -> Result<QueryResult> {
        let input = q.into();
        match self.lower_view_query(db, input, &options)? {
            LoweredViewQuery::Dataset { dataset, ast } => {
                let dataset = self.govern_ledger_graphs(db, *dataset).await?;
                // query_dataset_with_prepared_ast returns a concrete boxed future
                // (`-> Pin<Box<dyn Future + Send>>`), which breaks the
                // mutual-recursion `Send` auto-trait cycle between these two methods
                // and keeps this crate's type-check fast. The already-parsed AST is
                // moved in so the dataset path does not re-parse.
                self.query_dataset_with_prepared_ast(&dataset, input, options, *ast)
                    .await
            }
            LoweredViewQuery::View(lowered) => Ok(self
                .run_lowered_view_query(db, *lowered, &options, always_execute)
                .await?
                .into_executed()),
        }
    }

    /// Parse and lower `input` for `db`: the half of [`Self::query_with_options`]
    /// before planning.
    pub(crate) fn lower_view_query(
        &self,
        db: &GraphDb,
        input: QueryInput<'_>,
        options: &QueryExecutionOptions,
    ) -> Result<LoweredViewQuery> {
        // #1473: parse SPARQL once. The AST is reused for FROM-clause resolution
        // and IR lowering below, instead of re-lexing the string 2–3×.
        let parse_start = fluree_db_core::clock::Instant::now();
        let params = options.sparql_params(&input)?;
        let mut sparql_ast = match input {
            QueryInput::Sparql(sparql) => Some(options.parse_sparql(sparql, params)?),
            QueryInput::JsonLd(_) => None,
        };

        // A SPARQL FROM/FROM NAMED clause whose IRIs name graphs within this
        // ledger builds a within-ledger dataset and routes through the shared
        // dataset execution path (D-3, Option A). `Err` = a clause IRI is not
        // in this ledger (cross-ledger → connection path).
        let within_ledger_dataset = match &sparql_ast {
            Some(ast) => self.build_within_ledger_dataset_from_ast(db, ast)?,
            None => None,
        };
        if let Some(dataset) = within_ledger_dataset {
            let ast = sparql_ast
                .take()
                .expect("SPARQL input carries a parsed AST");
            return Ok(LoweredViewQuery::Dataset {
                dataset: Box::new(dataset),
                ast: Box::new(ast),
            });
        }

        // 0. Tracker for fuel limits only (no tracking overhead for non-tracked
        // calls). Charge the floor up front so a sub-floor `max-fuel` is
        // rejected before we spend parse/plan work; no-op when fuel isn't tracked.
        let fuel_limit = options.fuel_limit(input_fuel_limit(&input, sparql_ast.as_ref()));
        let tracker = limits_tracker(fuel_limit);
        charge_query_floor(&tracker).map_err(fluree_db_query::QueryError::from)?;

        // 1. Lower to common IR (SPARQL reuses the AST parsed above).
        let (vars, mut parsed) = match &input {
            QueryInput::JsonLd(json) => {
                if !options.view_is_the_dataset {
                    refuse_cross_ledger_from(db, json)?;
                }
                parse_jsonld_query(json, &db.snapshot, db.default_context.as_ref(), None)?
            }
            QueryInput::Sparql(sparql) => {
                let ast = sparql_ast
                    .take()
                    .expect("SPARQL input carries a parsed AST");
                lower_sparql_ast(
                    ast,
                    &db.snapshot,
                    db.default_context.as_ref(),
                    sparql,
                    options.rdf_list_view(),
                )?
            }
        };
        let parse_ms = parse_start.elapsed().as_secs_f64() * 1000.0;

        // 1b. Auto-wrap for graph source context, then refuse whatever the wrap
        // could not put on the provider's path.
        maybe_wrap_for_graph_source(db, &mut parsed);
        guard_graph_source_patterns(db, &parsed, QuerySyntax::of(&input))?;

        Ok(LoweredViewQuery::View(Box::new(LoweredView {
            vars,
            parsed,
            fuel_limit,
            tracker,
            parse_ms,
        })))
    }

    /// Plan and execute a query [`Self::lower_view_query`] lowered for `db`.
    ///
    /// `before_execute` sees each round's executable before it executes;
    /// `Some` answers the query instead.
    pub(crate) async fn run_lowered_view_query<T, F>(
        &self,
        db: &GraphDb,
        lowered: LoweredView,
        options: &QueryExecutionOptions,
        mut before_execute: F,
    ) -> Result<ViewRun<QueryResult, T>>
    where
        F: FnMut(&ExecutableQuery) -> Option<T> + Send,
        T: Send,
    {
        let LoweredView {
            vars,
            parsed,
            fuel_limit,
            tracker,
            parse_ms,
        } = lowered;

        // 2 + 4. Plan and execute.
        //
        // Residency mode (wasm32, or native under the `residency` feature
        // with a miss-register-bearing store): plan+execute run inside the
        // production drain/fetch/re-run loop — the whole-query backstop for
        // one-shot paths whose misses the scan operator's in-frame retry
        // cannot absorb. Each round gets a FRESH fuel tracker (the Tracker
        // is Arc-shared, so reusing one would bill earlier rounds' work
        // against the final round's budget); the reported tally is the
        // final round's. The store's in-flight guard is held across every
        // round so pinned bytes cannot evict between them, which is what
        // makes retry progress monotone. The streaming entry
        // (`run_stream_query`) is NOT wrapped — rows are emitted before
        // execution completes, so it cannot be re-run transparently and is
        // excluded on residency-mode peers.
        #[cfg(any(target_arch = "wasm32", feature = "residency"))]
        let run = {
            let _ = &tracker;
            let residency_cs = residency_content_store(db);
            let _guard = residency_cs.as_ref().and_then(|cs| cs.query_guard());
            let mut budget = fluree_db_binary_index::read::need_fetch::RetryBudget::default();
            loop {
                let round_tracker = limits_tracker(fuel_limit);
                charge_query_floor(&round_tracker).map_err(fluree_db_query::QueryError::from)?;
                let round = self
                    .plan_and_execute_round(
                        db,
                        &vars,
                        &parsed,
                        &round_tracker,
                        options,
                        &mut before_execute,
                    )
                    .await;
                match round {
                    Ok(v) => break v,
                    Err(e) => {
                        if let Some(cs) = residency_cs.as_deref() {
                            let retried = budget
                                .after_error(
                                    cs,
                                    fluree_db_binary_index::read::need_fetch::DEFAULT_FETCH_WIDTH,
                                )
                                .await
                                .map_err(|re| {
                                    crate::ApiError::from(fluree_db_query::QueryError::from_io(
                                        "residency retry",
                                        re,
                                    ))
                                })?;
                            if retried {
                                tracing::debug!(
                                    rounds = budget.rounds(),
                                    fetched_total = budget.fetched_total(),
                                    "query-entry residency retry round"
                                );
                                continue;
                            }
                        }
                        return Err(e);
                    }
                }
            }
        };
        #[cfg(not(any(target_arch = "wasm32", feature = "residency")))]
        let run = {
            let _ = fuel_limit;
            self.plan_and_execute_round(db, &vars, &parsed, &tracker, options, &mut before_execute)
                .await?
        };
        let (batches, plan_ms, exec_ms, read_view) = match run {
            ViewRun::Executed(executed) => executed,
            ViewRun::Answered(answer) => return Ok(ViewRun::Answered(answer)),
        };

        tracing::info!(
            parse_ms = format!("{:.2}", parse_ms),
            plan_ms = format!("{:.2}", plan_ms),
            exec_ms = format!("{:.2}", exec_ms),
            "query phases"
        );

        // 5. Build result
        Ok(ViewRun::Executed(
            build_query_result(
                vars,
                parsed,
                batches,
                Some(read_view.t),
                None,
                read_view.binary_graph(),
            )
            .reading(read_view),
        ))
    }

    /// Execute a Cypher (openCypher 9 subset) query against a GraphDb.
    ///
    /// Mirror of [`Self::query`] for Cypher syntax. Parsing happens via
    /// `fluree_db_cypher::parse_cypher`; lowering produces the same
    /// shared `Query` IR that JSON-LD and SPARQL use. Executor + planner
    /// + result formatting are reused unchanged.
    ///
    /// The ledger's default context (if any) supplies `@vocab` and bare-
    /// identifier overrides; see `parse_cypher_to_ir` for the resolution
    /// rules.
    pub async fn query_cypher(&self, db: &GraphDb, cypher: &str) -> Result<QueryResult> {
        self.query_cypher_with_params(db, cypher, None).await
    }

    /// Like [`query_cypher`](Self::query_cypher) but substitutes `$param`
    /// references from `params` (a JSON map of name → value) before lowering.
    pub async fn query_cypher_with_params(
        &self,
        db: &GraphDb,
        cypher: &str,
        params: Option<&fluree_db_cypher::ParamMap>,
    ) -> Result<QueryResult> {
        self.query_cypher_with_options(db, cypher, params, &QueryExecutionOptions::default())
            .await
    }

    /// [`query_cypher_with_params`](Self::query_cypher_with_params) with
    /// execution options. Cypher planning consults `server_identity`, the
    /// auth-layer-verified caller identity that `f:overrideControl` gates on;
    /// the default is anonymous.
    pub async fn query_cypher_with_options(
        &self,
        db: &GraphDb,
        cypher: &str,
        params: Option<&fluree_db_cypher::ParamMap>,
        options: &QueryExecutionOptions,
    ) -> Result<QueryResult> {
        self.query_cypher_with_tracker(db, cypher, params, options, &Tracker::disabled())
            .await
    }

    /// [`Self::query_cypher_with_options`], charging `tracker` — the fuel
    /// limit it carries stops the query, and its tally reports what the query
    /// cost.
    pub async fn query_cypher_with_tracker(
        &self,
        db: &GraphDb,
        cypher: &str,
        params: Option<&fluree_db_cypher::ParamMap>,
        options: &QueryExecutionOptions,
        tracker: &Tracker,
    ) -> Result<QueryResult> {
        let parse_start = fluree_db_core::clock::Instant::now();
        let (vars, mut parsed) = parse_cypher_to_ir(
            cypher,
            &db.snapshot,
            db.default_context.as_ref(),
            params,
            Some((&*db.overlay, db.graph_id)),
            db.policy_enforcer().map(|e| &**e),
        )?;
        let parse_ms = parse_start.elapsed().as_secs_f64() * 1000.0;

        maybe_wrap_for_graph_source(db, &mut parsed);
        guard_graph_source_patterns(db, &parsed, QuerySyntax::Cypher)?;

        self.execute_cypher_ir(db, vars, parsed, parse_ms, options, tracker)
            .await
    }

    /// Execute an already-constructed Cypher read AST. Used by the
    /// conditional-write probes, which build read ASTs in code rather than
    /// from text.
    pub async fn query_cypher_ast(
        &self,
        db: &GraphDb,
        ast: &fluree_db_cypher::CypherAst,
    ) -> Result<QueryResult> {
        self.query_cypher_ast_tracked(db, ast, None).await
    }

    /// [`Self::query_cypher_ast`], charging `tracker`: a Cypher write's reads
    /// count against its fuel limit.
    pub(crate) async fn query_cypher_ast_tracked(
        &self,
        db: &GraphDb,
        ast: &fluree_db_cypher::CypherAst,
        tracker: Option<&Tracker>,
    ) -> Result<QueryResult> {
        let (vars, mut parsed) = crate::query::helpers::lower_cypher_ast_to_ir(
            ast,
            &db.snapshot,
            db.default_context.as_ref(),
            Some((&*db.overlay, db.graph_id)),
            db.policy_enforcer().map(|e| &**e),
        )?;
        maybe_wrap_for_graph_source(db, &mut parsed);
        guard_graph_source_patterns(db, &parsed, QuerySyntax::Cypher)?;
        // Code-built probe ASTs carry no query-time reasoning or datalog
        // overrides, so override control has nothing to gate: anonymous.
        let disabled = Tracker::disabled();
        self.execute_cypher_ir(
            db,
            vars,
            parsed,
            0.0,
            &QueryExecutionOptions::default(),
            tracker.unwrap_or(&disabled),
        )
        .await
    }

    /// Execute a constructed Cypher read AST whose leading `InlineRows`
    /// clause is a placeholder for caller-supplied binding rows: after
    /// lowering, the placeholder `Values` pattern's rows are replaced
    /// wholesale with `rows` (one cell per `seed_cols` column, in order).
    ///
    /// The sequential write driver uses this to join a threaded row table —
    /// entities as already-resolved `Binding`s — against patterns lowered
    /// with the full context/vocab machinery.
    pub(crate) async fn query_cypher_ast_seeded(
        &self,
        db: &GraphDb,
        ast: &fluree_db_cypher::CypherAst,
        seed_cols: &[String],
        rows: Vec<Vec<fluree_db_query::Binding>>,
        tracker: Option<&Tracker>,
    ) -> Result<QueryResult> {
        let (vars, mut parsed) = crate::query::helpers::lower_cypher_ast_to_ir(
            ast,
            &db.snapshot,
            db.default_context.as_ref(),
            Some((&*db.overlay, db.graph_id)),
            db.policy_enforcer().map(|e| &**e),
        )?;

        // The placeholder lowers to the first pattern: a `Values` block over
        // exactly the seed columns. Anything else means the constructed AST
        // and this swap fell out of sync — an internal invariant, not user
        // input.
        let expected: Vec<fluree_db_query::VarId> = seed_cols
            .iter()
            .map(|name| {
                vars.get(name).ok_or_else(|| {
                    crate::ApiError::internal(format!(
                        "seeded Cypher query: column `{name}` was not interned by lowering"
                    ))
                })
            })
            .collect::<Result<Vec<_>>>()?;
        match parsed.patterns.first_mut() {
            Some(fluree_db_query::ir::Pattern::Values {
                vars: seed_vars,
                rows: seed_rows,
            }) if *seed_vars == expected => {
                for row in &rows {
                    if row.len() != expected.len() {
                        return Err(crate::ApiError::internal(
                            "seeded Cypher query: row width does not match seed columns",
                        ));
                    }
                }
                *seed_rows = rows;
            }
            other => {
                return Err(crate::ApiError::internal(format!(
                    "seeded Cypher query: lowering did not produce the placeholder VALUES \
                     pattern first: got {other:?}, expected vars {expected:?}",
                )));
            }
        }

        maybe_wrap_for_graph_source(db, &mut parsed);
        guard_graph_source_patterns(db, &parsed, QuerySyntax::Cypher)?;
        // Code-built probe ASTs carry no query-time reasoning or datalog
        // overrides, so override control has nothing to gate: anonymous.
        let disabled = Tracker::disabled();
        self.execute_cypher_ir(
            db,
            vars,
            parsed,
            0.0,
            &QueryExecutionOptions::default(),
            tracker.unwrap_or(&disabled),
        )
        .await
    }

    async fn execute_cypher_ir(
        &self,
        db: &GraphDb,
        vars: crate::VarRegistry,
        parsed: fluree_db_query::ir::Query,
        parse_ms: f64,
        options: &QueryExecutionOptions,
        tracker: &Tracker,
    ) -> Result<QueryResult> {
        let plan_start = fluree_db_core::clock::Instant::now();
        let mut executable = self
            .build_executable_for_view(db, &parsed, options.server_identity.as_ref())
            .await?;
        let served = self
            .serve_from_reasoning_index(db, &mut executable, Some(tracker))
            .await?;
        let db = served.as_ref().unwrap_or(db);
        let plan_ms = plan_start.elapsed().as_secs_f64() * 1000.0;

        let exec_start = fluree_db_core::clock::Instant::now();
        let own = super::OwnProvider::of(self, db, &executable);
        let (batches, read) = self
            .execute_view_read(db, &vars, &executable, tracker, own.as_providers(), options)
            .await?;
        let exec_ms = exec_start.elapsed().as_secs_f64() * 1000.0;

        tracing::info!(
            parse_ms = format!("{:.2}", parse_ms),
            plan_ms = format!("{:.2}", plan_ms),
            exec_ms = format!("{:.2}", exec_ms),
            "cypher query phases"
        );

        let mut result = build_query_result(
            vars,
            parsed,
            batches,
            Some(db.t),
            Some(db.overlay.clone()),
            db.binary_graph(),
        );
        result = result.with_read_view(db, read);
        Ok(result)
    }

    /// Execute a query against a GraphDb with explicit R2RML providers.
    ///
    /// This is used by connection query paths (and builders) that need to resolve
    /// graph sources via R2RML/Iceberg while still running against a ledger-backed
    /// planning database.
    pub(crate) async fn query_view_with_r2rml_options(
        &self,
        db: &GraphDb,
        q: impl Into<QueryInput<'_>>,
        r2rml_provider: &dyn R2rmlProvider,
        r2rml_table_provider: &dyn R2rmlTableProvider,
        options: QueryExecutionOptions,
    ) -> Result<QueryResult> {
        self.query_view_with_r2rml_tracker(
            db,
            q,
            r2rml_provider,
            r2rml_table_provider,
            options,
            None,
        )
        .await
    }

    /// [`Self::query_view_with_r2rml_options`] recording into `tracker`, a
    /// tracked request's tracker (fuel, time and policy, with its fuel limit),
    /// whose tally the caller reports. `None` tracks only the fuel limit the
    /// query names, as an untracked query does.
    pub(crate) async fn query_view_with_r2rml_tracker(
        &self,
        db: &GraphDb,
        q: impl Into<QueryInput<'_>>,
        r2rml_provider: &dyn R2rmlProvider,
        r2rml_table_provider: &dyn R2rmlTableProvider,
        options: QueryExecutionOptions,
        tracker: Option<&Tracker>,
    ) -> Result<QueryResult> {
        let input = q.into();

        // #1473: parse SPARQL once. R2RML + within-ledger SPARQL FROM/FROM NAMED
        // is a deliberately unsupported combination (the R2RML dataset execution
        // path is not `Send`, but this method runs from `Send`-required
        // connection/spawn contexts), so a dataset clause is rejected here rather
        // than silently ignored; plain within-ledger datasets are handled by
        // `query_with_options`. Otherwise the AST is reused for lowering.
        let params = options.sparql_params(&input)?;
        let mut sparql_ast = match input {
            QueryInput::Sparql(sparql) => {
                let ast = options.parse_sparql(sparql, params)?;
                if sparql_ast_has_dataset(&ast) {
                    return Err(single_ledger_dataset_clause_error());
                }
                Some(ast)
            }
            QueryInput::JsonLd(_) => None,
        };

        // 0. Tracker: the caller's, or one for fuel limits only. Charge the
        // floor up front so a sub-floor `max-fuel` is rejected before
        // parse/plan; no-op untracked.
        let limits_only;
        let tracker = match tracker {
            Some(tracker) => {
                // Whether policy governs the request, as the tracked entry
                // points record it.
                tracker.record_policy_enforcement(db.policy_enforcement());
                tracker
            }
            None => {
                limits_only = tracker_for_input_limits(&input, sparql_ast.as_ref(), &options);
                &limits_only
            }
        };
        charge_query_floor(tracker).map_err(fluree_db_query::QueryError::from)?;

        // 1. Lower to common IR (SPARQL reuses the AST parsed above).
        let (vars, mut parsed) = match &input {
            QueryInput::JsonLd(json) => {
                if !options.view_is_the_dataset {
                    refuse_cross_ledger_from(db, json)?;
                }
                parse_jsonld_query(json, &db.snapshot, db.default_context.as_ref(), None)?
            }
            QueryInput::Sparql(sparql) => {
                let ast = sparql_ast
                    .take()
                    .expect("SPARQL input carries a parsed AST");
                lower_sparql_ast(
                    ast,
                    &db.snapshot,
                    db.default_context.as_ref(),
                    sparql,
                    options.rdf_list_view(),
                )?
            }
        };

        // 1b. Auto-wrap for graph source context, then refuse whatever the wrap
        // could not put on the provider's path.
        maybe_wrap_for_graph_source(db, &mut parsed);
        guard_graph_source_patterns(db, &parsed, QuerySyntax::of(&input))?;

        // 2. Build executable with optional reasoning override
        let mut executable = self
            .build_executable_for_view(db, &parsed, options.server_identity.as_ref())
            .await?;
        if let Some(policies) = executable.graph_policies.as_deref() {
            tracker.record_policy_enforcement(super::policy_enforcement(db, Some(policies)));
        }
        let served = self
            .serve_from_reasoning_index(db, &mut executable, Some(tracker))
            .await?;
        let db = served.as_ref().unwrap_or(db);

        // 4. Execute
        let (batches, read) = self
            .execute_view_read(
                db,
                &vars,
                &executable,
                tracker,
                crate::R2rmlProviders {
                    provider: r2rml_provider,
                    table_provider: r2rml_table_provider,
                },
                &options,
            )
            .await?;

        // 5. Build result
        let mut result = build_query_result(
            vars,
            parsed,
            batches,
            Some(db.t),
            Some(db.overlay.clone()),
            db.binary_graph(),
        );
        result = result.with_read_view(db, read);
        mark_graph_source_result(&mut result, db);
        Ok(result)
    }

    /// What an explain of `view` plans with: for a root view, the planner
    /// stats execution reads and its semantic-elision gate, so the reported
    /// plans are the ones that run. A governed view plans without statistics
    /// (see `prepare_explain_view`).
    async fn explain_scope<'a>(
        &self,
        view: &'a GraphDb,
    ) -> Result<crate::explain::ExplainScope<'a>> {
        let root = self.ledger_is_unrestricted(view).await?;
        let union_eligible = super::union_graph::may_read_union_default_graph(view);
        Ok(crate::explain::ExplainScope {
            allow_semantic_elision: root,
            db: root.then(|| view.as_graph_db_ref()),
            union_eligible,
            union_by_default: union_eligible && self.reads_union_default_graph(view, None).await?,
            union_view: union_eligible.then_some(view),
        })
    }

    /// Explain may show query structure, but a scoped caller must not learn
    /// unrestricted cardinalities.
    /// Keep the normal snapshot on the root path; only governed explains clone.
    async fn prepare_explain_view(&self, db: &GraphDb) -> Result<GraphDb> {
        let mut view = self.wrap_policy_defaults(db.clone()).await?;
        if !self.ledger_is_unrestricted(&view).await? {
            let snapshot = std::sync::Arc::make_mut(&mut view.snapshot);
            snapshot.stats = None;
        }
        Ok(view)
    }

    /// Explain a JSON-LD query plan against a GraphDb.
    ///
    /// This uses the same default-context behavior as query execution.
    pub async fn explain(&self, db: &GraphDb, query_json: &JsonValue) -> Result<JsonValue> {
        let db = self.prepare_explain_view(db).await?;
        crate::explain::explain_jsonld_for_view(
            &db.snapshot,
            query_json,
            db.default_context.as_ref(),
            &self.explain_scope(&db).await?,
        )
        .map(|result| explain_notices(result, &db))
    }

    /// Explain a SPARQL query plan against a GraphDb.
    pub async fn explain_sparql(&self, db: &GraphDb, sparql: &str) -> Result<JsonValue> {
        self.explain_sparql_with_params(db, sparql, None).await
    }

    /// [`Self::explain_sparql`] with parameters substituted, as
    /// [`QueryExecutionOptions::with_params`] would run the query.
    pub async fn explain_sparql_with_params(
        &self,
        db: &GraphDb,
        sparql: &str,
        params: Option<&fluree_db_sparql::ParamMap>,
    ) -> Result<JsonValue> {
        let db = self.prepare_explain_view(db).await?;
        crate::explain::explain_sparql_for_view(
            &db.snapshot,
            sparql,
            db.default_context.as_ref(),
            params,
            &self.explain_scope(&db).await?,
        )
        .map(|result| explain_notices(result, &db))
    }

    /// `EXPLAIN ANALYZE`: run the query as [`Self::query_with_options`] does
    /// and report the operator tree that executed, each node with its
    /// estimate, its actual rows, batches and calls, its inclusive elapsed
    /// time, and the fast paths it took or declined (see
    /// [`fluree_db_query::analyze`]). Inner trees an operator builds while it
    /// runs, such as a subquery's body, are measured as they run.
    ///
    /// `query-ms` is the whole query call; `prepare-ms` the top-level
    /// prepares in it. Results are counted and discarded, so formatting is
    /// not measured. Root views only: under a policy the measured
    /// cardinalities would reveal what the policy hides from estimates.
    pub async fn explain_analyze(
        &self,
        db: &GraphDb,
        q: impl Into<QueryInput<'_>>,
        options: QueryExecutionOptions,
    ) -> Result<JsonValue> {
        let db = self.wrap_policy_defaults(db.clone()).await?;
        if !self.ledger_is_unrestricted(&db).await? {
            return Err(ApiError::invalid_query(
                "EXPLAIN ANALYZE is not available under a policy",
            ));
        }
        let input = q.into();
        let profile = fluree_db_query::analyze::QueryProfile::new();
        let start = fluree_db_core::clock::Instant::now();
        let result = profile
            .scope(self.query_with_options(&db, input, options))
            .await?;
        let query_ms = start.elapsed().as_secs_f64() * 1e3;
        let rows = result.row_count();
        drop(result);
        let mut report = profile.report();
        if let Some(obj) = report.as_object_mut() {
            obj.insert(
                "query-ms".into(),
                serde_json::json!((query_ms * 1e3).round() / 1e3),
            );
            obj.insert("rows".into(), serde_json::json!(rows));
        }
        Ok(serde_json::json!({ "analyze": report }))
    }

    /// Explain a Cypher query plan against a GraphDb.
    ///
    /// Lowers through the same `parse_cypher_to_ir` path as execution
    /// (default context, `$param` substitution) so the reported plan matches
    /// what [`Self::query_cypher_with_params`] would run.
    pub async fn explain_cypher(
        &self,
        db: &GraphDb,
        cypher: &str,
        params: Option<&fluree_db_cypher::ParamMap>,
    ) -> Result<JsonValue> {
        let db = self.prepare_explain_view(db).await?;
        crate::explain::explain_cypher_for_view(
            &db.snapshot,
            cypher,
            db.default_context.as_ref(),
            params,
            &self.explain_scope(&db).await?,
        )
        .map(|result| explain_notices(result, &db))
    }

    /// Execute a query with tracking.
    ///
    /// Returns a tracked response with fuel, time, and policy statistics.
    /// When `format_config` is `None`, defaults to JSON-LD for FlureeQL
    /// queries and SPARQL JSON for SPARQL queries.
    pub(crate) async fn query_tracked_with_options(
        &self,
        db: &GraphDb,
        q: impl Into<QueryInput<'_>>,
        format_config: Option<crate::format::FormatterConfig>,
        tracking_override: Option<TrackingOptions>,
        options: QueryExecutionOptions,
    ) -> crate::query::TrackedOutcome {
        let input = q.into();

        // #1473: parse SPARQL once. Within-ledger SPARQL dataset (see
        // `query_with_options`) on the tracked path: delegate (threading the
        // already-parsed AST) before charging the floor (the dataset method
        // charges it) so fuel is accounted exactly once. `Err` = cross-ledger
        // clause IRI.
        let params = match options.sparql_params(&input) {
            Ok(params) => params,
            Err(e) => {
                let tracker = tracked_query_tracker(&input, &tracking_override, None);
                let _ = charge_query_floor(&tracker);
                return Err(crate::query::TrackedErrorResponse::from_api(
                    e,
                    tracker.tally(),
                ));
            }
        };
        let mut sparql_ast = None;
        if let QueryInput::Sparql(sparql) = input {
            let ast = match options.parse_sparql(sparql, params) {
                Ok(ast) => ast,
                Err(e) => {
                    let tracker = tracked_query_tracker(&input, &tracking_override, None);
                    let _ = charge_query_floor(&tracker);
                    return Err(crate::query::TrackedErrorResponse::from_api(
                        e,
                        tracker.tally(),
                    ));
                }
            };
            let within_ledger = match self.build_within_ledger_dataset_from_ast(db, &ast) {
                Ok(Some(dataset)) => self.govern_ledger_graphs(db, dataset).await.map(Some),
                unnamed_or_refused => unnamed_or_refused,
            };
            match within_ledger {
                Ok(Some(dataset)) => {
                    // Boxed (`dyn`-erased) — see `query_with_options`. Threads
                    // the already-parsed AST straight into the shared impl so
                    // the dataset path does not re-parse (#1473).
                    return futures::FutureExt::boxed(
                        self.query_dataset_tracked_with_options_impl(
                            &dataset,
                            input,
                            format_config,
                            tracking_override,
                            options,
                            Some(ast),
                        ),
                    )
                    .await;
                }
                Ok(None) => sparql_ast = Some(ast),
                Err(e) => {
                    let tracker = tracked_query_tracker(&input, &tracking_override, Some(&ast));
                    let _ = charge_query_floor(&tracker);
                    return Err(crate::query::TrackedErrorResponse::from_api(
                        e,
                        tracker.tally(),
                    ));
                }
            }
        }

        // Tracker: caller-provided options if given, else per-input defaults.
        let tracker = tracked_query_tracker(&input, &tracking_override, sparql_ast.as_ref());

        // Charge the one-time query floor before parsing so a parse/plan error
        // still reports it and a sub-floor max-fuel is rejected up front.
        charge_query_floor(&tracker)
            .map_err(|e| crate::query::TrackedErrorResponse::fuel_exceeded(&e, tracker.tally()))?;

        // Determine output format: caller override > input-type default
        let default_format = match &input {
            QueryInput::Sparql(_) => crate::format::FormatterConfig::sparql_json(),
            _ => crate::format::FormatterConfig::jsonld(),
        };
        let format_config = format_config.unwrap_or(default_format);

        // Lower to common IR (SPARQL reuses the AST parsed above).
        let (vars, mut parsed) = match &input {
            QueryInput::JsonLd(json) => {
                if !options.view_is_the_dataset {
                    refuse_cross_ledger_from(db, json).map_err(|e| {
                        crate::query::TrackedErrorResponse::from_api(e, tracker.tally())
                    })?;
                }
                parse_jsonld_query(json, &db.snapshot, db.default_context.as_ref(), None)
                    .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, tracker.tally()))?
            }
            QueryInput::Sparql(sparql) => {
                let ast = sparql_ast
                    .take()
                    .expect("SPARQL input carries a parsed AST");
                lower_sparql_ast(
                    ast,
                    &db.snapshot,
                    db.default_context.as_ref(),
                    sparql,
                    options.rdf_list_view(),
                )
                .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, tracker.tally()))?
            }
        };

        // Auto-wrap for graph source context, then refuse whatever the wrap
        // could not put on the provider's path.
        maybe_wrap_for_graph_source(db, &mut parsed);
        guard_graph_source_patterns(db, &parsed, QuerySyntax::of(&input))
            .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, tracker.tally()))?;

        // Build executable with reasoning.
        //
        // The plan-build, execution, and format futures below are each boxed
        // before awaiting. They are deep async chains (operator trees, overlay
        // reads, the hydration crawl), and inlining them here would make this
        // frame — an ancestor for the whole descent — reserve stack for the
        // largest of them, contributing to the ~2 MB worker-stack overflow on a
        // plain `select *` query (fluree/db#1408). Boxing keeps their state on
        // the heap so this frame stays O(1).
        // Report the error's own status. Query preparation completes the
        // ledger's config defaults, so a fault in the config graph surfaces
        // here; a blanket 400 would tell the caller their request was bad
        // when nothing about the request is.
        let mut executable =
            Box::pin(self.build_executable_for_view(db, &parsed, options.server_identity.as_ref()))
                .await
                .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, tracker.tally()))?;
        let served = self
            .serve_from_reasoning_index(db, &mut executable, Some(&tracker))
            .await
            .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, tracker.tally()))?;
        let db = served.as_ref().unwrap_or(db);

        // Execute with tracking
        let (batches, read) =
            Box::pin(self.execute_view_tracked(db, &vars, &executable, &tracker, &options))
                .await
                .map_err(|e| {
                    let status = crate::error::query_error_status(&e);
                    crate::query::TrackedErrorResponse::new(status, e.to_string(), tracker.tally())
                })?;

        // Build result
        let query_result = build_query_result(
            vars,
            parsed,
            batches,
            Some(db.t),
            Some(db.overlay.clone()),
            db.binary_graph(),
        )
        .with_read_view(db, read);

        // Format with tracking (boxed — the hydration crawl can itself recurse;
        // see the note above and fluree/db#1408).
        let result = Box::pin(query_result.render_for_view_tracked(
            db,
            &format_config,
            &tracker,
            options.render,
            options.byte_limit(),
        ))
        .await;

        Ok(crate::query::TrackedAnswer {
            result,
            tally: tracker.tally(),
        })
    }

    pub(crate) async fn query_tracked_with_r2rml_options(
        &self,
        db: &GraphDb,
        q: impl Into<QueryInput<'_>>,
        format_config: Option<crate::format::FormatterConfig>,
        tracking_override: Option<TrackingOptions>,
        r2rml: crate::R2rmlProviders<'_>,
        options: QueryExecutionOptions,
    ) -> crate::query::TrackedOutcome {
        let input = q.into();

        // #1473: parse SPARQL once. Within-ledger SPARQL dataset (see
        // `query_with_options`), tracked + R2RML: R2RML + within-ledger
        // FROM/FROM NAMED is unsupported (the R2RML dataset path is non-`Send`;
        // this runs from `Send` contexts), so a resolved clause is rejected
        // rather than silently ignored. Otherwise the AST is reused for lowering.
        let params = match options.sparql_params(&input) {
            Ok(params) => params,
            Err(e) => {
                let tracker = tracked_query_tracker(&input, &tracking_override, None);
                let _ = charge_query_floor(&tracker);
                return Err(crate::query::TrackedErrorResponse::from_api(
                    e,
                    tracker.tally(),
                ));
            }
        };
        let mut sparql_ast = None;
        if let QueryInput::Sparql(sparql) = input {
            let parsed = options.parse_sparql(sparql, params);
            let tracker = tracked_query_tracker(&input, &tracking_override, parsed.as_ref().ok());
            let ast = match parsed {
                Ok(ast) => ast,
                Err(e) => {
                    let _ = charge_query_floor(&tracker);
                    return Err(crate::query::TrackedErrorResponse::from_api(
                        e,
                        tracker.tally(),
                    ));
                }
            };
            match self.build_within_ledger_dataset_from_ast(db, &ast) {
                Ok(Some(_dataset)) => {
                    let _ = charge_query_floor(&tracker);
                    return Err(crate::query::TrackedErrorResponse::new(
                        400,
                        "SPARQL FROM/FROM NAMED with R2RML providers is not supported".to_string(),
                        tracker.tally(),
                    ));
                }
                Ok(None) => sparql_ast = Some(ast),
                Err(e) => {
                    let _ = charge_query_floor(&tracker);
                    return Err(crate::query::TrackedErrorResponse::from_api(
                        e,
                        tracker.tally(),
                    ));
                }
            }
        }

        let tracker = tracked_query_tracker(&input, &tracking_override, sparql_ast.as_ref());

        // Charge the one-time query floor before parsing (see `query_tracked`).
        charge_query_floor(&tracker)
            .map_err(|e| crate::query::TrackedErrorResponse::fuel_exceeded(&e, tracker.tally()))?;

        let default_format = match &input {
            QueryInput::Sparql(_) => crate::format::FormatterConfig::sparql_json(),
            _ => crate::format::FormatterConfig::jsonld(),
        };
        let format_config = format_config.unwrap_or(default_format);

        let (vars, mut parsed) = match &input {
            QueryInput::JsonLd(json) => {
                if !options.view_is_the_dataset {
                    refuse_cross_ledger_from(db, json).map_err(|e| {
                        crate::query::TrackedErrorResponse::from_api(e, tracker.tally())
                    })?;
                }
                parse_jsonld_query(json, &db.snapshot, db.default_context.as_ref(), None)
                    .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, tracker.tally()))?
            }
            QueryInput::Sparql(sparql) => {
                let ast = sparql_ast
                    .take()
                    .expect("SPARQL input carries a parsed AST");
                lower_sparql_ast(
                    ast,
                    &db.snapshot,
                    db.default_context.as_ref(),
                    sparql,
                    options.rdf_list_view(),
                )
                .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, tracker.tally()))?
            }
        };

        // Auto-wrap for graph source context, then refuse whatever the wrap
        // could not put on the provider's path.
        maybe_wrap_for_graph_source(db, &mut parsed);
        guard_graph_source_patterns(db, &parsed, QuerySyntax::of(&input))
            .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, tracker.tally()))?;

        let mut executable = self
            .build_executable_for_view(db, &parsed, options.server_identity.as_ref())
            .await
            .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, tracker.tally()))?;
        let served = self
            .serve_from_reasoning_index(db, &mut executable, Some(&tracker))
            .await
            .map_err(|e| crate::query::TrackedErrorResponse::from_api(e, tracker.tally()))?;
        let db = served.as_ref().unwrap_or(db);

        let (batches, read) = self
            .execute_view_tracked_with_r2rml(db, &vars, &executable, &tracker, r2rml, &options)
            .await
            .map_err(|e| {
                let status = crate::error::query_error_status(&e);
                crate::query::TrackedErrorResponse::new(status, e.to_string(), tracker.tally())
            })?;

        let mut query_result = build_query_result(
            vars,
            parsed,
            batches,
            Some(db.t),
            Some(db.overlay.clone()),
            db.binary_graph(),
        );
        query_result = query_result.with_read_view(db, read);
        mark_graph_source_result(&mut query_result, db);

        let result = query_result
            .render_for_view_tracked(
                db,
                &format_config,
                &tracker,
                options.render,
                options.byte_limit(),
            )
            .await;

        Ok(crate::query::TrackedAnswer {
            result,
            tally: tracker.tally(),
        })
    }

    /// The dataset a SPARQL query's `FROM` / `FROM NAMED` clauses name within
    /// `db`'s ledger, resolved as [`Self::query`] resolves them, for an entry
    /// that takes a [`DataSetDb`] such as
    /// [`Self::plan_stream_query_dataset_with_options`]. Each graph is read
    /// under the policy that governs it for the request that built `db`
    /// ([`Self::ledger_graph_view`]).
    ///
    /// `None` when the query names no dataset; an error when a clause names a
    /// graph outside this ledger.
    pub async fn sparql_dataset_within_ledger(
        &self,
        db: &GraphDb,
        sparql: &str,
    ) -> Result<Option<DataSetDb>> {
        let ast = parse_and_validate_sparql(sparql, None)?;
        match self.build_within_ledger_dataset_from_ast(db, &ast)? {
            Some(dataset) => Ok(Some(self.govern_ledger_graphs(db, dataset).await?)),
            None => Ok(None),
        }
    }

    // ========================================================================
    // Internal Helpers
    // ========================================================================

    /// Build a within-ledger SPARQL dataset from a query's `FROM` / `FROM
    /// NAMED` clause, or `None` when the query carries no dataset clause.
    ///
    /// This actions decision D-3 (Option A). A dataset clause on a single
    /// `GraphDb` names graphs *within this ledger*: each clause IRI resolves
    /// against the ledger's own graph registry (a registered named graph's
    /// g_id, or the ledger alias → the default graph, g_id 0), and every graph
    /// shares the one snapshot. The resulting [`DataSetDb`] runs through the
    /// existing dataset path (`query_dataset*`), so policy, reasoning, and the
    /// runtime `DatasetOperator` are reused unchanged; because all graphs share
    /// one ledger the dataset never `spans_multiple_ledgers`, so no cross-ledger
    /// provenance stamping engages and the scan hot path stays unchanged.
    ///
    /// Takes an already parsed + validated AST: the SPARQL entry methods parse
    /// once and reuse the AST for both dataset-clause resolution here and IR
    /// lowering, rather than re-lexing the string 2–3× (#1473).
    ///
    /// - `Ok(None)` — no dataset clause; run the plain single-graph path.
    /// - `Ok(Some(dataset))` — every clause IRI resolved within this ledger.
    /// - `Err(..)` — a clause IRI is not a graph in this ledger (e.g. it names
    ///   another ledger); cross-ledger datasets go through
    ///   `query_connection_sparql`.
    pub(crate) fn build_within_ledger_dataset_from_ast(
        &self,
        db: &GraphDb,
        ast: &fluree_db_sparql::SparqlAst,
    ) -> Result<Option<DataSetDb>> {
        // Prefix-expanded, BASE-resolved FROM / FROM NAMED IRIs (shared
        // resolution with constant IRIs; shipped by pr-base).
        let Some(clause) = fluree_db_sparql::resolve_dataset_clause(ast)
            .map_err(|e| ApiError::invalid_query(e.to_string()))?
        else {
            return Ok(None);
        };

        // `FROM <from> TO <to>` (Fluree history-range extension) is not a plain
        // within-ledger dataset — leave it to the connection path. Its own error
        // (not `cross_ledger_dataset_error`) so the message isn't the misleading
        // "graph not in this ledger" for what is really a history-range clause.
        if clause.to_graph.is_some() {
            return Err(history_range_dataset_error());
        }

        let mut dataset = DataSetDb::new();
        // A default graph named more than once (e.g. `FROM <g> FROM <g>`, or two
        // aliases of the same graph) contributes a single member: the default
        // union is a set (SPARQL §13.2). All within-ledger graphs share the one
        // snapshot, so `graph_id` uniquely identifies a member — collapsing exact
        // duplicates here keeps `FROM <g> FROM <g>` on the byte-identical
        // single-graph path and avoids scanning the same graph twice. Genuinely
        // distinct members that happen to share triples are still deduplicated at
        // scan time by the `DatasetOperator`.
        let mut seen_default_g_ids = std::collections::HashSet::new();
        for iri in &clause.default_graphs {
            let graph = self.resolve_within_ledger_graph(db, iri)?;
            if seen_default_g_ids.insert(graph.graph_id) {
                dataset = dataset.with_default(graph);
            }
        }
        // Two names of one graph (`FROM NAMED <g> FROM NAMED <L#g>`) are one
        // member, named as the first is written, so `GRAPH ?g` binds each
        // solution once, as for one IRI written twice.
        let mut seen_named_g_ids = std::collections::HashSet::new();
        for iri in &clause.named_graphs {
            let graph = self.resolve_within_ledger_graph(db, iri)?;
            if seen_named_g_ids.insert(graph.graph_id) {
                dataset = dataset.with_named(std::sync::Arc::clone(iri), graph);
            }
        }
        // A member is named as written; any other name of its graph in this
        // ledger (`L#<g>` for `<g>`, `L` for `L:main`) reaches it too.
        Ok(Some(dataset.named_in_ledger()))
    }

    /// Resolve one `FROM` / `FROM NAMED` IRI to a graph *within this ledger*
    /// ([`fluree_db_core::TargetLedger::resolve`], the one table every
    /// ledger-scoped surface shares):
    ///
    /// - the ledger's own address in any spelling (`L`, `L:main`,
    ///   `urn:fluree:L:main`) → the default graph (g_id 0), mirroring
    ///   `ExecutionContext::single_db_user_graph_id`, which reserves the alias
    ///   for the default graph;
    /// - an IRI the registry holds exactly → that graph, reserved slots
    ///   included (a branch inherits its source's `urn:fluree:<source>#config`);
    /// - a graph keyword (`default`, `txn-meta`, `config`), or this ledger's
    ///   address with a graph (`L#config`, `L#<iri>`) → that graph;
    /// - another ledger's address → a 400 naming the fix; a graph IRI the
    ///   ledger does not have → a 404.
    ///
    /// Re-scopes through the same selection primitive behind
    /// `fluree.db("ledger:main#graph")` and the JSON-LD `@graph` dataset
    /// source, so all three surfaces resolve and re-scope a graph identically.
    ///
    /// # The reserved-graph access contract
    ///
    /// **Reachability is explicitness; policy is the access control.** A
    /// reserved graph may be READ when the author names it in full; it may
    /// never appear implicitly, be enumerated, be destroyed, or seed
    /// governance. `docs/ledger-config/README.md` and
    /// `docs/ledger-config/writing-config.md` state the same model: the config
    /// graph is a queryable graph, and a `f:policyDefaults` block — not
    /// unreachability — is what keeps it private.
    ///
    /// | surface | `#config` | `#txn-meta` |
    /// |---|---|---|
    /// | ledger address (`L#config`, `--ledger`, `db()`) | reachable | reachable |
    /// | SPARQL `FROM` / `FROM NAMED`, JSON-LD `from`/`from-named` | reachable **by full IRI only** | reachable by full IRI only |
    /// | `GRAPH <iri>` with no `FROM NAMED` | blocked (empty) | blocked (empty) |
    /// | `GRAPH ?g` enumeration | blocked | blocked |
    /// | `GRAPH <iri>` named by an explicit `FROM NAMED` | reachable | reachable |
    /// | `GRAPH <iri>` in a transaction | writable | writable (see note) |
    /// | graph-management verbs (CLEAR/DROP/COPY/MOVE/ADD) | refused | refused |
    /// | cross-ledger `f:graphSelector` / `f:schemaSource` / `owl:imports` | refused | refused |
    ///
    /// The two "blocked" rows are enforced elsewhere, deliberately, and must
    /// stay that way: `ExecutionContext::single_db_user_graph_id` and
    /// `single_db_user_graph_iris` (`fluree-db-query/src/context.rs`) filter
    /// `>= FIRST_USER_GRAPH_ID`, so a wildcard never sweeps governance into
    /// results (`cf1c74291`, PR #1292). Graph management is refused by
    /// `TransactError::ReservedGraphTarget` (`1cb3e8cb2`, `6df4381b3`).
    ///
    /// **Addressing is not enumeration.** `8d8870ba1` (PR #1462) applied the
    /// enumeration filter to this addressing surface on the reasoning that the
    /// two should be "gated identically". They are different kinds of surface:
    /// enumeration answers "what is here?" and must not volunteer governance;
    /// addressing answers "give me exactly this", and the author has already
    /// named the ledger and the graph. `single_db_user_graph_id` itself makes
    /// the distinction — it returns `None` outright when `dataset.is_some()`,
    /// i.e. it excuses itself precisely when an explicit `FROM`/`FROM NAMED`
    /// clause is in play. Admitting a fully-spelled reserved IRI here restores
    /// parity with the connection path, where `load_view_from_source` resolves
    /// a source through `db()`, which parses it as a typed address and selects
    /// its graph through the one keyword table, and has always accepted
    /// `#config`/`#txn-meta`.
    ///
    /// "Explicitly" is load-bearing: this ledger's `urn:fluree:{ledger}#config`
    /// / `#txn-meta`, its address with that fragment, or the keyword are
    /// admitted. A relative `#config` is not an IRI at all, and another
    /// ledger's reserved IRI names another ledger, so both are refused.
    ///
    /// Note on the transaction row: both reserved graphs are writable through
    /// `GRAPH <iri>` in an ordinary `INSERT DATA` today — verified, not
    /// designed. Writing `#config` is the documented way to configure a
    /// ledger; `#txn-meta` being writable is an open question this function
    /// does not decide.
    fn resolve_within_ledger_graph(&self, db: &GraphDb, written: &str) -> Result<GraphDb> {
        use fluree_db_core::{MemberRef, TargetError, TargetLedger};

        let member = MemberRef::parse(written).map_err(|e| {
            ApiError::invalid_query(format!("SPARQL FROM/FROM NAMED <{written}>: {e}"))
        })?;
        // One view is one snapshot: a member pinned to a time of its own
        // cannot be read from it.
        if member.address().is_some_and(|a| a.at().is_some()) {
            return Err(ApiError::invalid_query(format!(
                "SPARQL FROM/FROM NAMED <{written}> pins a time, but this query reads one \
                 snapshot of the ledger. Load the view at that time, or use query_from() \
                 for a dataset whose members name their own times"
            )));
        }
        let target = db.snapshot.ledger_id.clone();
        let names = fluree_db_binary_index::HeadGraphNames::new(
            &db.snapshot.graph_registry,
            db.binary_store.as_deref(),
        );
        let graph = TargetLedger::new(&target, &names)
            .resolve(written, &member, false)
            .map_err(|e| match e {
                TargetError::CrossLedger {
                    named,
                    target,
                    also_iri,
                } => ApiError::invalid_query(format!(
                    "SPARQL FROM/FROM NAMED <{written}> {}names ledger '{named}', which is not \
                     in this ledger ('{target}'). A within-ledger dataset names this ledger's \
                     graphs; for a graph in ANOTHER ledger, use query_from() (a cross-ledger \
                     dataset)",
                    if also_iri {
                        "is not a graph of this ledger, and as an address it "
                    } else {
                        ""
                    }
                )),
                TargetError::GraphNotFound(iri) => ApiError::GraphNotFound(format!(
                    "SPARQL FROM/FROM NAMED <{iri}> names no graph in ledger '{target}'; \
                     check the IRI against the ledger's registered graphs"
                )),
                other @ TargetError::OtherLedgersSystemGraph { .. } => {
                    ApiError::invalid_query(format!("SPARQL FROM/FROM NAMED: {other}"))
                }
            })?;
        Self::select_graph_id(db.clone(), graph.g_id)
    }

    /// Validate that SPARQL doesn't have dataset clauses (FROM/FROM NAMED).
    ///
    /// Used by the single-graph *streaming* endpoint (`plan_stream_query`),
    /// which does not support datasets. The buffered `query*` paths instead
    /// build a within-ledger dataset via
    /// [`build_within_ledger_dataset_from_ast`](Self::build_within_ledger_dataset_from_ast)
    /// and only reject cross-ledger clause IRIs.
    pub(crate) fn validate_sparql_for_view(
        &self,
        parsed: Option<&crate::query::helpers::SparqlParse>,
        sparql: &str,
    ) -> Result<()> {
        let ast = parse_and_validate_sparql_from(parsed, sparql, None)?;
        if sparql_ast_has_dataset(&ast) {
            return Err(single_ledger_dataset_clause_error());
        }
        Ok(())
    }

    /// Plan and execute one round against a given fuel tracker, returning the
    /// batches, the plan/exec timings and the state the round read.
    ///
    /// Both cfg arms of the query entry path call this, so they differ only
    /// in the retry wrapper around it and cannot drift apart. That matters
    /// more than it looks: `fluree-db-api`'s dev-dependencies enable the
    /// `residency` feature, and under `resolver = "2"` that unifies into
    /// every target needing dev-deps — so `cargo test -p fluree-db-api` and
    /// every api bench compile the *residency* arm, and the production
    /// `cfg(not(...))` arm is not built there at all. Duplicated bodies would
    /// mean nothing in the api suite exercised what ships.
    ///
    /// Once per query, not per row, so the extra call is not on any hot path.
    async fn plan_and_execute_round<T>(
        &self,
        db: &GraphDb,
        vars: &crate::VarRegistry,
        parsed: &fluree_db_query::ir::Query,
        tracker: &Tracker,
        options: &QueryExecutionOptions,
        before_execute: &mut (impl FnMut(&ExecutableQuery) -> Option<T> + Send),
    ) -> Result<ViewRun<(Vec<crate::Batch>, f64, f64, super::ReadView), T>> {
        let plan_start = fluree_db_core::clock::Instant::now();
        let mut executable = self
            .build_executable_for_view(db, parsed, options.server_identity.as_ref())
            .await?;
        let served = self
            .serve_from_reasoning_index(db, &mut executable, Some(tracker))
            .await?;
        let plan_ms = plan_start.elapsed().as_secs_f64() * 1000.0;
        if let Some(answer) = before_execute(&executable) {
            return Ok(ViewRun::Answered(answer));
        }

        let exec_start = fluree_db_core::clock::Instant::now();
        let db = served.as_ref().unwrap_or(db);
        let own = super::OwnProvider::of(self, db, &executable);
        let (batches, read) = self
            .execute_view_read(db, vars, &executable, tracker, own.as_providers(), options)
            .await?;
        let read_view = super::ReadView::read(db, read);
        Ok(ViewRun::Executed((
            batches,
            plan_ms,
            exec_start.elapsed().as_secs_f64() * 1000.0,
            read_view,
        )))
    }

    /// [`Self::serve_from_reasoning_index`] for a dataset.
    pub(crate) async fn serve_dataset_from_reasoning_index(
        &self,
        dataset: &crate::view::DataSetDb,
        executable: &mut ExecutableQuery,
        tracker: Option<&Tracker>,
    ) -> Result<Option<crate::view::DataSetDb>> {
        let tracked = tracker.is_some_and(Tracker::is_enabled);
        Ok(self
            .dataset_index_answer(dataset, executable, tracked)
            .await?
            .map(|answer| answer.report(tracker)))
    }

    /// [`Self::index_answer`] for a dataset: answered only when every member
    /// is a graph of the primary view's ledger at its `t`, so the head, which
    /// holds every graph, can stand in for all of them.
    pub(crate) async fn dataset_index_answer(
        &self,
        dataset: &crate::view::DataSetDb,
        executable: &mut ExecutableQuery,
        tracked: bool,
    ) -> Result<Option<IndexAnswer<crate::view::DataSetDb>>> {
        let Some(primary) = dataset.primary() else {
            return Ok(None);
        };
        if executable.reasoning.modes.datalog {
            let runtime = self
                .runtime_dataset(dataset, executable.query.union_default_graph)
                .await?;
            if !rules_answered_by_an_index(DefaultGraphShape::of(Some(&runtime))) {
                return Ok(None);
            }
        }
        let within_ledger = dataset
            .default
            .iter()
            .chain(dataset.named.values())
            .all(|v| {
                v.ledger_id == primary.ledger_id
                    && v.t == primary.t
                    && v.commit_id == primary.commit_id
                    && v.instance_bits == primary.instance_bits
            });
        if dataset.is_history_mode() || !within_ledger {
            if executable.reasoning.modes.freshness
                == fluree_db_query::ir::ReasoningFreshness::Strict
                && crate::reasoning_index::program::materializes(&executable.reasoning)
            {
                return Err(ApiError::ReasoningIndexNotReady {
                    ledger_id: primary.ledger_id.to_string(),
                    t: primary.t,
                });
            }
            return Ok(None);
        }
        // A root primary says nothing about the other members.
        let restricted = dataset.any_non_root_policy();
        let Some(served) = self
            .reasoning_index_for(primary, &executable.reasoning, restricted)
            .await?
        else {
            return Ok(None);
        };
        let state = &served.generation.state;
        let mut swapped = dataset.clone();
        for view in swapped.default.iter_mut().chain(swapped.named.values_mut()) {
            *view = crate::reasoning_index::serve::generation_view(view, state);
        }
        let served_reasoning =
            crate::reasoning_index::program::served_reasoning(&executable.reasoning);
        let settled = std::mem::replace(&mut executable.reasoning, served_reasoning);
        let rules = self
            .served_rule_tally(tracked, primary, &settled, &served)
            .await;
        let reasoning = served_tally(&served.view, &settled, restricted, rules, served.tally);
        Ok(Some(IndexAnswer {
            view: swapped,
            reasoning,
        }))
    }

    /// The rules a served generation of a program over `db` was computed
    /// with, for a tracked query's tally: `None` when the answer is not
    /// `tracked` or no datalog ran. A failure to name them leaves them out of
    /// the tally rather than failing the answer.
    async fn served_rule_tally(
        &self,
        tracked: bool,
        db: &GraphDb,
        settled: &fluree_db_query::ir::ReasoningConfig,
        served: &crate::reasoning_index::serve::ServedGeneration,
    ) -> Option<Vec<(String, String)>> {
        if !tracked || !settled.modes.datalog {
            return None;
        }
        match self.served_rules(db, settled, &served.generation).await {
            Ok(rules) => Some(rules),
            Err(error) => {
                tracing::debug!(
                    ledger = %db.ledger_id,
                    %error,
                    "the rules of a served reasoning index could not be named"
                );
                None
            }
        }
    }

    /// Swap in a reasoning index when one can answer `executable` against
    /// `db`: the generation's view to run it against, with reasoning turned off
    /// and the index reported in the tracker's reasoning slot.
    pub(crate) async fn serve_from_reasoning_index(
        &self,
        db: &GraphDb,
        executable: &mut ExecutableQuery,
        tracker: Option<&Tracker>,
    ) -> Result<Option<GraphDb>> {
        let tracked = tracker.is_some_and(Tracker::is_enabled);
        Ok(self
            .index_answer(db, executable, tracked)
            .await?
            .map(|answer| answer.report(tracker)))
    }

    /// The reasoning index that can answer `executable` against `db`, if one
    /// can: the generation's view to run it against, with reasoning turned
    /// off in `executable`, and the reasoning outcome that names the index
    /// (and, when the answer is `tracked`, the rules it was computed with).
    /// A caller with no tracker at hand yet (a streamed query is planned
    /// before its run is given one) reports it when it has one.
    pub(crate) async fn index_answer(
        &self,
        db: &GraphDb,
        executable: &mut ExecutableQuery,
        tracked: bool,
    ) -> Result<Option<IndexAnswer<GraphDb>>> {
        if executable.reasoning.modes.datalog {
            let union = super::union_default_dataset(db, executable);
            if !rules_answered_by_an_index(DefaultGraphShape::of(union.as_ref())) {
                return Ok(None);
            }
        }
        let restricted = !db.is_root()
            || executable
                .graph_policies
                .as_ref()
                .is_some_and(|policies| policies.restricts());
        let Some(served) = self
            .reasoning_index_for(db, &executable.reasoning, restricted)
            .await?
        else {
            return Ok(None);
        };
        let served_reasoning =
            crate::reasoning_index::program::served_reasoning(&executable.reasoning);
        let settled = std::mem::replace(&mut executable.reasoning, served_reasoning);
        let rules = self.served_rule_tally(tracked, db, &settled, &served).await;
        let reasoning = served_tally(&served.view, &settled, restricted, rules, served.tally);
        Ok(Some(IndexAnswer {
            view: served.view,
            reasoning,
        }))
    }

    /// Build an executable for a single view.
    ///
    /// `server_identity` is the auth-layer-verified caller identity that
    /// `f:overrideControl` gates on (`QueryExecutionOptions::server_identity`
    /// at the entry points that carry execution options); `None` is anonymous.
    pub(crate) async fn build_executable_for_view(
        &self,
        db: &GraphDb,
        parsed: &fluree_db_query::ir::Query,
        server_identity: Option<&VerifiedIdentity>,
    ) -> Result<ExecutableQuery> {
        // Start with the standard executable
        let mut executable = prepare_for_execution(parsed);

        // Settled first: a policy on any graph the query reads puts the
        // whole query under a view policy.
        let graph_policies = self
            .ledger_graph_policies(db, super::LedgerGraphs::ReadBy(parsed))
            .await?;
        let under_view_policy =
            !db.is_root() || graph_policies.as_ref().is_some_and(|p| p.restricts());
        executable.graph_policies = graph_policies;

        let db = self
            .apply_reasoning_to_executable(db, &mut executable, under_view_policy, server_identity)
            .await?;

        // Settle the union default graph here, beside the other config
        // defaults: execution reads only the settled switch.
        executable.query.union_default_graph = Some(
            self.reads_union_default_graph(&db, parsed.union_default_graph)
                .await?,
        );

        // A union is a multi-graph dataset even when the caller supplied one
        // view. Hydration cannot yet retain each member's reasoned read state.
        if under_view_policy
            && executable.query.union_default_graph == Some(true)
            && executable.reasoning.modes.has_any_enabled()
            && executable.query.output.has_hydration()
        {
            return Err(ApiError::Query(
                fluree_db_query::QueryError::UnsupportedFeature(
                    "a multi-graph crawl in a reasoning query under a view policy; \
                     use a single-graph view, select variables, or query without reasoning"
                        .to_string(),
                ),
            ));
        }

        self.refuse_suppressed_view_history(&db, parsed, &executable, None, &db.snapshot)
            .await?;

        Ok(executable)
    }

    /// Refuse a read of `db` that needs history its ledger's retention
    /// suppressed. `parsed` holds ids `encoded_with`'s namespace table
    /// assigned (a dataset's primary's, for each of its ledgers). A read of
    /// current state costs a lookup in memory, with no I/O or waiting on
    /// the ledger; see [`Fluree::view_freshness`].
    pub(crate) async fn refuse_suppressed_view_history(
        &self,
        db: &GraphDb,
        parsed: &fluree_db_query::ir::Query,
        executable: &ExecutableQuery,
        history_range: Option<(i64, i64)>,
        encoded_with: &fluree_db_core::LedgerSnapshot,
    ) -> Result<()> {
        use crate::retention::suppression::Freshness;
        self.ensure_read_ready(&db.ledger_id).await?;
        let earlier_point = history_range.is_some() || db.historical;
        let freshness = self.view_freshness(db).await?;
        self.refuse_stale_search_sources(parsed, earlier_point)
            .await?;
        if !earlier_point {
            match freshness {
                Freshness::Current => return Ok(()),
                // Behind, with no removal to refuse a read for.
                Freshness::Behind {
                    journal: Some(holds),
                } if !holds.removals() => return Ok(()),
                Freshness::Behind { .. } => {}
            }
        }
        let reads = || {
            use crate::retention::suppression::{reads_of, with_policy_reads, Reads};
            if executable.reasoning.modes.has_any_enabled() {
                Reads::Everything
            } else {
                with_policy_reads(reads_of(parsed, encoded_with), db.policy(), encoded_with)
            }
        };
        let (from_t, to_t) = match history_range {
            Some((from, to)) => (Some(from), to),
            None => (None, db.t),
        };
        self.refuse_suppressed_history(
            &db.ledger_id,
            crate::retention::suppression::HistoricalRead {
                to_t,
                from_t,
                reads,
            },
        )
        .await
    }

    /// Apply a view's reasoning configuration to an executable.
    ///
    /// Single choke point shared by the single-ledger path
    /// ([`build_executable_for_view`](Self::build_executable_for_view)) and
    /// the dataset path (`build_executable_for_dataset`, which passes the
    /// dataset's primary view) so both engage the same reasoning surface:
    /// the ledger's config-graph defaults, mode precedence, the config
    /// materialization budget, config-graph datalog restrictions, the
    /// query-time rule policy gate, local and cross-ledger `f:rulesSource`,
    /// the `f:schemaSource` bundle (local, cross-ledger, and inline
    /// `opts.ontology`), and a query's `rulesFrom`.
    ///
    /// Config defaults are completed here rather than taken from the view as
    /// received: a view arrives fully prepared, config-attached but
    /// wrapper-less, or bare, depending on which entry point built it. The
    /// completed view is returned, so the caller reads any further config
    /// setting off it without resolving the config again.
    ///
    /// Reasoning the query asks for that the ledger's config won't run for
    /// this request is refused with a 400 rather than replaced: a mode the
    /// config's forced `f:reasoningModes` leave out, `"none"` where they turn
    /// reasoning on, query-time rules, an inline ontology or a
    /// `reasoningTime` under them, and datalog where `f:datalogEnabled
    /// false` applies. A mode the config's own defaults supply is not the
    /// query's doing and is not refused.
    /// Under the caller's own `Force` wrapper the query's modes are overridden
    /// without a word, but its rules, `rulesFrom`, ontology and
    /// `reasoningTime` are refused as under the config's.
    ///
    /// `under_view_policy` is true when a non-root view policy applies —
    /// `!db.is_root()` for a single view, `dataset.any_non_root_policy()`
    /// for a dataset. A query that brings rules there, a `rulesFrom`, an
    /// inline ontology, a `reasoningTime` or a budget is refused;
    /// config-sourced rules attach afterwards because they're
    /// admin-controlled, and so do rules a reasoning wrapper carries. The
    /// gates judge what the query itself brought, read before a wrapper
    /// replaces its modes.
    ///
    /// Which stored rules run is settled here, into the executable's
    /// `ReasoningConfig` and nowhere else: the ledger's own (its query
    /// graph's `f:rule` values, or `rules_source_g_id` for a local
    /// `f:rulesSource`) plus `imported_rules` for a cross-ledger one; or,
    /// when the query names a `rulesFrom`, only the rules it names, as
    /// `imported_rules` with `ImportOrigin::RulesFrom`, with
    /// `rules_source_g_id` cleared and the configured cross-ledger source
    /// not read. Anything that keys on settled reasoning (the reasoning
    /// cache, a materialized index) sees the difference there.
    pub(crate) async fn apply_reasoning_to_executable(
        &self,
        db: &GraphDb,
        executable: &mut ExecutableQuery,
        under_view_policy: bool,
        server_identity: Option<&VerifiedIdentity>,
    ) -> Result<GraphDb> {
        let completed = self.complete_config_defaults(db, server_identity).await?;
        let db = &completed;

        // What the query itself asked for, before the view's and the config's
        // defaults have their say: a mode the config then won't run is
        // refused below rather than dropped.
        let mut asked = executable.reasoning.modes.mode_names();
        let asked_none = executable.reasoning.modes.is_disabled();
        // The rules the query itself brings, read before a wrapper replaces
        // its modes: the gates below judge the caller's own rules, so a
        // restricted caller's are refused rather than replaced away, and rules
        // a wrapper carries (the embedding application's) are not taken for
        // the caller's.
        let caller_rules = CallerRules::of(&executable.reasoning.modes);
        // Likewise the evaluation time and the budget the query itself sets.
        let caller_time = executable.reasoning.modes.evaluation_time.is_some();
        // And the inline ontology it brings.
        let caller_ontology = executable.reasoning.modes.ontology.is_some();
        let caller_budget = {
            let modes = &executable.reasoning.modes;
            modes.max_facts.is_some()
                || modes.max_seconds.is_some()
                || modes.max_memory_mb.is_some()
        };
        let mut config_forced = false;

        // Apply wrapper reasoning if applicable
        if db.reasoning().is_some() {
            // Check query's reasoning state
            let query_has_reasoning = executable.reasoning.modes.has_any_enabled();
            let query_disabled = executable.reasoning.modes.is_disabled();

            // Apply precedence rules. Mode replacement keeps the query's
            // budget and evaluation time: wrapper modes come from config mode
            // strings and never carry either, and whether the query budget
            // survives is decided below by `ConfigReasoningBudget::apply`
            // (override control), not by mode precedence.
            if let Some(effective) = db.effective_reasoning(query_has_reasoning, query_disabled) {
                if db.reasoning_precedence() == crate::view::ReasoningModePrecedence::Force {
                    // The wrapper decides this request's reasoning: the
                    // ledger's config, or the application serving the request.
                    // Rules or axioms the query brings would be replaced with
                    // it, so the query is refused rather than answered without
                    // them. Its modes are refused only where the config forces
                    // them (below); a caller's own wrapper overrides them
                    // without a word, as it documents.
                    let from_config = db.config_forces_reasoning();
                    let refuse = |asked: &str| {
                        if from_config {
                            reasoning_set_by_config(effective, asked)
                        } else {
                            reasoning_set_by_caller(asked)
                        }
                    };
                    if !executable.reasoning.modes.rules.is_empty() {
                        return Err(refuse("add query-time rules"));
                    }
                    if executable.reasoning.modes.rules_from.is_some() {
                        return Err(refuse("name its own rules with rulesFrom"));
                    }
                    if executable.reasoning.modes.ontology.is_some() {
                        return Err(refuse("add an inline ontology"));
                    }
                    // The evaluation time decides what the forced rules
                    // derive (`NOW()` / `TODAY()` in their bodies): setting
                    // it is changing the forced reasoning.
                    if executable.reasoning.modes.evaluation_time.is_some() {
                        return Err(refuse("set the reasoning time (reasoningTime)"));
                    }
                    config_forced = from_config;
                    if !from_config {
                        // The query's modes do not count under the caller's
                        // wrapper, so no later check holds them against it.
                        asked.clear();
                    }
                }
                // Every field the query set that is not a mode selection has
                // to be carried across the mode replacement: wrapper modes
                // never carry one, so anything dropped here is silently lost
                // (the query's budget never applies; `NOW()` in a rule body
                // reads the commit time instead of the query's
                // `reasoningTime`; the axioms of an inline `ontology` never
                // reach the reasoner, and a query reading what they entail
                // comes back empty).
                //
                // An ontology turns on no mode, so a query that brings one
                // without a `"reasoning"` key runs the default's modes, over
                // its axioms. They replace an embedder's wrapper's own
                // ontology, which holds when the query brings none. Under
                // `Force` it was refused above, and so was an evaluation
                // time: only a default the query may override takes either.
                // Query-time `rules` and `rulesFrom` turn datalog on, so
                // under a default the query's own modes run and they never
                // reach this replacement.
                let (max_facts, max_seconds, max_memory_mb, evaluation_time, ontology, freshness) = (
                    executable.reasoning.modes.max_facts,
                    executable.reasoning.modes.max_seconds,
                    executable.reasoning.modes.max_memory_mb,
                    executable.reasoning.modes.evaluation_time.take(),
                    executable.reasoning.modes.ontology.take(),
                    executable.reasoning.modes.freshness,
                );
                executable.reasoning.modes = effective.clone();
                executable.reasoning.modes.max_facts = max_facts;
                executable.reasoning.modes.max_seconds = max_seconds;
                executable.reasoning.modes.max_memory_mb = max_memory_mb;
                executable.reasoning.modes.evaluation_time = evaluation_time;
                if ontology.is_some() {
                    executable.reasoning.modes.ontology = ontology;
                }
                executable.reasoning.modes.freshness = freshness;
            }
        }

        // A mode the query asked for that the config's forced modes leave
        // out, or `"none"` where the config turns reasoning on, is refused:
        // answering without it reads as "reasoning derived nothing" (or, for
        // `none`, passes derived facts off as stored ones). A mode the
        // config's own defaults supply is not the query's doing and stays
        // silent.
        if config_forced {
            let effective = &executable.reasoning.modes;
            let running = effective.mode_names();
            let missing: Vec<&str> = asked
                .iter()
                .copied()
                .filter(|mode| !running.contains(mode))
                .collect();
            if !missing.is_empty() {
                return Err(reasoning_set_by_config(
                    effective,
                    &format!("turn on {}", quoted_list(&missing)),
                ));
            }
            if asked_none && effective.has_any_enabled() {
                return Err(reasoning_set_by_config(
                    effective,
                    "turn reasoning off (\"none\")",
                ));
            }
        }

        // Apply the ledger-config materialization budget. Runs after mode
        // precedence on purpose: the budget governs whichever modes won
        // (config defaults or a query override), and override control decides
        // whether a query-supplied budget survives.
        if let Some(budget) = db.config_reasoning_budget() {
            budget.apply(&mut executable.reasoning.modes);
        }

        // Enforce config-graph datalog restrictions
        if !db.datalog_override_allowed() {
            // Config override denied — force config settings
            if !db.datalog_enabled() {
                // Datalog the query asked for (by name, or by supplying rules
                // or a rulesFrom, which turn it on) is refused; datalog a
                // reasoning default turned on is switched off without a word.
                if asked.contains(&"datalog") && executable.reasoning.modes.datalog {
                    return Err(datalog_not_allowed(caller_rules));
                }
                executable.reasoning.modes.datalog = false;
            }
            if !db.query_time_rules_allowed() {
                if let Some(rules) = caller_rules {
                    return Err(query_time_rules_not_allowed(rules));
                }
            }
        }

        // Query-time datalog rule injection is admin-only: a restricted
        // (non-root view policy) request may not supply inference rules. A rule
        // with a viewable head can launder hidden data the policy author never
        // anticipated — the derived flake is filtered only by its own (s,p,o),
        // not its provenance, and a caller-invented predicate can't be
        // pre-denied. DB-stored rules and OWL reasoning are admin-controlled and
        // unaffected. See docs/security/policy-in-queries.md (Reasoning).
        //
        // Refused rather than dropped: dropped, a query reading a derived
        // predicate came back empty, which reads as "the rules derived nothing".
        //
        // A `rulesFrom` is the same grant: the caller picks the rules, here
        // by naming where they are stored. Rules a reasoning wrapper carries
        // are the embedding application's, not the caller's.
        //
        // So is an evaluation time: the administrator's rules decide what is
        // derived, and with it what a class or `f:query` policy grants, from
        // `NOW()`. A caller who picks the time picks what they derive, and
        // could read as of a time a grant had not yet expired.
        if under_view_policy {
            if let Some(rules) = caller_rules {
                return Err(query_time_rules_under_policy(rules));
            }
            if caller_time {
                return Err(reasoning_input_under_policy(
                    "reasoningTime",
                    "it sets what NOW() and TODAY() return in the ledger's rules, and so \
                     what they derive and what a policy reading derived facts allows",
                ));
            }
            // And a budget: one low enough stops the ledger's rules before
            // they derive what the policy relies on (a class it denies).
            if caller_budget {
                return Err(reasoning_input_under_policy(
                    "reasoningBudget",
                    "a budget can stop the ledger's rules before they derive what a policy \
                     reading derived facts relies on",
                ));
            }
            // An inline ontology is caller-supplied axioms: under OWL2-RL a
            // `rdfs:subPropertyOf` from a hidden property to a visible one
            // re-expresses hidden values, as a caller-supplied rule does.
            if caller_ontology {
                return Err(reasoning_input_under_policy(
                    "inline ontology",
                    "a caller-supplied axiom could derive a visible fact from data the \
                     policy hides",
                ));
            }
        }
        // Execution reads it too: under a view policy, a closure the
        // ledger's own budget caps fails the query instead of answering from
        // incomplete reasoning.
        executable.reasoning.under_view_policy = under_view_policy;

        // Carry the pre-resolved `f:rulesSource` graph id (if any)
        // into the executable so `compute_derived_facts` extracts
        // datalog rules from the configured graph instead of the
        // query graph. A query's `rulesFrom` replaces it.
        let rules_from = executable.reasoning.modes.rules_from.clone();
        executable.reasoning.rules_source_g_id = match rules_from {
            Some(_) => None,
            None => db.rules_source_g_id(),
        };

        // Build a single per-request `ResolveCtx` so every
        // cross-ledger artifact (rules, schema, …) captured by this
        // query observes a coherent head-t per model ledger. Two
        // separate contexts would each lazy-capture a head-t and
        // could disagree if M advances between awaits — that breaks
        // the resolver's per-request consistency contract.
        //
        // Seeded from `db.model_heads()` so a preceding
        // `wrap_policy` call's captures carry forward: policy and
        // reasoning/rules on the same M must agree on which
        // version of M they're enforcing, even though they enter
        // through separate Rust API calls.
        let mut ctx = crate::cross_ledger::ResolveCtx::with_resolved_heads(
            &db.as_graph_db_ref().snapshot.ledger_id,
            self,
            db.model_heads(),
        );

        // Cross-ledger `f:rulesSource`: when M is referenced via
        // `f:ledger`, resolve M's rules graph through the
        // cross-ledger resolver into `executable.reasoning.imported_rules`,
        // which load as stored rules beside D's own. Same-ledger
        // references are handled above via `rules_source_g_id`.
        //
        // A query's `rulesFrom` takes the same resolver to the rules it
        // names, which replace the configured ones: the configured
        // cross-ledger source is not read.
        match rules_from {
            Some(rules_from) => {
                self.attach_rules_from(db, &rules_from, executable, &mut ctx)
                    .await?;
            }
            None => {
                self.attach_cross_ledger_rules(db, executable, &mut ctx)
                    .await?;
            }
        }

        // Resolve `f:schemaSource` + `owl:imports` closure, if configured.
        self.attach_schema_bundle(db, executable, &mut ctx).await?;

        Ok(completed)
    }

    /// Read the rules a query's `rulesFrom` names, at its pin (the rules
    /// ledger's head without one), and settle them as the query's stored
    /// rules: `executable.reasoning.imported_rules`, marked
    /// [`ImportOrigin::RulesFrom`](crate::cross_ledger::ImportOrigin::RulesFrom),
    /// so the ledger's own `f:rule` values are not read beside them. They
    /// load as stored rules, named by their IRI, like a configured
    /// cross-ledger source's, and the tally names the ledger, graph, `t` and
    /// commit they were read at. Skipped when datalog does not run.
    ///
    /// What it names is the request's: a ledger that is not on this
    /// instance, or a graph it does not hold at that `t`, is reported as the
    /// same mistake in a query's own `from` is (404 `NotFound` /
    /// `GraphNotFound`), and a pin raises the time-travel errors a query's
    /// own pin does. So does a pin that needs a rule a removal took out of
    /// the rules ledger's history (410, [`ApiError::HistoryUnavailable`]). A
    /// rule value of another datatype stays a cross-ledger
    /// failure (`ApiError::CrossLedger`, 502), as for a configured source.
    ///
    /// The rules are read on the caller's behalf, so the caller's view
    /// policy on the rules ledger applies as it does on the queried one: a
    /// caller restricted there may not read its rules this way either
    /// ([`Self::require_unrestricted_rules_ledger`]).
    async fn attach_rules_from(
        &self,
        db: &GraphDb,
        rules_from: &fluree_db_query::ir::RulesFrom,
        executable: &mut ExecutableQuery,
        ctx: &mut crate::cross_ledger::ResolveCtx<'_>,
    ) -> Result<()> {
        if !executable.reasoning.modes.datalog {
            return Ok(());
        }
        let at = crate::cross_ledger::rules_from_head(rules_from, ctx).await?;
        self.require_unrestricted_rules_ledger(db, &at).await?;
        // A read as of a past commit, like any other: refused when it needs a
        // rule whose occurrence a removal took out. Before the rules are read,
        // since ones read there earlier may still be cached.
        if at.before_head {
            self.refuse_suppressed_history(
                at.ledger_id.as_str(),
                crate::retention::suppression::HistoricalRead {
                    to_t: at.head.t,
                    from_t: None,
                    reads: || {
                        use crate::retention::suppression::{Fact, Reads};
                        let rule = fluree_vocab::fluree::RULE.to_string();
                        Reads::Facts(vec![Fact::Of(None, rule)])
                    },
                },
            )
            .await?;
        }
        let resolved = crate::cross_ledger::read_rules_from(rules_from, at, ctx).await?;
        let crate::cross_ledger::GovernanceArtifact::Rules(wire) = &resolved.artifact else {
            return Err(crate::error::ApiError::CrossLedger(
                crate::cross_ledger::CrossLedgerError::TranslationFailed {
                    ledger_id: resolved.model_ledger_id.clone(),
                    graph_iri: resolved.graph_iri.clone(),
                    detail: "resolver returned a non-Rules artifact for a rulesFrom request; \
                             resolver dispatch bug"
                        .into(),
                },
            ));
        };
        let mut imported = wire.imported_rules()?;
        imported.origin = crate::cross_ledger::ImportOrigin::RulesFrom;
        executable.reasoning.imported_rules = Some(std::sync::Arc::new(imported));
        Ok(())
    }

    /// Refuse a `rulesFrom` whose rules ledger the caller does not see
    /// unrestricted. A `rulesFrom` is refused under a view policy on the
    /// queried ledger; the rules ledger's own policy (its `f:policyDefaults`,
    /// or what the request's identity or policy selects there) governs the
    /// caller's reads of it too, and the rules would otherwise run, and show
    /// their names in the tally, for a caller who could not read them. The
    /// request's policy is applied to the rules ledger, at the head the rules
    /// are read at, as it was applied to the queried ledger (`db`'s
    /// governance), and anything short of an unrestricted view is refused,
    /// as a view policy on the queried ledger is. Before the rules are read,
    /// so a refusal says nothing about the graph the query names.
    ///
    /// The answer at a commit never changes, so it is kept: a pin before the
    /// rules ledger's head opens the ledger there (index and commits) once,
    /// not on every request. One that read another ledger, as a cross-ledger
    /// `f:policySource` does, can change with that ledger, and is not kept.
    ///
    /// A view no policy was applied to (an embedder querying a plain view)
    /// runs unrestricted everywhere, so no ledger is checked for it.
    async fn require_unrestricted_rules_ledger(
        &self,
        db: &GraphDb,
        at: &crate::cross_ledger::RulesFromHead,
    ) -> Result<()> {
        let Some(governance) = db.governance() else {
            return Ok(());
        };
        let commit = at.head.commit_id.as_ref();
        let key = commit.map(|c| {
            let drops = at.later_drops.clone();
            (at.ledger_id.clone(), c.clone(), governance.digest(), drops)
        });
        let known = key
            .as_ref()
            .and_then(|key| self.governance_cache().unrestricted_view(key));
        let unrestricted = match known {
            Some(unrestricted) => unrestricted,
            None => {
                let rules_ledger = self
                    .load_graph_db_at_commit(at.ledger_id.as_str(), at.head.t, commit)
                    .await?;
                let governed = self.wrap_policy_as(rules_ledger, governance).await?;
                let unrestricted = governed.is_root();
                if let Some(key) = key.filter(|_| governed.model_heads().is_empty()) {
                    self.governance_cache().record_view(key, unrestricted);
                }
                unrestricted
            }
        };
        if unrestricted {
            Ok(())
        } else {
            Err(query_time_rules_under_policy(CallerRules::RulesFrom))
        }
    }

    /// If the resolved datalog config carries a cross-ledger
    /// `f:rulesSource`, dispatch through the cross-ledger resolver
    /// and attach M's rules, with the ledger, graph and `t` they were
    /// read at, as `executable.reasoning.imported_rules`. They are not
    /// query-time rules: the policy gate that refuses caller-supplied
    /// rules does not apply to them, and they parse as stored rules.
    /// Short-circuits when:
    /// - the view has no resolved config,
    /// - no `f:rulesSource` is configured,
    /// - `f:rulesSource` is purely local (`f:ledger` unset — handled
    ///   by the `rules_source_g_id` pre-resolution path),
    /// - datalog reasoning is not enabled on the executable (no point
    ///   pulling rules we won't run).
    ///
    /// Errors propagate as `ApiError::CrossLedger`; the server maps
    /// those to HTTP 502.
    async fn attach_cross_ledger_rules(
        &self,
        db: &GraphDb,
        executable: &mut ExecutableQuery,
        ctx: &mut crate::cross_ledger::ResolveCtx<'_>,
    ) -> Result<()> {
        if !executable.reasoning.modes.datalog {
            return Ok(());
        }
        let Some(resolved) = db.resolved_config() else {
            return Ok(());
        };
        let Some(datalog) = resolved.datalog.as_ref() else {
            return Ok(());
        };
        let Some(source) = datalog.rules_source.as_ref() else {
            return Ok(());
        };
        if source.ledger.is_none() {
            return Ok(());
        }

        let resolved = crate::cross_ledger::resolve_graph_ref(
            source,
            crate::cross_ledger::ArtifactKind::Rules,
            ctx,
        )
        .await?;
        let crate::cross_ledger::GovernanceArtifact::Rules(wire) = &resolved.artifact else {
            return Err(crate::error::ApiError::CrossLedger(
                crate::cross_ledger::CrossLedgerError::TranslationFailed {
                    ledger_id: resolved.model_ledger_id.clone(),
                    graph_iri: resolved.graph_iri.clone(),
                    detail: "resolver returned a non-Rules artifact for a Rules request; \
                             resolver dispatch bug"
                        .into(),
                },
            ));
        };
        executable.reasoning.imported_rules = Some(std::sync::Arc::new(wire.imported_rules()?));
        Ok(())
    }

    /// Resolve the schema bundle from the ledger's reasoning config and attach
    /// the projected schema flakes to `executable.reasoning.schema_bundle`.
    ///
    /// Short-circuits in three cases (no bundle is built, no error is
    /// raised):
    /// - The view has no resolved config.
    /// - Reasoning defaults have no `f:schemaSource`.
    /// - No reasoning mode is in effect, whether disabled
    ///   (`"reasoning": "none"`) or never asked for. Execution reads the
    ///   bundle only to reason, so a query that does not reason must not
    ///   pay for it, nor be exposed to errors from an otherwise-unrelated
    ///   broken ontology import. Inline `opts.ontology` axioms are still
    ///   parsed, and refused if malformed, unless reasoning is disabled.
    ///
    /// Errors with [`ApiError::OntologyImport`] only when reasoning is
    /// actually engaged and an import can't be resolved locally, or when
    /// `f:followOwlImports` is combined with a cross-ledger
    /// `f:schemaSource` (the cross-ledger materializer is single-graph).
    async fn attach_schema_bundle(
        &self,
        db: &GraphDb,
        executable: &mut ExecutableQuery,
        ctx: &mut crate::cross_ledger::ResolveCtx<'_>,
    ) -> Result<()> {
        if executable.reasoning.modes.is_disabled() {
            return Ok(());
        }

        let db_ref = db.as_graph_db_ref();

        // 1. Resolve the configured `f:schemaSource` (if any) into a
        //    bundle, if the query reasons. Either branch — cross-ledger or local — may yield
        //    None when the field isn't configured.
        let configured_bundle = if executable.reasoning.modes.has_any_enabled() {
            self.resolve_configured_schema_bundle(db, &db_ref, ctx)
                .await?
        } else {
            None
        };

        // 2. Parse inline `opts.ontology` axioms (if any) into a
        //    bundle. Layered on top of `configured_bundle` so a
        //    query can extend the ledger's reasoning with per-request
        //    axioms without persisting them.
        //
        //    `take()` so the (potentially large) raw JSON-LD doesn't
        //    ride along on `ReasoningModes.ontology` for the rest of
        //    query preparation — `Query::with_patterns` clones the
        //    reasoning config downstream, and only the compiled
        //    `SchemaBundleFlakes` overlay is needed past this point.
        let inline_bundle = match executable.reasoning.modes.ontology.take() {
            Some(json) => {
                crate::inline_ontology::parse_inline_ontology_to_bundle(&json, db_ref.snapshot)?
            }
            None => None,
        };

        // 3. Merge.
        executable.reasoning.schema_bundle = match (configured_bundle, inline_bundle) {
            (None, None) => None,
            (Some(b), None) | (None, Some(b)) => Some(b),
            (Some(a), Some(b)) => Some(crate::inline_ontology::merge_bundles(a, b)?),
        };
        Ok(())
    }

    /// Resolve the configured `f:schemaSource` (same- or cross-ledger)
    /// into a [`SchemaBundleFlakes`]. Returns `Ok(None)` when no
    /// `f:schemaSource` is configured. Extracted so
    /// [`attach_schema_bundle`] can layer the inline ontology on top
    /// regardless of which configured branch ran (or whether either
    /// ran).
    async fn resolve_configured_schema_bundle(
        &self,
        db: &GraphDb,
        db_ref: &fluree_db_core::GraphDbRef<'_>,
        ctx: &mut crate::cross_ledger::ResolveCtx<'_>,
    ) -> Result<Option<std::sync::Arc<fluree_db_query::schema_bundle::SchemaBundleFlakes>>> {
        let Some(resolved) = db.resolved_config() else {
            return Ok(None);
        };
        let Some(reasoning) = resolved.reasoning.as_ref() else {
            return Ok(None);
        };
        let Some(schema_source) = reasoning.schema_source.as_ref() else {
            return Ok(None);
        };

        // Cross-ledger detection: if the source carries `f:ledger`,
        // dispatch through the cross-ledger resolver and translate
        // the resulting `SchemaArtifactWire` into a SchemaBundleFlakes
        // against D's snapshot.
        if schema_source.ledger.is_some() {
            // The cross-ledger schema materializer resolves a single
            // graph and does not walk `owl:imports`. Fail closed —
            // silently ignoring `f:followOwlImports` would let the user
            // believe the import closure is part of the reasoning view
            // when only the starting graph is.
            if reasoning.follow_owl_imports.unwrap_or(false) {
                return Err(crate::error::ApiError::OntologyImport(
                    "`f:followOwlImports` is not supported with a cross-ledger \
                     `f:schemaSource` — the cross-ledger resolver materializes \
                     the referenced graph only and does not walk `owl:imports`. \
                     Consolidate the schema closure into the referenced graph, \
                     or remove `f:followOwlImports`."
                        .to_string(),
                ));
            }
            let resolved = crate::cross_ledger::resolve_graph_ref(
                schema_source,
                crate::cross_ledger::ArtifactKind::SchemaClosure,
                ctx,
            )
            .await?;
            let crate::cross_ledger::GovernanceArtifact::SchemaClosure(wire) = &resolved.artifact
            else {
                return Err(crate::error::ApiError::CrossLedger(
                    crate::cross_ledger::CrossLedgerError::TranslationFailed {
                        ledger_id: resolved.model_ledger_id.clone(),
                        graph_iri: resolved.graph_iri.clone(),
                        detail: "resolver returned a non-SchemaClosure artifact for a \
                                SchemaClosure request; resolver dispatch bug"
                            .into(),
                    },
                ));
            };
            return Ok(Some(
                wire.translate_to_schema_bundle_flakes(db_ref.snapshot)?,
            ));
        }

        let Some(bundle) =
            crate::ontology_imports::resolve_schema_bundle(*db_ref, reasoning).await?
        else {
            return Ok(None);
        };

        let flakes = crate::ontology_imports::get_or_build_schema_bundle_flakes(
            db_ref.snapshot,
            db_ref.overlay,
            &bundle,
        )
        .await?;
        Ok(Some(flakes))
    }

    /// Execute against a GraphDb with policy awareness.
    ///
    /// Single internal path that handles both policy and non-policy execution.
    /// Threads `binary_store` from the db into `ContextConfig` so that
    /// `BinaryScanOperator` can use the binary cursor path when available.
    pub(crate) async fn execute_view_internal(
        &self,
        db: &GraphDb,
        vars: &crate::VarRegistry,
        executable: &ExecutableQuery,
        tracker: &Tracker,
        options: &QueryExecutionOptions,
    ) -> Result<Vec<crate::Batch>> {
        let own = super::OwnProvider::of(self, db, executable);
        let r2rml = own.as_providers();
        self.execute_view_internal_with_r2rml(db, vars, executable, tracker, r2rml, options)
            .await
    }

    /// Execute against a GraphDb with explicit R2RML provider.
    ///
    /// Used by callers that need R2RML/Iceberg graph source support
    /// (e.g., server query handlers with iceberg support).
    pub(crate) async fn execute_view_internal_with_r2rml(
        &self,
        db: &GraphDb,
        vars: &crate::VarRegistry,
        executable: &ExecutableQuery,
        tracker: &Tracker,
        r2rml: crate::R2rmlProviders<'_>,
        options: &QueryExecutionOptions,
    ) -> Result<Vec<crate::Batch>> {
        self.execute_view_read(db, vars, executable, tracker, r2rml, options)
            .await
            .map(|(batches, _)| batches)
    }

    /// [`Self::execute_view_internal_with_r2rml`], also returning the overlay
    /// the query read when reasoning derived facts: the view's own with the
    /// derived facts merged over it.
    async fn execute_view_read(
        &self,
        db: &GraphDb,
        vars: &crate::VarRegistry,
        executable: &ExecutableQuery,
        tracker: &Tracker,
        r2rml: crate::R2rmlProviders<'_>,
        options: &QueryExecutionOptions,
    ) -> Result<(Vec<crate::Batch>, super::ReadWith)> {
        let db_ref = db.as_graph_db_ref();
        let union = super::union_default_dataset(db, executable);
        // Single-graph view: no dataset-level history detection — current state.
        // Single ledger + root policy ⇒ semantic stats rewrites (redundant
        // `rdf:type` elision) are sound; a non-root enforcer hides rows and must
        // not allow it, and a union default graph reads past the default
        // graph's stats.
        let allow_semantic_elision = union.is_none()
            && executable.graph_policies.is_none()
            && db.policy_enforcer().is_none_or(|p| p.is_root());
        // A time-pinned graph-source view reads that table state, never current.
        crate::graph_source::prepare_graph_sources(
            [db],
            executable.graph_policies.as_deref(),
            r2rml.table_provider,
            options,
        )
        .map_err(query_error_to_api_error)?;
        let mut prepare_config = PrepareConfig::current_with_semantic_elision(
            db.binary_store.as_ref(),
            allow_semantic_elision,
        );
        prepare_config.planning = prepare_config.planning.with_dataset_scope(union.as_ref());
        let prepare_config = prepare_config
            .with_graph_sources(r2rml.provider)
            .with_target(db.member_kind())
            .with_view(super::view_reads(db, executable, union.as_ref()))
            .for_request(Some(tracker), options.cancellation.as_ref());
        let prepared = prepare_execution_with_config(db_ref, executable, &prepare_config)
            .await
            .map_err(|e| query_error_to_api_error(e.name_variables(vars)))?;

        view_context_config!(
            config,
            self,
            db,
            executable,
            tracker,
            options,
            Some((r2rml.provider, r2rml.table_provider)),
        );
        config.dataset = union.as_ref();

        let derived = prepared.derived_overlay.clone().map(|derived| {
            std::sync::Arc::new(fluree_db_query::ReasoningOverlay::shared(
                std::sync::Arc::clone(&db.overlay),
                derived,
            )) as std::sync::Arc<dyn fluree_db_core::OverlayProvider>
        });
        let batches = execute_prepared(db_ref, vars, prepared, config)
            .await
            .map_err(query_error_to_api_error)?;
        let read = match super::Reader::View(db).selects_live(executable) {
            false => super::ReadWith {
                derived,
                live: None,
            },
            true => {
                let read = self.read_with(
                    db, vars, executable, &batches, derived, tracker, r2rml, options,
                );
                Box::pin(read).await.map_err(query_error_to_api_error)?
            }
        };
        Ok((batches, read))
    }

    /// Execute against a GraphDb with policy awareness (tracked variant).
    ///
    /// Uses tracked execution functions to properly record fuel/time/policy stats.
    pub(crate) async fn execute_view_tracked(
        &self,
        db: &GraphDb,
        vars: &crate::VarRegistry,
        executable: &ExecutableQuery,
        tracker: &Tracker,
        options: &QueryExecutionOptions,
    ) -> std::result::Result<(Vec<crate::Batch>, super::ReadWith), fluree_db_query::QueryError>
    {
        let own = super::OwnProvider::of(self, db, executable);
        let r2rml = own.as_providers();
        self.execute_view_tracked_with_r2rml(db, vars, executable, tracker, r2rml, options)
            .await
    }

    pub(crate) async fn execute_view_tracked_with_r2rml(
        &self,
        db: &GraphDb,
        vars: &crate::VarRegistry,
        executable: &ExecutableQuery,
        tracker: &Tracker,
        r2rml: crate::R2rmlProviders<'_>,
        options: &QueryExecutionOptions,
    ) -> std::result::Result<(Vec<crate::Batch>, super::ReadWith), fluree_db_query::QueryError>
    {
        // Record whether policy governs this request, before executing: the
        // state comes from the prepared view, so it is reported even when
        // execution returns no rows or fails part-way.
        tracker.record_policy_enforcement(super::policy_enforcement(
            db,
            executable.graph_policies.as_deref(),
        ));

        let db_ref = db.as_graph_db_ref();
        let union = super::union_default_dataset(db, executable);
        // Single-graph view: no dataset-level history detection — current state.
        // Single ledger + root policy ⇒ semantic stats rewrites are sound,
        // unless a union default graph reads past the default graph's stats.
        let allow_semantic_elision = union.is_none()
            && executable.graph_policies.is_none()
            && db.policy_enforcer().is_none_or(|p| p.is_root());
        crate::graph_source::prepare_graph_sources(
            [db],
            executable.graph_policies.as_deref(),
            r2rml.table_provider,
            options,
        )?;
        let mut prepare_config = PrepareConfig::current_with_semantic_elision(
            db.binary_store.as_ref(),
            allow_semantic_elision,
        );
        prepare_config.planning = prepare_config.planning.with_dataset_scope(union.as_ref());
        let prepare_config = prepare_config
            .with_graph_sources(r2rml.provider)
            .with_target(db.member_kind())
            .with_view(super::view_reads(db, executable, union.as_ref()))
            .for_request(Some(tracker), options.cancellation.as_ref());
        let mut prepared = prepare_execution_with_config(db_ref, executable, &prepare_config)
            .await
            .map_err(|e| e.name_variables(vars))?;
        // A tracked lane: its tally reaches the caller.
        name_reasoned_data_commit(db, &mut prepared, tracker).await;

        view_context_config!(
            config,
            self,
            db,
            executable,
            tracker,
            options,
            Some((r2rml.provider, r2rml.table_provider)),
        );
        config.dataset = union.as_ref();

        let derived = prepared.derived_overlay.clone().map(|derived| {
            std::sync::Arc::new(fluree_db_query::ReasoningOverlay::shared(
                std::sync::Arc::clone(&db.overlay),
                derived,
            )) as std::sync::Arc<dyn fluree_db_core::OverlayProvider>
        });
        let batches = execute_prepared(db_ref, vars, prepared, config).await?;
        let read = match super::Reader::View(db).selects_live(executable) {
            false => super::ReadWith {
                derived,
                live: None,
            },
            true => {
                let read = self.read_with(
                    db, vars, executable, &batches, derived, tracker, r2rml, options,
                );
                Box::pin(read).await?
            }
        };
        Ok((batches, read))
    }

    /// What the result of a query on `db` that selects nodes with live values keeps
    /// besides its rows.
    #[allow(clippy::too_many_arguments)]
    async fn read_with(
        &self,
        db: &GraphDb,
        vars: &crate::VarRegistry,
        executable: &ExecutableQuery,
        batches: &[crate::Batch],
        derived: Option<std::sync::Arc<dyn fluree_db_core::OverlayProvider>>,
        tracker: &Tracker,
        r2rml: crate::R2rmlProviders<'_>,
        options: &QueryExecutionOptions,
    ) -> std::result::Result<super::ReadWith, fluree_db_query::QueryError> {
        // The nodes are rendered from what the query read.
        let reasoned = derived.as_ref();
        let reasoned = reasoned.map(|derived| db.reasoned(std::sync::Arc::clone(derived)));
        let reader = super::Reader::View(reasoned.as_ref().unwrap_or(db));
        let live = self
            .live_nodes(reader, vars, executable, batches, tracker, r2rml, options)
            .await?;
        Ok(super::ReadWith { derived, live })
    }
}

/// Name the data a tracked reasoning run read by the commit that produced its
/// `t`, for the tally's `data` block. Only when the request is tracked and its
/// query materialized: off the head this is an index read, which an untracked
/// query (whose tally nobody reads) never pays.
pub(crate) async fn name_reasoned_data_commit(
    db: &GraphDb,
    prepared: &mut fluree_db_query::execute::PreparedExecution,
    tracker: &Tracker,
) {
    if tracker.is_enabled() && prepared.reasoning_diagnostics.is_some() {
        prepared.data_commit_id = db.commit_id_at_t().await.map(|id| id.to_string());
    }
}

/// The rules a query brings itself: query-time `rules`, a `rulesFrom` rules
/// source, or both. Either way the caller picks the rules a run reasons
/// with, so both are admin-only, refused by the same gates, and turn datalog
/// on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CallerRules {
    QueryTime,
    RulesFrom,
    Both,
}

impl CallerRules {
    pub(crate) fn of(modes: &fluree_db_query::ir::ReasoningModes) -> Option<Self> {
        match (!modes.rules.is_empty(), modes.rules_from.is_some()) {
            (false, false) => None,
            (true, false) => Some(Self::QueryTime),
            (false, true) => Some(Self::RulesFrom),
            (true, true) => Some(Self::Both),
        }
    }

    /// The rules, as a refusal names them.
    fn named(self) -> &'static str {
        match self {
            Self::QueryTime => "query-time datalog rules",
            Self::RulesFrom => "rules named with rulesFrom",
            Self::Both => "query-time datalog rules and rules named with rulesFrom",
        }
    }

    /// What an administrator can do instead, as a refusal says it: make
    /// the rules the ledger's own, which only an administrator may.
    fn administrator_path(self) -> &'static str {
        match self {
            Self::QueryTime => "store them in the ledger (f:rule)",
            Self::RulesFrom => "make them the ledger's configured rules (f:rulesSource)",
            Self::Both => {
                "store them in the ledger (f:rule) or make them its configured \
                 rules (f:rulesSource)"
            }
        }
    }

    /// Why datalog runs, as a refusal says it.
    fn turn_on_datalog(self) -> &'static str {
        match self {
            Self::QueryTime => "query-time rules turn it on",
            Self::RulesFrom => "rulesFrom turns it on",
            Self::Both => "query-time rules and rulesFrom turn it on",
        }
    }
}

/// The refusal for query-time `rules`, or a `rulesFrom`, under a view policy.
/// Query-time rules were dropped without a word, and a query reading a
/// derived predicate came back empty.
///
/// It does not send the caller to store the rules instead: stored rules
/// are administrator-controlled and their bodies read all of the ledger's
/// data, whatever a caller's policy hides, so they are no policy-safe path
/// for a restricted caller, only one an administrator may choose.
pub(crate) fn query_time_rules_under_policy(rules: CallerRules) -> ApiError {
    ApiError::ReasoningRefused(format!(
        "{} need an unrestricted view: under a view policy, a caller-supplied rule could \
         derive a visible fact from data the policy hides. Query without a policy, or ask \
         an administrator to {}",
        rules.named(),
        rules.administrator_path()
    ))
}

/// The refusal for a reasoning input (`setting`, the query key) a query
/// brings under a view policy, saying `why` it decides what a restricted
/// caller sees: the same refusal family as query-time rules under policy.
pub(crate) fn reasoning_input_under_policy(setting: &str, why: &str) -> ApiError {
    ApiError::ReasoningRefused(format!(
        "a query's {setting} needs an unrestricted view: under a view policy, {why}. Leave \
         it out of the query, or query without a policy"
    ))
}

/// The refusal for query-time `rules`, or a `rulesFrom`, the ledger's config
/// does not allow for this request (`f:allowQueryTimeRules false` under an
/// override control that denies it). Query-time rules were dropped without a
/// word, too.
pub(crate) fn query_time_rules_not_allowed(rules: CallerRules) -> ApiError {
    ApiError::ReasoningRefused(format!(
        "this ledger's config does not allow {} for this request \
         (f:allowQueryTimeRules false). Ask with an identity its override control allows, \
         or ask an administrator to {}",
        rules.named(),
        rules.administrator_path()
    ))
}

/// The refusal for reasoning a query asks for that the ledger's config does
/// not let it have: the config's `f:reasoningDefaults` apply to this request
/// under an `f:overrideControl` that does not allow it to change them, and
/// `asked` (e.g. "turn on 'datalog'") is what the query wanted. It used to be
/// answered with the config's reasoning instead, without a word.
fn reasoning_set_by_config(config: &fluree_db_query::ir::ReasoningModes, asked: &str) -> ApiError {
    let modes = config.mode_names();
    let modes = if modes.is_empty() {
        "none".to_string()
    } else {
        modes.join(", ")
    };
    ApiError::ReasoningRefused(format!(
        "this ledger's config sets the reasoning for this request (f:reasoningModes {modes}, \
         under an f:overrideControl that does not allow this request to change it), so a \
         query cannot {asked}. Leave it out of the query, or ask with an identity the \
         override control allows"
    ))
}

/// The refusal for what a query brings besides modes (query-time `rules`, a
/// `rulesFrom`, an inline `ontology`, as `asked` says) under the caller's own
/// `Force` reasoning wrapper
/// ([`ReasoningModePrecedence::Force`](crate::view::ReasoningModePrecedence::Force)):
/// the application serving the request fixed its reasoning. The query's
/// modes are overridden without a word, as that wrapper documents; these
/// went with them, and a query reading what they derive came back as if
/// they had derived nothing.
fn reasoning_set_by_caller(asked: &str) -> ApiError {
    ApiError::ReasoningRefused(format!(
        "the reasoning for this request is fixed by the application serving it (a Force \
         reasoning wrapper on the view), so a query cannot {asked}. Leave it out of the query"
    ))
}

/// The refusal for datalog a query asks for (by name, or with query-time
/// `rules` or a `rulesFrom`, which turn it on) where the ledger's config turns
/// datalog off for the request (`f:datalogEnabled false` under an override
/// control that denies it). It used to be switched off without a word.
fn datalog_not_allowed(by_rules: Option<CallerRules>) -> ApiError {
    let how = by_rules.map_or(String::new(), |rules| {
        format!(" ({})", rules.turn_on_datalog())
    });
    ApiError::ReasoningRefused(format!(
        "this ledger's config does not allow a query to turn on reasoning mode 'datalog'{how} \
         for this request (f:datalogEnabled false, under an f:overrideControl that does not \
         allow this request to change it). Leave it out of the query, or ask with an \
         identity the override control allows"
    ))
}

/// `'a'`, `'a' and 'b'`, `'a', 'b' and 'c'`.
fn quoted_list(items: &[&str]) -> String {
    let quoted: Vec<String> = items.iter().map(|item| format!("'{item}'")).collect();
    match quoted.split_last() {
        None => String::new(),
        Some((last, [])) => last.clone(),
        Some((last, rest)) => format!("{} and {last}", rest.join(", ")),
    }
}

// ============================================================================
// Error Conversion Helpers
// ============================================================================

/// Mark a result produced on the R2RML / graph-source execution path, tracked or
/// not. The resolved view of a genuine graph source carries `graph_source_id =
/// Some` (set by `load_view`); a native ledger reached with `.with_r2rml()`
/// attached but no mapping stays `None` → unchanged.
///
/// A virtual source has no `t`: the genesis view's 0 is a placeholder, and
/// advertising it would have a client (the MCP pagination protocol) pin the
/// next page to `@t:0`, which a graph source refuses.
fn mark_graph_source_result(result: &mut QueryResult, db: &GraphDb) {
    if db.graph_source_id.is_some() {
        result.t = None;
    }
}

fn query_error_to_api_error(err: fluree_db_query::QueryError) -> ApiError {
    ApiError::Query(err)
}

/// Rejection for a dataset clause on a surface that does not support datasets
/// (streaming views, R2RML-provider queries). One definition so the message
/// cannot drift between its call sites.
fn single_ledger_dataset_clause_error() -> ApiError {
    ApiError::invalid_query(
        "SPARQL FROM/FROM NAMED clauses are not supported on a single-ledger GraphDb. \
         Use query_connection_sparql for multi-ledger queries.",
    )
}

/// Error for a `FROM <from> TO <to>` history-range clause on the within-ledger
/// path: the clause names a time range, not a graph of this ledger.
fn history_range_dataset_error() -> ApiError {
    ApiError::invalid_query(
        "SPARQL `FROM <from> TO <to>` is the Fluree history-range extension, not \
         a within-ledger dataset clause; issue it through the connection/history \
         query path.",
    )
}

#[cfg(test)]
mod tests {

    use crate::FlureeBuilder;
    use serde_json::json;

    #[tokio::test]
    async fn test_query_jsonld() {
        let fluree = FlureeBuilder::memory().build_memory();

        // Create ledger with data (using full IRIs)
        let ledger = fluree.create_ledger("testdb").await.unwrap();
        let txn = json!({
            "insert": [{
                "@id": "http://example.org/alice",
                "http://example.org/name": "Alice"
            }]
        });
        let _ledger = fluree.update(ledger, &txn).await.unwrap().ledger;

        let db = fluree.db("testdb:main").await.unwrap();
        let query = json!({
            "select": ["?name"],
            "where": {"@id": "http://example.org/alice", "http://example.org/name": "?name"}
        });

        let result = fluree.query(&db, &query).await.unwrap();
        assert!(!result.batches.is_empty());
    }

    #[tokio::test]
    async fn test_query_sparql() {
        let fluree = FlureeBuilder::memory().build_memory();

        // Create ledger with data
        let ledger = fluree.create_ledger("testdb").await.unwrap();
        let txn = json!({
            "insert": [{
                "@id": "http://example.org/alice",
                "http://example.org/name": "Alice"
            }]
        });
        let _ledger = fluree.update(ledger, &txn).await.unwrap().ledger;

        let db = fluree.db("testdb:main").await.unwrap();
        let result = fluree
            .query(
                &db,
                "SELECT ?name WHERE { <http://example.org/alice> <http://example.org/name> ?name }",
            )
            .await
            .unwrap();

        assert!(!result.batches.is_empty());
    }

    #[tokio::test]
    async fn test_query_sparql_cross_ledger_dataset_rejected() {
        let fluree = FlureeBuilder::memory().build_memory();
        let _ledger = fluree.create_ledger("testdb").await.unwrap();

        let db = fluree.db("testdb:main").await.unwrap();

        // A FROM clause whose IRI names neither the ledger alias nor a graph in
        // this ledger is a cross-ledger dataset — still rejected (within-ledger
        // FROM is exercised in the it_query_dataset integration tests).
        let result = fluree
            .query(
                &db,
                "SELECT * FROM <http://other.org/ledger> WHERE { ?s ?p ?o }",
            )
            .await;

        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(err.to_string().contains("FROM"));
    }

    #[tokio::test]
    async fn test_query_jsonld_format() {
        let fluree = FlureeBuilder::memory().build_memory();

        // Create ledger with data
        let ledger = fluree.create_ledger("testdb").await.unwrap();
        let txn = json!({
            "insert": [{
                "@id": "http://example.org/alice",
                "http://example.org/name": "Alice"
            }]
        });
        let _ledger = fluree.update(ledger, &txn).await.unwrap().ledger;

        let db = fluree.db("testdb:main").await.unwrap();
        let query = json!({
            "select": ["?name"],
            "where": {"@id": "http://example.org/alice", "http://example.org/name": "?name"}
        });

        let result = db
            .query(&fluree)
            .jsonld(&query)
            .execute_formatted()
            .await
            .unwrap();

        // Should be JSON-LD formatted
        assert!(result.is_array() || result.is_object());
    }

    #[tokio::test]
    async fn test_query_with_time_travel() {
        let fluree = FlureeBuilder::memory().build_memory();

        // Create ledger with data at t=1
        let ledger = fluree.create_ledger("testdb").await.unwrap();
        let txn = json!({
            "insert": [{
                "@id": "http://example.org/alice",
                "http://example.org/name": "Alice"
            }]
        });
        let _ledger = fluree.update(ledger, &txn).await.unwrap().ledger;

        // Query at t=0 (before insert)
        let db = fluree.db_at_t("testdb:main", 0).await.unwrap();
        let query = json!({
            "select": ["?name"],
            "where": {"@id": "http://example.org/alice", "http://example.org/name": "?name"}
        });
        let result = fluree.query(&db, &query).await.unwrap();
        assert!(result.batches.is_empty() || result.batches[0].is_empty());

        // Query at t=1 (after insert)
        let db = fluree.db_at_t("testdb:main", 1).await.unwrap();
        let result = fluree.query(&db, &query).await.unwrap();
        assert!(!result.batches.is_empty());
    }
}

/// End-to-end routing coverage for the graph-source pattern guard.
///
/// The rewrite-level unit test in `fluree-db-query` (`rewrite.rs`,
/// `non_lowered_subscopes_are_flagged_unsupported`) exercises the rewriter in
/// isolation and would keep passing if the routing that feeds it broke — which
/// is exactly how the `GRAPH`-block bypass survived. These drive the real query
/// entry point against a real graph-source view instead, so the four routes a
/// query can take to a graph source stay pinned together: with the auto-wrap,
/// with the user's own `GRAPH` block, with both, and with neither pattern kind
/// involved.
#[cfg(test)]
mod graph_source_guard_tests {
    use crate::view::GraphDb;
    use crate::{FlureeBuilder, QueryExecutionOptions};
    use async_trait::async_trait;
    use fluree_db_query::r2rml::{
        ColumnBatchStream, R2rmlProvider, R2rmlTableProvider, ScanFilter, ScanTopK,
    };
    use fluree_db_r2rml::mapping::CompiledR2rmlMapping;
    use std::sync::Arc;

    const GS_ID: &str = "fs3repro:main";
    const NS_CODE: u16 = 9_999;
    const NS_IRI: &str = "http://fs3.example/";
    const EDGE_PRED: &str = "http://fs3.example/vocab#edge";
    const N1: &str = "http://fs3.example/node/n1";

    /// Marker the stub errors with, so a test can prove a pattern reached the
    /// R2RML scan layer rather than being refused on the way there.
    const SCAN_MARKER: &str = "GSGUARD-SCAN-REACHED";

    /// Reports a mapping for the graph source — all the rewrite decision needs —
    /// and fails loudly if anything gets as far as scanning a table.
    #[derive(Debug)]
    struct StubProvider {
        mapping: Arc<CompiledR2rmlMapping>,
    }

    impl StubProvider {
        fn new() -> Self {
            use fluree_db_r2rml::mapping::{
                ObjectMap, PredicateMap, PredicateObjectMap, TriplesMap,
            };
            let tm = TriplesMap::new("#Edge", "fs3.edge")
                .with_subject_template("http://fs3.example/node/{src}")
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant(EDGE_PRED),
                    object_map: ObjectMap::column("dst"),
                });
            Self {
                mapping: Arc::new(CompiledR2rmlMapping::new(vec![tm])),
            }
        }
    }

    #[async_trait]
    impl R2rmlProvider for StubProvider {
        async fn has_r2rml_mapping(&self, _graph_source_id: &str) -> fluree_db_query::Result<bool> {
            Ok(true)
        }

        async fn compiled_mapping(
            &self,
            _graph_source_id: &str,
            _as_of_t: Option<i64>,
        ) -> fluree_db_query::Result<Arc<CompiledR2rmlMapping>> {
            Ok(Arc::clone(&self.mapping))
        }
    }

    #[async_trait]
    impl R2rmlTableProvider for StubProvider {
        async fn scan_table(
            &self,
            _graph_source_id: &str,
            _table_name: &str,
            _projection: &[String],
            _filters: &[ScanFilter],
            _topk: Option<&ScanTopK>,
            _as_of_t: Option<i64>,
        ) -> fluree_db_query::Result<ColumnBatchStream> {
            Err(fluree_db_query::QueryError::Internal(
                SCAN_MARKER.to_string(),
            ))
        }
    }

    /// The view `resolve_graph_source` hands back for a registered graph source:
    /// a genesis (zero-flake) snapshot named for the source and tagged with its
    /// id, with the fixture's namespace registered so IRIs encode. Built the
    /// same way here so no nameservice registration (and no `iceberg` feature)
    /// is needed to exercise the routing.
    fn graph_source_view() -> GraphDb {
        let mut snapshot = fluree_db_core::LedgerSnapshot::genesis(GS_ID);
        snapshot
            .insert_namespace_code(NS_CODE, NS_IRI.to_string())
            .expect("namespace registration");
        let state =
            fluree_db_ledger::LedgerState::new(snapshot, fluree_db_novelty::Novelty::new(0));
        let mut db = GraphDb::from_ledger_state(&state);
        db.graph_source_id = Some(GS_ID.into());
        db
    }

    /// Run `sparql` against a graph-source view through the R2RML query entry
    /// point, returning the error message (every arm here ends in an error: a
    /// refusal, or the stub's scan marker).
    async fn query_err(sparql: &str) -> String {
        let fluree = FlureeBuilder::memory().build_memory();
        let db = graph_source_view();
        let stub = StubProvider::new();
        fluree
            .query_view_with_r2rml_options(
                &db,
                sparql,
                &stub,
                &stub,
                QueryExecutionOptions::default(),
            )
            .await
            .expect_err("every arm of this matrix ends in an error")
            .to_string()
    }

    fn assert_refused(msg: &str, context: &str) {
        assert!(
            msg.contains("property path") && msg.contains("cannot be evaluated"),
            "{context}: expected the unsupported-pattern refusal, got: {msg}"
        );
    }

    /// The bypass. A quantifier at the top level next to the user's own `GRAPH`
    /// block: the auto-wrap declines the whole query, so nothing routes the path
    /// to `GraphOperator` and its guard never sees it. Before the pre-execution
    /// check this returned HTTP 200 with zero rows.
    #[tokio::test]
    async fn quantifier_beside_an_explicit_graph_block_is_refused() {
        for label in ["+", "*", "?"] {
            let msg = query_err(&format!(
                "SELECT ?o WHERE {{ <{N1}> <{EDGE_PRED}>{label} ?o . \
                 GRAPH <{GS_ID}> {{ ?a <{EDGE_PRED}> ?c }} }}"
            ))
            .await;
            assert_refused(&msg, &format!("`edge{label}` beside a GRAPH block"));
        }
    }

    /// The route that already worked, unchanged: with no `GRAPH` block of its
    /// own the query is auto-wrapped, and the rewrite guard refuses it inside
    /// the scope. Pinned so the pre-execution check cannot quietly become the
    /// only thing holding this up.
    #[tokio::test]
    async fn quantifier_with_no_graph_block_is_still_refused() {
        for label in ["+", "*", "?"] {
            let msg = query_err(&format!(
                "SELECT ?o WHERE {{ <{N1}> <{EDGE_PRED}>{label} ?o }}"
            ))
            .await;
            assert_refused(&msg, &format!("bare `edge{label}`"));
        }
    }

    /// Also unchanged: a quantifier the user scoped into a `GRAPH` block itself.
    #[tokio::test]
    async fn quantifier_inside_an_explicit_graph_block_is_still_refused() {
        let msg = query_err(&format!(
            "SELECT ?o WHERE {{ GRAPH <{GS_ID}> {{ <{N1}> <{EDGE_PRED}>+ ?o }} }}"
        ))
        .await;
        assert_refused(&msg, "`edge+` inside a GRAPH block");
    }

    /// No over-refusal: a fixed-length pattern in a legitimately scoped `GRAPH`
    /// block still lowers to an R2RML scan and reaches the provider. This is the
    /// contrast the original reporter measured, and the property the guard must
    /// not break.
    #[tokio::test]
    async fn fixed_length_pattern_in_a_graph_block_still_reaches_the_provider() {
        let msg = query_err(&format!(
            "SELECT ?o WHERE {{ GRAPH <{GS_ID}> {{ <{N1}> <{EDGE_PRED}> ?o }} }}"
        ))
        .await;
        assert!(
            msg.contains(SCAN_MARKER),
            "a fixed-length pattern must reach the R2RML scan, not a guard: {msg}"
        );
    }

    /// A plain triple stranded at the top level by the same bypass is refused
    /// too. It is lowerable in principle, but not on this plan — nothing routes
    /// it to the provider, so it reads the empty genesis index and zeroes the
    /// whole conjunction. Verified before implementing: it returns HTTP 200 with
    /// 0 rows today.
    #[tokio::test]
    async fn top_level_triple_beside_an_explicit_graph_block_is_refused() {
        let msg = query_err(&format!(
            "SELECT ?o WHERE {{ <{N1}> <{EDGE_PRED}> ?o . \
             GRAPH <{GS_ID}> {{ ?a <{EDGE_PRED}> ?c }} }}"
        ))
        .await;
        assert!(
            msg.contains("top-level triple pattern") && msg.contains("Move them inside"),
            "expected the unroutable-top-level refusal naming the workaround, got: {msg}"
        );
    }

    /// Scope guard: the refusal is for *conjunctive* top-level triples only. A
    /// vacuous `OPTIONAL` still emits its left side, so refusing it would reject
    /// a query that returns rows today — those stay out of scope until the
    /// patterns can actually be routed.
    #[tokio::test]
    async fn a_top_level_optional_beside_a_graph_block_is_not_refused() {
        let msg = query_err(&format!(
            "SELECT ?o WHERE {{ GRAPH <{GS_ID}> {{ <{N1}> <{EDGE_PRED}> ?o }} \
             OPTIONAL {{ ?o <{EDGE_PRED}> ?x }} }}"
        ))
        .await;
        assert!(
            msg.contains(SCAN_MARKER),
            "an OPTIONAL body must not be refused — the GRAPH block still scans: {msg}"
        );
    }

    /// Scope guard: patterns that never read this view's index — `VALUES`,
    /// `BIND`, `FILTER`, and the search adapters, which carry their own graph
    /// source and route independently — must survive at the top level.
    #[tokio::test]
    async fn top_level_values_beside_a_graph_block_is_not_refused() {
        let msg = query_err(&format!(
            "SELECT ?o ?v WHERE {{ VALUES ?v {{ 1 }} \
             GRAPH <{GS_ID}> {{ <{N1}> <{EDGE_PRED}> ?o }} }}"
        ))
        .await;
        assert!(
            msg.contains(SCAN_MARKER),
            "VALUES reads no index and must not be refused: {msg}"
        );
    }

    // -----------------------------------------------------------------------
    // The refusal has to be spelled in the language the user is writing
    // -----------------------------------------------------------------------

    /// SPARQL scopes with `GRAPH <iri> { … }`, so that is what a SPARQL user is
    /// told to write.
    #[tokio::test]
    async fn a_sparql_refusal_names_sparql_scoping_syntax() {
        let msg = query_err(&format!(
            "SELECT ?o WHERE {{ <{N1}> <{EDGE_PRED}> ?o . \
             GRAPH <{GS_ID}> {{ ?a <{EDGE_PRED}> ?c }} }}"
        ))
        .await;
        assert!(
            msg.contains("`GRAPH <source> { … }` block") && msg.contains(GS_ID),
            "a SPARQL user must be shown SPARQL scoping syntax: {msg}"
        );
        assert!(
            !msg.contains("\"graph\""),
            "and must not be shown the JSON-LD form: {msg}"
        );
    }

    /// JSON-LD scopes with a `"graph"` object, not a `GRAPH` keyword. Telling a
    /// JSON-LD user to write SPARQL is the same defect as telling them nothing —
    /// this is the reachable half of the review's query-language finding.
    #[tokio::test]
    async fn a_jsonld_refusal_names_jsonld_scoping_syntax() {
        let fluree = FlureeBuilder::memory().build_memory();
        let db = graph_source_view();
        let stub = StubProvider::new();
        let q = serde_json::json!({
            "select": ["?o"],
            "where": [
                {"@id": N1, EDGE_PRED: "?o"},
                ["graph", GS_ID, {"@id": "?a", EDGE_PRED: "?c"}]
            ]
        });
        let msg = fluree
            .query_view_with_r2rml_options(&db, &q, &stub, &stub, QueryExecutionOptions::default())
            .await
            .expect_err("the stranded top-level pattern is refused")
            .to_string();
        assert!(
            msg.contains("\"graph\": \"source\"") && msg.contains("\"where\""),
            "a JSON-LD user must be shown the JSON-LD scoping form: {msg}"
        );
        assert!(
            !msg.contains("GRAPH <source>"),
            "and must not be shown SPARQL syntax: {msg}"
        );
    }

    /// The review asked whether a Cypher user can be told to write `GRAPH { }`,
    /// which is not Cypher syntax. They cannot: Cypher lowering emits no
    /// `Pattern::Graph`, so `maybe_wrap_for_graph_source` always wraps a Cypher
    /// query whole and never strands a top-level pattern for the guard to find.
    /// This pins that structurally — if Cypher ever gains a graph-scoping
    /// construct, this test fails and the Cypher wording stops being hypothetical.
    #[tokio::test]
    async fn cypher_over_a_graph_source_cannot_reach_the_graph_block_advice() {
        let fluree = FlureeBuilder::memory().build_memory();
        let db = graph_source_view().with_default_context(Some(
            serde_json::json!({"@vocab": "http://fs3.example/vocab#"}),
        ));

        for cypher in [
            "MATCH (a)-[:edge]->(b) RETURN b",
            // A variable-length pattern, which lowers to Pattern::PropertyPath —
            // the kind the other guard refuses when it sits outside a scope.
            "MATCH (a)-[:edge*1..3]->(b) RETURN b",
        ] {
            let result = fluree.query_cypher(&db, cypher).await;
            let msg = match &result {
                Ok(_) => String::new(),
                Err(e) => e.to_string(),
            };
            assert!(
                !msg.contains("cannot evaluate") && !msg.contains("Move them inside"),
                "Cypher must not be handed graph-block advice for `{cypher}`: {msg}"
            );
        }
    }

    // -----------------------------------------------------------------------
    // Dataset shapes
    // -----------------------------------------------------------------------

    /// A hand-built IR query: one stranded top-level triple beside a scoped
    /// block. Built directly so the dataset gates can be exercised without
    /// standing up a resolvable multi-source dataset.
    fn stranded_query() -> fluree_db_query::ir::Query {
        use fluree_db_query::ir::triple::{Ref, Term, TriplePattern};
        use fluree_db_query::ir::{GraphName, Pattern, Query, QueryOutput};

        let mut vars = fluree_db_query::VarRegistry::new();
        let o = vars.get_or_insert("?o");
        let mut query = Query::new(fluree_graph_json_ld::ParsedContext::default());
        query.patterns = vec![
            Pattern::Triple(TriplePattern::new(Ref::Var(o), Ref::Var(o), Term::Var(o))),
            Pattern::Graph {
                name: GraphName::Iri(GS_ID.into()),
                patterns: vec![],
            },
        ];
        query.output = QueryOutput::select_all(vec![o]);
        query
    }

    fn graph_source_view_named(gs_id: &str) -> GraphDb {
        let mut db = graph_source_view();
        db.graph_source_id = Some(gs_id.into());
        db
    }

    /// With several *different* sources in the default set, the refusal must
    /// name all of them: "move it into `GRAPH <primary>`" would be advice to
    /// silently exclude the rest.
    #[test]
    fn a_multi_source_dataset_refusal_names_every_source() {
        let dataset = crate::view::DataSetDb::new()
            .with_default(graph_source_view_named("warehouse-a:main"))
            .with_default(graph_source_view_named("warehouse-b:main"));

        let err = super::guard_dataset_graph_source_patterns(
            &dataset,
            &stranded_query(),
            super::QuerySyntax::Sparql,
        )
        .expect_err("all defaults are graph sources, so the stranded triple is refused");
        let msg = err.to_string();

        assert!(
            msg.contains("warehouse-a:main") && msg.contains("warehouse-b:main"),
            "every source in the default set must be named: {msg}"
        );
        assert!(
            msg.contains("graph sources"),
            "and the subject must be plural: {msg}"
        );
        assert!(
            !msg.contains("drop the explicit block"),
            "the drop-the-block escape must be withheld — it would scope the query to one \
             source and exclude the others: {msg}"
        );
    }

    /// A `fromNamed`-only dataset arrives with an empty default set — the shape
    /// #1631 settled on when it stopped injecting the ledger as a default graph.
    /// Returning `Ok` here is correct, not a gap: SPARQL §13.2 gives such a query
    /// an empty default graph, so its top-level patterns are *supposed* to match
    /// nothing. That empty result is the specified answer, and refusing it would
    /// reject a conformant query — unlike the silent-empty this guard exists to
    /// catch, which is an unroutable pattern over a source that does hold data.
    ///
    /// #1631 reached the same conclusion from the other side: rather than refuse
    /// this shape it *warns* on it ("`fromNamed` without `from` leaves the
    /// default graph empty"). Refusing here would have overridden that warning
    /// with a 400 on a conformant query.
    ///
    /// Asserted where the semantics are actually decided — the dataset spec
    /// parsed from a real `fromNamed`-only body — rather than assuming the
    /// dataset shape it produces.
    #[test]
    fn a_named_only_body_leaves_the_default_graph_empty() {
        let body = serde_json::json!({
            "fromNamed": [GS_ID],
            "select": ["?o"],
            "where": [
                {"@id": N1, EDGE_PRED: "?o"},
                ["graph", GS_ID, {"@id": "?a", EDGE_PRED: "?c"}]
            ]
        });
        let (spec, _) = crate::dataset::DatasetSpec::from_query_json(&body)
            .expect("a fromNamed-only body parses");
        assert!(
            spec.default_graphs.is_empty(),
            "fromNamed without from leaves the default graph empty (SPARQL 1.1 §13.2)"
        );
        assert_eq!(
            spec.named_graphs.len(),
            1,
            "the source is a named graph only"
        );

        let dataset =
            crate::view::DataSetDb::new().with_named(GS_ID, graph_source_view_named(GS_ID));
        assert!(dataset.default.is_empty(), "which is this dataset shape");

        super::guard_dataset_graph_source_patterns(
            &dataset,
            &stranded_query(),
            super::QuerySyntax::JsonLd,
        )
        .expect("an empty default graph makes an empty result the spec answer, not a defect");
    }

    /// The same combination driven end-to-end through the real connection-query
    /// path against a registered graph source: body → dataset spec → dataset →
    /// guard → execution. The `where` clause deliberately mixes a stranded
    /// top-level pattern with a `["graph", …]` block, the shape that suppresses
    /// the auto-wrap and reaches the guard, so an accidental refusal would
    /// surface here as an error rather than as an empty result.
    ///
    /// Only a mapped source is a dataset member (an index source is refused as
    /// one), so this needs the iceberg reader. Its catalog does not exist:
    /// registration's table check is non-fatal, and the `graph` block asks for
    /// a predicate the mapping does not map, so nothing is scanned.
    #[cfg(feature = "iceberg")]
    #[tokio::test]
    async fn a_named_only_graph_source_query_is_answered_not_refused() {
        let fluree = FlureeBuilder::memory().build_memory();
        let mapping = r#"
            @prefix rr: <http://www.w3.org/ns/r2rml#> .
            <http://example.org/ns/mapping#Edge> a rr:TriplesMap ;
                rr:logicalTable [ rr:tableName "ns.edge" ] ;
                rr:subjectMap [ rr:template "http://example.org/ns/{src}" ] ;
                rr:predicateObjectMap [
                    rr:predicate <http://example.org/ns/edge> ;
                    rr:objectMap [ rr:column "dst" ]
                ] .
        "#;
        let gs = fluree
            .create_r2rml_graph_source(
                crate::R2rmlCreateConfig::new(
                    "gsguard-mapped",
                    "https://example.invalid",
                    "ns.edge",
                    mapping,
                )
                .with_mapping_media_type("text/turtle"),
            )
            .await
            .expect("register the mapped graph source");

        let body = serde_json::json!({
            "@context": {"ex": "http://example.org/ns/"},
            "fromNamed": [gs.graph_source_id],
            "select": ["?title"],
            "where": [
                {"@id": "?s", "ex:title": "?title"},
                ["graph", gs.graph_source_id, {"@id": "?x", "ex:title": "?t"}]
            ]
        });
        let result = fluree.query_connection(&body).await;
        assert!(
            result.is_ok(),
            "a fromNamed-only query must be answered (empty, per §13.2), not refused: {:?}",
            result.err()
        );
    }

    /// The complement: a native member in the default set means top-level
    /// patterns have a real index to read, so nothing is refused.
    #[test]
    fn a_dataset_with_a_native_member_is_not_refused() {
        let mut native = graph_source_view();
        native.graph_source_id = None;
        let dataset = crate::view::DataSetDb::new()
            .with_default(graph_source_view_named("warehouse-a:main"))
            .with_default(native);

        super::guard_dataset_graph_source_patterns(
            &dataset,
            &stranded_query(),
            super::QuerySyntax::Sparql,
        )
        .expect("a native default graph can answer top-level patterns");
    }

    /// The guard is gated on the view being a graph source. A native ledger has
    /// a real index, so its property paths must keep executing — including on
    /// the plain `query` path, which shares the check.
    #[tokio::test]
    async fn a_native_ledger_still_evaluates_property_paths() {
        let fluree = FlureeBuilder::memory().build_memory();
        let ledger = fluree.create_ledger("pathdb").await.unwrap();
        let txn = serde_json::json!({
            "insert": [
                {"@id": "http://example.org/n1", "http://example.org/edge": {"@id": "http://example.org/n2"}},
                {"@id": "http://example.org/n2", "http://example.org/edge": {"@id": "http://example.org/n3"}}
            ]
        });
        let _ledger = fluree.update(ledger, &txn).await.unwrap().ledger;

        let db = fluree.db("pathdb:main").await.unwrap();
        let result = fluree
            .query(
                &db,
                "SELECT ?o WHERE { <http://example.org/n1> <http://example.org/edge>+ ?o }",
            )
            .await
            .expect("a native ledger must still evaluate `edge+`");
        let rows: usize = result.batches.iter().map(fluree_db_query::Batch::len).sum();
        assert_eq!(rows, 2, "`edge+` from n1 reaches n2 and n3");
    }
}

/// Whether a reasoning index may answer a datalog program over a default graph
/// of this shape. A query whose default graph the rules would not read whole
/// (several graphs merged, or several named graphs and no default graph) runs
/// its reasoning in the query instead, where a non-empty rule set is refused
/// ([`refuse_unreadable_inputs`](fluree_db_query::datalog_rules::refuse_unreadable_inputs)).
/// Served from an index, the same query would answer over one graph's rules
/// while it was refused whenever the index was not ready.
fn rules_answered_by_an_index(shape: DefaultGraphShape) -> bool {
    shape.rules_read_it_whole()
}

/// A reasoning index answering a query in place of query-time reasoning: what
/// to run the query against (the generation's view, or a dataset over it)
/// and the reasoning outcome a tracked answer reports for it.
pub(crate) struct IndexAnswer<T> {
    pub(crate) view: T,
    pub(crate) reasoning: fluree_db_core::ReasoningTally,
}

impl<T> IndexAnswer<T> {
    /// Report the index in `tracker`'s reasoning slot, when it tracks, and
    /// hand back what to run the query against.
    pub(crate) fn report(self, tracker: Option<&Tracker>) -> T {
        if let Some(tracker) = tracker.filter(|tracker| tracker.is_enabled()) {
            tracker.record_reasoning(self.reasoning);
        }
        self.view
    }
}

/// What a tracked answer reports when a reasoning index answered: the index,
/// the data its generation was computed from (`view`, the generation's
/// view), where the `settled` reasoning's stored rules come from when not
/// the graph it reads, and the rules themselves by name and text digest
/// (`rules`, from [`Fluree::served_rules`]), with the rule set they make up.
/// A caller under a view policy (`restricted`) is shown what a query-time
/// run shows it.
fn served_tally(
    view: &GraphDb,
    settled: &fluree_db_query::ir::ReasoningConfig,
    restricted: bool,
    rules: Option<Vec<(String, String)>>,
    tally: fluree_db_core::ReasoningIndexTally,
) -> fluree_db_core::ReasoningTally {
    let reasoning = fluree_db_core::ReasoningTally {
        capped: false,
        capped_reason: None,
        derived_facts: Some(0),
        iterations: Some(0),
        duration_ms: 0,
        capped_rules: Vec::new(),
        pending_rules: Vec::new(),
        evaluation_time: None,
        rules_fired: Default::default(),
        rule_set: rules
            .as_deref()
            .map(fluree_db_query::datalog_rules::rule_set_digest),
        rules: rules
            .unwrap_or_default()
            .into_iter()
            .map(|(id, hash)| fluree_db_core::RuleTally { id, hash })
            .collect(),
        rules_source: fluree_db_query::execute::rules_source_tally(settled, view.as_graph_db_ref()),
        data: Some(fluree_db_core::ReasoningDataTally {
            ledger: view.snapshot.ledger_id.to_string(),
            t: tally.basis_t,
            commit_id: Some(tally.basis_commit.clone()),
        }),
        index: Some(Box::new(tally)),
    };
    if restricted {
        reasoning.for_restricted_view()
    } else {
        reasoning
    }
}
