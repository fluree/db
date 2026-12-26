//! Unified query execution runner: shared pipeline behind every `execute*`
//! entry point. Tracing and error handling go through here so all paths
//! behave the same.

use crate::binding::Batch;
use crate::context::{ExecutionContext, FulltextProviders};
use crate::dataset::{DataSet, MemberKind};
use crate::error::{QueryError, Result};
use crate::ir::triple::{Ref, Term, TriplePattern};
use crate::ir::Pattern;
use crate::ir::Query;
use crate::ir::ReasoningConfig;
use crate::operator::BoxedOperator;
use crate::reasoning::ReasoningOverlay;
use crate::rewrite_owl_ql::Ontology;
use crate::schema_bundle::SchemaBundleOverlay;
use crate::stats_cache::cached_stats_view_for_db;
use crate::var_registry::VarRegistry;
use fluree_db_binary_index::wasm_compat::SpatialIndexProvider;
use fluree_db_binary_index::BinaryIndexStore;
use fluree_db_core::clock::Instant;
use fluree_db_core::dict_novelty::DictNovelty;
use fluree_db_core::{GraphDbRef, GraphId, LedgerSnapshot, QueryCancellation, Tracker};
use fluree_db_reasoner::DerivedFactsOverlay;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::Instrument;

use super::operator_tree::build_operator_tree;
use super::reasoning_prep::compute_derived_facts;
use super::rewrite_glue::rewrite_query_patterns;

/// Remove exact duplicate triple patterns inside conjunctive blocks.
///
/// Some benchmark query generators (notably BSBM) occasionally emit redundant
/// triples like:
/// `?s bsbm:productFeature ex:Feature214 .`
/// repeated twice in the same UNION branch. This does not change semantics but
/// can amplify intermediate results and force extra join/distinct work.
///
/// We keep first occurrence order and only dedup `Pattern::Triple` nodes.
fn dedup_exact_triples(patterns: Vec<Pattern>) -> Vec<Pattern> {
    fn dedup_list(list: Vec<Pattern>) -> Vec<Pattern> {
        let mut out: Vec<Pattern> = Vec::with_capacity(list.len());
        let mut seen_triples: Vec<TriplePattern> = Vec::new();

        for p in list {
            match p {
                Pattern::Triple(tp) => {
                    if seen_triples.iter().any(|t| t == &tp) {
                        continue;
                    }
                    seen_triples.push(tp.clone());
                    out.push(Pattern::Triple(tp));
                }
                other => out.push(other.map_subpatterns(&mut dedup_list)),
            }
        }
        out
    }

    dedup_list(patterns)
}

/// A parsed query bundled with the reasoning configuration that should
/// govern its execution.
///
/// `reasoning` defaults to whatever `Query.reasoning` carried after lowering,
/// but the API surface (e.g. `view::query::execute`) may override it before
/// dispatch — for example to force-disable datalog or to attach a
/// pre-resolved schema bundle.
#[derive(Debug)]
pub struct ExecutableQuery {
    /// The parsed query (carries its own embedded reasoning config).
    pub query: Query,
    /// Reasoning configuration applied at execution time.
    /// May override `query.reasoning`.
    pub reasoning: ReasoningConfig,
    /// The policy of each graph the query can read in its view's ledger,
    /// where the ledger governs some apart from the view's own
    /// ([`ExecutionContext::graph_policies`]). Settled with the query's other
    /// config defaults, before it is planned.
    pub graph_policies: Option<Arc<crate::policy::GraphPolicies>>,
}

impl ExecutableQuery {
    /// Create a new executable query with an explicit reasoning override.
    pub fn new(query: Query, reasoning: ReasoningConfig) -> Self {
        Self {
            query,
            reasoning,
            graph_policies: None,
        }
    }

    /// Create an executable query using the reasoning config embedded in `Query`.
    pub fn simple(query: Query) -> Self {
        let reasoning = query.reasoning.clone();
        Self {
            query,
            reasoning,
            graph_policies: None,
        }
    }

    /// True if any expression in this query calls `fulltext(...)`.
    ///
    /// The query-context setup code checks this before allocating the
    /// per-graph fulltext arena map and resolving the English `lang_id`,
    /// skipping that work for queries that don't use full-text scoring.
    ///
    /// Covers WHERE patterns plus the expression positions outside them:
    /// ORDER BY expression binds, post-aggregation binds, and HAVING.
    /// (Aggregate inputs are variables only — expression arguments lower
    /// to synthetic binds inside `patterns` first.)
    pub fn uses_fulltext(&self) -> bool {
        let target = crate::ir::Function::Fulltext;
        self.query
            .patterns
            .iter()
            .any(|p| p.contains_function(&target))
            || self
                .query
                .order_binds
                .iter()
                .any(|(_, expr)| expr.contains_function(&target))
            || self.query.grouping.as_ref().is_some_and(|g| {
                g.binds().any(|(_, e)| e.contains_function(&target))
                    || g.having().is_some_and(|h| h.contains_function(&target))
            })
    }
}

/// Prepared execution environment
///
/// Contains all the pre-computed state needed to execute a query:
/// - Derived facts overlay (if any)
/// - Rewritten patterns
/// - Operator tree
///
/// Output of the prepare phase: the operator tree plus any state that has
/// to outlive `prepare_execution` and accompany the operator into runtime
/// (e.g. the derived-facts overlay backing reasoning).
pub struct PreparedExecution {
    /// The operator tree to execute
    pub operator: BoxedOperator,
    /// Derived facts overlay (kept alive during execution)
    pub derived_overlay: Option<Arc<DerivedFactsOverlay>>,
    /// OWL2-RL materialization diagnostics (when OWL2-RL ran). Recorded into
    /// the request tracker by [`execute_prepared`] so a capped (incomplete)
    /// closure surfaces in response metadata.
    pub reasoning_diagnostics: Option<fluree_db_reasoner::ReasoningDiagnostics>,
    /// The reasoning memory budget `derived_overlay` was materialized under.
    pub reasoning_memory_limit: usize,
    /// Whether any reasoning/entailment mode was enabled for this query.
    ///
    /// Threaded onto the [`ExecutionContext`] in `execute_prepared_into` and
    /// read by the R2RML rewriter to refuse an exact-class wildcard fusion that
    /// could drop a subclass-entailed subject.
    pub reasoning_active: bool,
    /// Where this request's stored datalog rules were read from, when not the
    /// graph it reads (see [`fluree_db_core::ReasoningTally::rules_source`]).
    /// Per request rather than in `reasoning_diagnostics`: those are cached by
    /// rule content, which two sources can share.
    pub rules_source: Option<fluree_db_core::RulesSourceTally>,
    /// The commit that produced the queried `t`, for the tally's
    /// [`data`](fluree_db_core::ReasoningTally::data) block. Preparation
    /// leaves it unset: commits are the host's to resolve, and a host that
    /// reports the tally sets it between preparing and executing, only when
    /// a materialization ran.
    pub data_commit_id: Option<String>,
    /// A non-root view policy governs the request
    /// ([`ReasoningConfig::under_view_policy`](crate::ir::ReasoningConfig::under_view_policy)):
    /// the tally leaves out what names the rules that ran
    /// ([`fluree_db_core::ReasoningTally::for_restricted_view`]).
    pub under_view_policy: bool,
}

/// The request a query is prepared for. Preparing a query that reasons
/// materializes derived facts; with these, that work is charged to the
/// request's fuel and stops when the request is cancelled.
#[derive(Clone, Copy, Default)]
pub struct QueryRequest<'a> {
    pub tracker: Option<&'a Tracker>,
    pub cancellation: Option<&'a QueryCancellation>,
}

impl QueryRequest<'_> {
    /// Why the request was cancelled, if it was.
    pub fn cancelled(&self) -> Option<fluree_db_core::QueryCancellationReason> {
        self.cancellation.and_then(QueryCancellation::reason)
    }
}

/// Inputs that the preparation phase needs to know up front.
///
/// Lives here rather than as loose parameters so that future planner inputs
/// (additional [`PlanningContext`] fields, alternate stats sources, etc.)
/// don't keep extending the prepare-call signature.
#[derive(Clone, Copy, Default)]
pub struct PrepareConfig<'a> {
    /// Optional shared binary index store used by the planner stats cache
    /// and by mode-aware scan construction.
    pub binary_store: Option<&'a Arc<BinaryIndexStore>>,
    /// Planning-time decisions captured before prepare runs.
    pub planning: crate::temporal_mode::PlanningContext,
    /// Whether execution will hand operators a binary store. A dataset that
    /// spans several ledgers runs without one, so nothing may be rewritten
    /// into an operator that reads it.
    pub binary_scans: bool,
    /// The request being prepared for (see [`QueryRequest`]).
    pub request: QueryRequest<'a>,
    /// The dataset the query reads, when it names one; `db` is its primary
    /// graph. Read for the lists its graphs hold ([`crate::list_view`]).
    pub dataset: Option<&'a DataSet<'a>>,
    /// The reader execution resolves graph sources through, when it has one.
    /// Preparing reads no data through it. It asks which of the graph sources
    /// a query names answer only by lookup ([`crate::lookup::tag_query`]), and
    /// datalog reasoning asks it, when it refuses a rule body that names a
    /// graph its rules cannot read, whether the name is a graph source.
    pub graph_sources: Option<&'a dyn crate::r2rml::R2rmlProvider>,
    /// What `db` reads, for a query that names no dataset.
    pub target: crate::dataset::MemberKind,
    /// The policies a query on a view of one ledger reads under.
    pub view: crate::lookup::ViewReads<'a>,
}

impl<'a> PrepareConfig<'a> {
    /// Construct a config for current-state queries with the given binary store.
    ///
    /// Canonical root for the planner-mode invariant: any production caller
    /// that knows it wants current-state semantics goes through here. Calling
    /// `PlanningContext::current()` directly outside of true roots is the
    /// drift hazard the planner-mode refactor was designed to eliminate.
    pub fn current(binary_store: Option<&'a Arc<BinaryIndexStore>>) -> Self {
        Self {
            binary_store,
            planning: crate::temporal_mode::PlanningContext::current(),
            binary_scans: true,
            request: QueryRequest::default(),
            dataset: None,
            graph_sources: None,
            target: crate::dataset::MemberKind::Unclassified,
            view: crate::lookup::ViewReads::default(),
        }
    }

    /// Current-state config that vouches whether semantic stats-based rewrites
    /// (e.g. redundant-`rdf:type` elision) are sound for this execution. Pass
    /// `true` only from a single-ledger, root-policy path; see
    /// [`crate::temporal_mode::PlanningContext::allow_semantic_elision`]. Dataset
    /// and non-root-policy callers must use [`Self::current`] (vouch = false).
    pub fn current_with_semantic_elision(
        binary_store: Option<&'a Arc<BinaryIndexStore>>,
        allow: bool,
    ) -> Self {
        Self {
            binary_store,
            planning: crate::temporal_mode::PlanningContext::current().with_semantic_elision(allow),
            binary_scans: true,
            request: QueryRequest::default(),
            dataset: None,
            graph_sources: None,
            target: crate::dataset::MemberKind::Unclassified,
            view: crate::lookup::ViewReads::default(),
        }
    }

    /// Construct a config for history-range queries with the given binary store.
    ///
    /// Canonical root for history-range planning. Detection happens at the
    /// dataset/view layer (`view::dataset_query::query_dataset` consults
    /// `dataset.history_time_range()` before prepare runs) — never inside
    /// the planner or operator construction.
    pub fn history(binary_store: Option<&'a Arc<BinaryIndexStore>>) -> Self {
        Self {
            binary_store,
            planning: crate::temporal_mode::PlanningContext::history(),
            binary_scans: true,
            request: QueryRequest::default(),
            dataset: None,
            graph_sources: None,
            target: crate::dataset::MemberKind::Unclassified,
            view: crate::lookup::ViewReads::default(),
        }
    }

    /// Prepare for a query reading `dataset` (see [`Self::dataset`]).
    pub fn with_dataset(mut self, dataset: &'a DataSet<'a>) -> Self {
        self.dataset = Some(dataset);
        self
    }

    /// Execution resolves graph sources through `provider` (see
    /// [`Self::graph_sources`]).
    pub fn with_graph_sources(mut self, provider: &'a dyn crate::r2rml::R2rmlProvider) -> Self {
        self.graph_sources = Some(provider);
        self
    }

    /// The query reads `db`, a graph of this kind (see [`Self::target`]).
    pub fn with_target(mut self, target: crate::dataset::MemberKind) -> Self {
        self.target = target;
        self
    }

    /// The query reads `db` under these policies (see [`Self::view`]).
    pub fn with_view(mut self, view: crate::lookup::ViewReads<'a>) -> Self {
        self.view = view;
        self
    }

    /// Execution will give operators no binary store (see
    /// [`Self::binary_scans`]).
    pub fn without_binary_scans(mut self) -> Self {
        self.binary_scans = false;
        self
    }

    /// Prepare for a request with this tracker and cancellation handle.
    pub fn for_request(
        mut self,
        tracker: Option<&'a Tracker>,
        cancellation: Option<&'a QueryCancellation>,
    ) -> Self {
        self.request = QueryRequest {
            tracker,
            cancellation,
        };
        self
    }
}

/// Prepare query execution with an overlay
///
/// This performs all the common preparation steps:
/// 1. Compute schema hierarchy from overlay
/// 2. Determine effective reasoning modes
/// 3. Compute derived facts (OWL2-RL / datalog)
/// 4. Build ontology for OWL2-QL (if enabled)
/// 5. Rewrite patterns for reasoning
/// 6. Build operator tree
///
/// The result can then be executed with any ExecutionContext.
pub async fn prepare_execution(
    db: GraphDbRef<'_>,
    query: &ExecutableQuery,
) -> Result<PreparedExecution> {
    prepare_execution_with_config(db, query, &PrepareConfig::default()).await
}

/// Back-compat wrapper. Prefer [`prepare_execution_with_config`] for new code.
pub async fn prepare_execution_with_binary_store(
    db: GraphDbRef<'_>,
    query: &ExecutableQuery,
    binary_store: Option<&Arc<BinaryIndexStore>>,
) -> Result<PreparedExecution> {
    prepare_execution_with_config(db, query, &PrepareConfig::current(binary_store)).await
}

/// Prepare execution given an explicit [`PrepareConfig`].
///
/// This is the canonical entry point: callers compute the planning context
/// (in particular [`crate::temporal_mode::TemporalMode`]) before invoking
/// prepare, so the operator tree can be built mode-aware in subsequent
/// phases of the planner-mode refactor.
pub async fn prepare_execution_with_config(
    db: GraphDbRef<'_>,
    query: &ExecutableQuery,
    config: &PrepareConfig<'_>,
) -> Result<PreparedExecution> {
    let binary_store = config.binary_store;
    let planning = config.planning;
    let binary_scans = config.binary_scans;
    let span = tracing::debug_span!(
        "query_prepare",
        db_t = db.snapshot.t,
        to_t = db.t,
        pattern_count = query.query.patterns.len()
    );
    // Use an async block with .instrument() so the span is NOT held
    // across .await via a thread-local guard (which would cause cross-request
    // trace contamination in tokio's multi-threaded runtime).
    async move {
        let prepare_start = Instant::now();
        tracing::debug!("preparing query execution");

        // ---- reasoning_prep: schema hierarchy, reasoning modes, derived facts, ontology ----
        let reasoning_span = tracing::debug_span!("reasoning_prep");
        // If the upstream API layer pre-resolved an `f:schemaSource` + `owl:imports`
        // closure into `query.reasoning.schema_bundle`, project it as an overlay now.
        // This makes schema-whitelisted flakes from every source graph visible at
        // `g_id=0`, which is what RDFS/OWL extraction code scans.
        let schema_overlay_binding: Option<SchemaBundleOverlay<'_>> = query
            .reasoning
            .schema_bundle
            .as_ref()
            .filter(|b| !b.is_empty())
            .map(|bundle| SchemaBundleOverlay::new(db.overlay, bundle.clone()));
        let effective_overlay: &dyn fluree_db_core::OverlayProvider = schema_overlay_binding
            .as_ref()
            .map(|o| o as &dyn fluree_db_core::OverlayProvider)
            .unwrap_or(db.overlay);
        let (hierarchy, reasoning, derived_outcome, ontology) = async {
            // Reasoning is opt-in: a query (or view/ledger-config default) must
            // explicitly request a mode. Without one, skip reasoning prep
            // entirely — including the schema-hierarchy range scans, which are
            // pure overhead for plain-semantics queries.
            let reasoning = query.reasoning.modes.clone();
            if !reasoning.has_any_enabled() {
                return Ok::<_, crate::error::QueryError>((
                    None,
                    reasoning,
                    super::reasoning_prep::DerivedFactsOutcome::default(),
                    None,
                ));
            }

            // Step 1: Compute schema hierarchy from overlay
            let hierarchy = fluree_db_core::compute_schema_hierarchy_with_overlay(
                db.snapshot,
                effective_overlay,
                db.t,
            )
            .await?;

            tracing::debug!(
                rdfs = reasoning.rdfs,
                owl2ql = reasoning.owl2ql,
                owl2rl = reasoning.owl2rl,
                datalog = reasoning.datalog,
                hierarchy_available = hierarchy.is_some(),
                "reasoning enabled"
            );

            // Step 3: Compute derived facts from OWL2-RL and/or datalog rules
            //
            // Note: `compute_derived_facts` reads the query graph (`db.g_id`)
            // for instance data but uses `effective_overlay` so that OWL2-RL
            // axioms (e.g. `?p a owl:TransitiveProperty`) from the import
            // closure are visible when scanning g_id=0, and base-overlay
            // novelty remains visible for other graphs.
            //
            // Boxed: rule bodies run through this runner, so inlined, a
            // query's future would hold a second query's.
            let derived_outcome = Box::pin(compute_derived_facts(
                GraphDbRef::new(db.snapshot, db.g_id, effective_overlay, db.t),
                &query.reasoning,
                binary_store,
                config.request,
                crate::datalog_rules::RuleInputScope {
                    default_graph: planning.default_graph,
                    graph_sources: config.graph_sources,
                },
            ))
            .await?;
            // `exact` asks for the complete answer: a capped closure is an
            // error, not a result.
            if reasoning.freshness == crate::ir::ReasoningFreshness::Exact {
                if let Some(reason) = &derived_outcome.failed {
                    return Err(crate::error::QueryError::Internal(format!(
                        "{reason}, and the query asked for an exact answer \
                         (reasoningFreshness \"exact\")"
                    )));
                }
                if let Some(diag) = derived_outcome.diagnostics.as_ref().filter(|d| d.capped) {
                    return Err(crate::error::QueryError::ResourceLimit(format!(
                        "reasoning was capped ({}) and the query asked for an exact answer \
                         (reasoningFreshness \"exact\"); raise the reasoning budget, or \
                         register the program as a reasoning index",
                        diag.capped_reason.as_deref().unwrap_or("budget")
                    )));
                }
            }

            // Under a view policy, a partial closure is refused rather than
            // answered from: a class or `f:query` policy reads derived facts,
            // so a rule the budget stopped may be one that hides data. A
            // cached closure is judged the same way.
            if query.reasoning.under_view_policy {
                // Reasoning went on without an OWL 2 RL pass that failed: its
                // closure is partial too.
                if let Some(reason) = &derived_outcome.failed {
                    return Err(crate::error::QueryError::Internal(format!(
                        "{reason}, and under a view policy a query is not answered from \
                         incomplete reasoning: a policy can depend on what it would have \
                         derived"
                    )));
                }
                if let Some(diag) = derived_outcome.diagnostics.as_ref().filter(|d| d.capped) {
                    return Err(crate::error::QueryError::ResourceLimit(format!(
                        "the reasoning budget ({}) ran out before reasoning was complete, and \
                         under a view policy a query is not answered from incomplete reasoning: \
                         a policy can depend on what the rules that did not finish derive. Ask \
                         an administrator to raise the ledger's budget \
                         (f:reasoningMaxFacts / f:reasoningMaxSeconds / f:reasoningMaxMemoryMb), \
                         or query without a policy",
                        diag.capped_reason.as_deref().unwrap_or("a limit")
                    )));
                }
            }

            // Step 4: Build ontology for OWL2-QL mode (if enabled)
            let reasoning_overlay_for_ontology: Option<ReasoningOverlay<'_>> = derived_outcome
                .overlay
                .as_ref()
                .map(|derived| ReasoningOverlay::new(effective_overlay, derived.clone()));

            let effective_overlay_for_ontology: &dyn fluree_db_core::OverlayProvider =
                reasoning_overlay_for_ontology
                    .as_ref()
                    .map(|o| o as &dyn fluree_db_core::OverlayProvider)
                    .unwrap_or(effective_overlay);

            let ontology = if reasoning.owl2ql {
                tracing::debug!("building OWL2-QL ontology");
                let ontology_db = fluree_db_core::GraphDbRef::new(
                    db.snapshot,
                    db.g_id,
                    effective_overlay_for_ontology,
                    db.t,
                );
                Some(Ontology::from_db_with_overlay(ontology_db).await?)
            } else {
                None
            };

            Ok::<_, crate::error::QueryError>((hierarchy, reasoning, derived_outcome, ontology))
        }
        .instrument(reasoning_span)
        .await?;

        // ---- pattern_rewrite: encode IRIs and apply reasoning rewrites ----
        //
        // OWL2-QL rewriting (and current RDFS expansion) require SIDs for ontology/hierarchy lookup.
        // Lowering may produce `Term::Iri` to support cross-ledger joins; for single-ledger execution
        // we can safely encode IRIs to SIDs here.
        fn encode_ref(snapshot: &LedgerSnapshot, r: &Ref) -> Ref {
            match r {
                Ref::Iri(iri) => match snapshot.encode_iri(iri) {
                    Some(sid) => Ref::Sid(sid),
                    None => r.clone(),
                },
                other => other.clone(),
            }
        }

        fn encode_term(snapshot: &LedgerSnapshot, t: &Term) -> Term {
            match t {
                Term::Iri(iri) => snapshot
                    .encode_iri(iri)
                    .map(Term::Sid)
                    .unwrap_or_else(|| t.clone()),
                _ => t.clone(),
            }
        }

        fn encode_patterns_for_reasoning(
            snapshot: &LedgerSnapshot,
            patterns: &[Pattern],
        ) -> Vec<Pattern> {
            patterns
                .iter()
                .map(|p| match p {
                    Pattern::Triple(tp) => Pattern::Triple(TriplePattern {
                        s: encode_ref(snapshot, &tp.s),
                        p: encode_ref(snapshot, &tp.p),
                        o: encode_term(snapshot, &tp.o),
                        dtc: tp.dtc.clone(),
                    }),
                    // Don't encode IRIs across remote-endpoint or
                    // independently-scoped boundaries: a Service block targets
                    // a different endpoint with potentially different IRI→SID
                    // mappings, and a Subquery is its own scope.
                    Pattern::Service(_) | Pattern::Subquery(_) => p.clone(),
                    other => other
                        .clone()
                        .map_subpatterns(&mut |xs| encode_patterns_for_reasoning(snapshot, &xs)),
                })
                .collect()
        }

        // Annotation edges become links at planning, which encodes no IRIs;
        // encoding theirs here lets a constant edge narrow the link scan.
        fn encode_annotation_edges(
            snapshot: &LedgerSnapshot,
            patterns: &[Pattern],
        ) -> Vec<Pattern> {
            patterns
                .iter()
                .map(|p| match p {
                    Pattern::EdgeAnnotation {
                        edge,
                        annotation,
                        body,
                        term,
                    } => Pattern::EdgeAnnotation {
                        edge: TriplePattern {
                            s: encode_ref(snapshot, &edge.s),
                            p: encode_ref(snapshot, &edge.p),
                            o: encode_term(snapshot, &edge.o),
                            dtc: edge.dtc.clone(),
                        },
                        annotation: encode_ref(snapshot, annotation),
                        body: encode_annotation_edges(snapshot, body),
                        term: *term,
                    },
                    Pattern::Service(_) => p.clone(),
                    other => other
                        .clone()
                        .map_subpatterns(&mut |xs| encode_annotation_edges(snapshot, &xs)),
                })
                .collect()
        }

        let rewritten_query = {
            let _rewrite_span = tracing::debug_span!(
                "pattern_rewrite",
                patterns_before = query.query.patterns.len(),
                patterns_after = tracing::field::Empty,
            )
            .entered();

            let patterns_for_rewrite = if reasoning.rdfs || reasoning.owl2ql {
                encode_patterns_for_reasoning(db.snapshot, &query.query.patterns)
            } else {
                query.query.patterns.clone()
            };
            let patterns_for_rewrite =
                if super::where_plan::pattern_tree_has_edge_annotation(&patterns_for_rewrite) {
                    encode_annotation_edges(db.snapshot, &patterns_for_rewrite)
                } else {
                    patterns_for_rewrite
                };
            let (rewritten_patterns, _diag) = rewrite_query_patterns(
                &patterns_for_rewrite,
                hierarchy.clone(),
                &reasoning,
                ontology.as_ref(),
            );

            // Step 5b: Rewrite geof:distance patterns → Pattern::GeoSearch
            //
            // Detects Triple(?s, pred, ?loc) + Bind(?dist = geof:distance(?loc, WKT)) + Filter(?dist < r)
            // and collapses them into a single Pattern::GeoSearch for index acceleration.
            // This runs for both SPARQL and JSON-LD queries — same patterns, same rewrite.
            // The GeoSearch operator reads one graph's binary index and has no
            // fallback, so the patterns stay as written, evaluated as such,
            // unless the scope reads exactly one graph through a binary index
            // the operators will get (`planning.reads_one_graph_index`: one
            // graph, a dataset that does not span ledgers, and a store with
            // binary scans on; the definition the operator's refusal,
            // `ExecutionContext::has_binary_store`, shares) and that index
            // covers `to_t` (not a ledger yet to be indexed, nor a time before
            // the index's base). The operator reads the store its execution
            // context takes from the snapshot, which a caller need not have
            // passed in here.
            let geo_store = binary_store
                .cloned()
                .or_else(|| crate::context::ExecutionContext::extract_binary_store(db.snapshot));
            let geo_index_covers = planning
                .reads_one_graph_index(binary_scans && geo_store.is_some())
                && geo_store.is_some_and(|store| db.t >= store.base_t());
            // A `GRAPH` block over a dataset member reads that member's index
            // at its `t`, so every member it can name must be covered too.
            let member_covered = |graph: &crate::dataset::GraphRef<'_>| {
                crate::context::ExecutionContext::extract_binary_store(graph.snapshot)
                    .is_some_and(|store| graph.to_t >= store.base_t())
            };
            let geo_index_covers = |scope: Option<&crate::ir::GraphName>| {
                geo_index_covers
                    && match (scope, config.dataset) {
                        (Some(crate::ir::GraphName::Iri(iri)), Some(dataset)) => {
                            dataset.named_graph(iri).is_none_or(member_covered)
                        }
                        (Some(crate::ir::GraphName::Var(_)), Some(dataset)) => dataset
                            .named_graphs_iter()
                            .chain(dataset.named_graph_aliases_iter())
                            .all(|(_, graph)| member_covered(graph)),
                        _ => true,
                    }
            };
            let rewritten_patterns = crate::geo_rewrite::rewrite_geo_patterns_if_indexed(
                rewritten_patterns,
                &|iri: &str| db.snapshot.encode_iri(iri),
                &geo_index_covers,
            );

            // SPARQL's view of RDF lists (`crate::list_view`), for a ledger
            // that may hold list members: the whole query in it, or only its
            // `p/rdf:rest*/rdf:first` walks. History reads keep the stored rows.
            let whole_view = query.query.rdf_list_view;
            if whole_view && planning.is_history() {
                return Err(QueryError::UnsupportedFeature(
                    "reading lists as RDF cells reads the lists of one point in time; a history query \
                     (a from–to range) reads their stored members"
                        .to_string(),
                ));
            }
            let walks = !whole_view && crate::list_view::query_has_list_walk(&query.query);
            let list_view = if whole_view || walks {
                crate::list_view::view_for_dataset(
                    db.snapshot,
                    db.overlay,
                    binary_store,
                    config.dataset,
                )?
            } else {
                None
            };
            // A walk reaches a compact list's members through its cells, which
            // a history range has none of. A walk over lists stored as triples
            // (no view) reads them as any path does.
            if list_view.is_some() && planning.is_history() {
                return Err(QueryError::UnsupportedFeature(
                    "p/rdf:rest*/rdf:first reads the lists of one point in time; a \
                     history query (a from–to range) reads a list's members as values \
                     of p"
                        .to_string(),
                ));
            }
            let encode = |iri: &str| db.snapshot.encode_iri(iri);
            let rewritten_patterns = match &list_view {
                Some(view) if whole_view => {
                    crate::list_view::rewrite_patterns(rewritten_patterns, view, &encode)
                }
                Some(view) => {
                    crate::list_view::rewrite_list_walks(rewritten_patterns, view, &encode)
                }
                None => rewritten_patterns,
            };

            let before_dedup = rewritten_patterns.len();
            let rewritten_patterns = dedup_exact_triples(rewritten_patterns);
            if rewritten_patterns.len() != before_dedup {
                tracing::debug!(
                    before = before_dedup,
                    after = rewritten_patterns.len(),
                    "deduped exact duplicate triples"
                );
            }

            tracing::Span::current().record("patterns_after", rewritten_patterns.len());

            if rewritten_patterns.len() != query.query.patterns.len() {
                tracing::debug!(
                    original_count = query.query.patterns.len(),
                    rewritten_count = rewritten_patterns.len(),
                    "patterns rewritten for reasoning"
                );
            }

            let mut rewritten = query.query.with_patterns(rewritten_patterns);
            if let Some(view) = &list_view {
                // The WHERE is rewritten above; this reaches the `EXISTS` of
                // the grouping and ordering expressions.
                if whole_view {
                    crate::list_view::rewrite_modifiers_of(&mut rewritten, view, &encode);
                } else {
                    crate::list_view::rewrite_list_walks_of_modifiers(
                        &mut rewritten,
                        view,
                        &encode,
                    );
                }
            }
            rewritten
        };
        // Blocks over sources that answer only by lookup, and the refusal of a
        // query that could run one without its subjects. Before planning, so
        // it comes before any request.
        let mut rewritten_query = rewritten_query;
        crate::lookup::tag_query(
            &mut rewritten_query,
            db,
            config.target,
            config.dataset,
            config.view,
            config.graph_sources,
        )
        .await?;

        // ---- plan: build operator tree from rewritten query ----
        // Planning context is computed at the dataset/view layer before
        // `prepare_execution_with_config` runs. The planner branches on
        // `planning.mode` at scan-construction time (phase 3).
        let operator = {
            let _plan_span = tracing::debug_span!(
                "plan",
                pattern_count = rewritten_query.patterns.len(),
                mode = ?planning.mode,
            )
            .entered();

            let stats_view =
                cached_stats_view_for_db(db, binary_store, planning.allow_semantic_elision);
            // A dataset spanning ledgers plans each scope from its own
            // ledgers' statistics (`crate::dataset_stats`); every other query
            // plans from its one ledger's, as before.
            let stats_view = match config.dataset {
                Some(dataset) if planning.spans_ledgers => {
                    crate::dataset_stats::dataset_stats_view(db, stats_view, dataset)
                }
                _ => stats_view,
            };
            build_operator_tree(&rewritten_query, stats_view, &planning)?
        };

        // A CONSTRUCT writes the list entries its template restates
        // (`crate::list_entries`), for a ledger that may hold list members
        // and a template triple whose predicate may hold them.
        let operator = match &rewritten_query.output {
            crate::ir::QueryOutput::Construct(template)
                if template.writes_list_entries()
                    && !rewritten_query.rdf_list_view
                    && !planning.is_history() =>
            {
                match crate::list_view::view_for(db.snapshot, db.overlay, binary_store)? {
                    Some(view) => crate::list_entries::ListEntriesOperator::over(
                        operator,
                        template,
                        view,
                        &|iri| db.snapshot.encode_iri(iri),
                    ),
                    None => operator,
                }
            }
            _ => operator,
        };

        let operator = crate::analyze::instrument_prepared(operator, prepare_start.elapsed());
        Ok(PreparedExecution {
            operator,
            derived_overlay: derived_outcome.overlay,
            reasoning_diagnostics: derived_outcome.diagnostics,
            reasoning_memory_limit: derived_outcome.memory_limit_bytes,
            reasoning_active: reasoning.has_any_enabled(),
            rules_source: super::reasoning_prep::rules_source_tally(&query.reasoning, db),
            data_commit_id: None,
            under_view_policy: query.reasoning.under_view_policy,
        })
    }
    .instrument(span)
    .await
}

/// Destination for the batches an operator tree produces.
///
/// The buffered path collects into a `Vec` ([`VecSink`]); the streaming path
/// formats and flushes each batch as it arrives. Both drive the exact same
/// [`run_operator_into`] loop, so execution behaviour (tracing, cancellation,
/// fuel) can never drift between them.
///
/// `push` is a native async-fn-in-trait returning `impl Future` (not
/// `#[async_trait]`), so the buffered `Vec` path pays no per-batch boxing —
/// the future is monomorphized and inlined.
pub trait BatchSink: Send {
    /// Accept one result batch. Returning `Err` aborts execution — the
    /// streaming sink uses this to stop work when the client disconnects.
    fn push(&mut self, batch: Batch) -> impl std::future::Future<Output = Result<()>> + Send;
}

/// Buffered sink: collects every batch into a `Vec` (the standard,
/// benchmark-critical query path). The per-batch `push` is just the `Vec::push`
/// the loop used to do inline.
struct VecSink {
    batches: Vec<Batch>,
}

impl BatchSink for VecSink {
    async fn push(&mut self, batch: Batch) -> Result<()> {
        self.batches.push(batch);
        Ok(())
    }
}

/// Run an operator tree to completion and collect all result batches.
///
/// This is the buffered entry point used by all non-streaming execution paths.
/// It drives [`run_operator_into`] with a [`VecSink`].
pub async fn run_operator(
    operator: BoxedOperator,
    ctx: &ExecutionContext<'_>,
) -> Result<Vec<Batch>> {
    let mut sink = VecSink {
        batches: Vec::new(),
    };
    run_operator_into(operator, ctx, &mut sink).await?;
    Ok(sink.batches)
}

/// Run an operator tree to completion, feeding each batch to `sink` as it is
/// produced (no full-result buffering at this layer).
///
/// Used by the streaming query path: the sink formats each batch and flushes it
/// to the wire, so rows reach the client incrementally and a long-running query
/// can keep bytes flowing. Blocking operators (ORDER BY/GROUP BY/aggregates)
/// still buffer internally and emit in a burst at the end — the stream simply
/// produces nothing until they finish.
pub async fn run_operator_streaming<S: BatchSink>(
    operator: BoxedOperator,
    ctx: &ExecutionContext<'_>,
    sink: &mut S,
) -> Result<()> {
    run_operator_into(operator, ctx, sink).await
}

/// Shared execution loop behind both [`run_operator`] and
/// [`run_operator_streaming`]. Tracing, cancellation, and the open/next/close
/// lifecycle live here so every path behaves identically.
async fn run_operator_into<S: BatchSink>(
    mut operator: BoxedOperator,
    ctx: &ExecutionContext<'_>,
    sink: &mut S,
) -> Result<()> {
    let op_type = std::any::type_name_of_val(operator.as_ref());
    // Temporal mode is captured at planner-time inside the operator tree, not on
    // ExecutionContext, so it is no longer surfaced as a span field here. The
    // `plan` span (in `prepare_execution_with_config`) records `mode` once at
    // planning time.
    let span = tracing::debug_span!(
        "query_run",
        operator = op_type,
        to_t = ctx.to_t,
        from_t = tracing::field::Empty,
        has_overlay = ctx.overlay.is_some(),
        batch_size = ctx.batch_size,
        open_ms = tracing::field::Empty,
        total_ms = tracing::field::Empty,
        total_batches = tracing::field::Empty,
        total_rows = tracing::field::Empty,
        max_batch_ms = tracing::field::Empty
    );
    // Use an async block with .instrument() so the span is NOT held
    // across .await via a thread-local guard (which would cause cross-request
    // trace contamination in tokio's multi-threaded runtime).
    async move {
        let span = tracing::Span::current();

        span.record("from_t", ctx.from_t);

        ctx.check_cancelled()?;
        let open_start = Instant::now();
        operator
            .open(ctx)
            .instrument(tracing::debug_span!("operator_open"))
            .await?;
        ctx.check_cancelled()?;
        // An operator may key rows into a hash table while it opens.
        ctx.check_key_reads()?;
        span.record(
            "open_ms",
            (open_start.elapsed().as_secs_f64() * 1000.0) as u64,
        );

        let mut batch_count = 0;
        let mut total_rows: usize = 0;
        let mut max_batch_ms: u64 = 0;
        let run_start = Instant::now();
        loop {
            ctx.check_cancelled()?;
            let batch_start = Instant::now();
            let next = operator.next_batch(ctx).await?;
            ctx.check_cancelled()?;
            // Backstop for every operator that keys rows: a batch built
            // after a key comparison failed to read is not returned.
            ctx.check_key_reads()?;
            let batch_ms = (batch_start.elapsed().as_secs_f64() * 1000.0) as u64;
            if batch_ms > max_batch_ms {
                max_batch_ms = batch_ms;
            }
            let Some(batch) = next else { break };
            batch_count += 1;
            total_rows += batch.len();
            tracing::debug!(
                batch_num = batch_count,
                row_count = batch.len(),
                batch_ms,
                "received batch"
            );
            sink.push(batch).await?;
        }

        operator.close();

        // If the operator is blocking, results often arrive in a small number of batches.
        // We record overall totals here; operator-level spans provide the breakdown.
        let total_ms = (run_start.elapsed().as_secs_f64() * 1000.0) as u64;
        span.record("total_ms", total_ms);
        span.record("total_batches", batch_count as u64);
        span.record("total_rows", total_rows as u64);
        span.record("max_batch_ms", max_batch_ms);
        tracing::debug!(
            total_batches = batch_count,
            total_rows,
            "query execution completed"
        );

        Ok(())
    }
    .instrument(span)
    .await
}

/// Execution context configuration
///
/// Specifies the optional components to add to the execution context.
/// This is the unified knob for all query execution paths.
///
/// The default is the spec-compliant query configuration: every component
/// absent and `strict_bind_errors` off (Extend demotes expression errors to
/// unbound). Transactions opt into strict mode via `execute_where_streaming`.
#[derive(Default)]
pub struct ContextConfig<'a, 'b> {
    pub tracker: Option<&'a Tracker>,
    /// Cooperative cancellation handle for execution.
    pub cancellation: Option<QueryCancellation>,
    /// Policy enforcer for async policy evaluation with full f:query support.
    ///
    /// When set, scan operators will use per-leaf batch filtering via `filter_flakes`.
    /// Access the raw PolicyContext via `enforcer.policy()` if needed.
    pub policy_enforcer: Option<Arc<crate::policy::QueryPolicyEnforcer>>,
    /// The graph whose view policy `policy_enforcer` is (see
    /// [`ExecutionContext::policy_source`]).
    pub policy_source: Option<Arc<str>>,
    /// See [`ExecutionContext::graph_policies`].
    pub graph_policies: Option<Arc<crate::policy::GraphPolicies>>,
    pub dataset: Option<&'a DataSet<'a>>,
    pub r2rml: Option<(
        &'b dyn crate::r2rml::R2rmlProvider,
        &'b dyn crate::r2rml::R2rmlTableProvider,
    )>,
    /// BM25 index provider for `Pattern::IndexSearch` (graph source BM25 queries).
    ///
    /// When set, BM25 search operators can load indexes from graph sources.
    pub bm25_provider: Option<&'b dyn crate::bm25::Bm25IndexProvider>,
    /// Vector index provider for `Pattern::VectorSearch` (graph source vector queries).
    ///
    /// When set, vector search operators can load indexes from graph sources.
    pub vector_provider: Option<&'b dyn crate::vector::VectorIndexProvider>,
    /// Optional lower time bound for history/range queries.
    /// Defaults to None (no lower bound).
    pub from_t: Option<i64>,
    /// When true, a demotable expression error (arithmetic/type-mismatch/etc.)
    /// in a BIND / SELECT-projection / ORDER-BY expression aborts the whole
    /// query instead of leaving that variable unbound for the solution.
    ///
    /// Defaults to `false` — SPARQL 1.1 §18.5 `Extend` semantics: an expression
    /// error demotes to an unbound value for that solution and evaluation
    /// continues (fatal infrastructure errors, e.g. dictionary lookup, still
    /// propagate). Transactions opt INTO strict mode (via
    /// `execute_where_streaming`) so a computed WHERE value cannot silently
    /// become unbound before it is written.
    pub strict_bind_errors: bool,
    /// When true, scan operators bypass the variable-predicate filter
    /// for Fluree-system predicates. Surfaced via
    /// `opts.includeSystemFacts: true` on JSON-LD queries.
    pub include_system_facts: bool,
    /// `@vocab` prefix a Cypher query was lowered against (from
    /// `Query::cypher_vocab`); see [`ExecutionContext::cypher_vocab`].
    pub cypher_vocab: Option<Arc<str>>,
    /// What `NOW()` and `TODAY()` return (see
    /// [`ExecutionContext::evaluation_time`]).
    pub evaluation_time: Option<fluree_db_core::temporal::DateTime>,
    /// When true, the injected true-wildcard crawl scan renders R2RML
    /// `RefObjectMap` objects by templating the parent IRI from the child row's
    /// FK columns (no parent-table scan, dangling-FK relaxed). Default `false`;
    /// set only by the graph-source browse-crawl path. See
    /// [`ExecutionContext::trust_fk_refs`].
    pub trust_fk_refs: bool,
    /// Every graph-source scan emits a fixed row order; set by a caller that
    /// slices the answer itself. See [`ExecutionContext::deterministic_scans`].
    pub deterministic_scans: bool,
    /// See [`ExecutionContext::path_pair_limit`].
    pub path_pair_limit: Option<usize>,
    /// Binary columnar index store for `BinaryScanOperator`.
    ///
    /// This is the explicit path — separate from `LedgerSnapshot.range_provider` which
    /// serves the transparent `range_with_overlay()` callers.
    pub binary_store: Option<Arc<BinaryIndexStore>>,
    /// Graph ID for binary index lookups (default 0 = default graph).
    pub binary_g_id: GraphId,
    /// Dictionary novelty layer for binary scan subject/string lookups.
    pub dict_novelty: Option<Arc<DictNovelty>>,
    /// Spatial index providers for S2Search patterns.
    /// Keys are graph-scoped: `"g{g_id}:{predicate_iri}"`.
    pub spatial_providers: Option<&'a HashMap<String, Arc<dyn SpatialIndexProvider>>>,
    /// Fulltext BoW arenas for `fulltext()` BM25 scoring.
    /// Keys are `(g_id, p_id, lang_id)` triples — one arena per language on
    /// each property.
    pub fulltext_providers: Option<&'a FulltextProviders>,
    /// Dict-assigned lang_id for BCP-47 `"en"`, used as the arena-lookup
    /// key for `@fulltext`-datatype values and as the final fallback in
    /// the language-resolution chain for configured full-text properties.
    pub english_lang_id: Option<u16>,
    /// Remote SERVICE executor for `fluree:remote:` endpoints.
    pub remote_service: Option<&'b dyn crate::remote_service::RemoteServiceExecutor>,
    /// What `db` reads when there is no dataset, if the caller knows (see
    /// [`MemberKind`]); dataset members carry their own
    /// [`GraphRef::kind`](crate::dataset::GraphRef::kind).
    pub primary_kind: MemberKind,
}

/// Execute a prepared query with configurable context options
///
/// This is the unified internal execution path that handles all variants.
/// The `config` parameter specifies which optional components to add to the context.
pub async fn execute_prepared<'a>(
    db: GraphDbRef<'a>,
    vars: &VarRegistry,
    prepared: PreparedExecution,
    config: ContextConfig<'a, '_>,
) -> Result<Vec<Batch>> {
    let mut sink = VecSink {
        batches: Vec::new(),
    };
    execute_prepared_into(db, vars, prepared, config, &mut sink).await?;
    Ok(sink.batches)
}

/// Streaming counterpart to [`execute_prepared`]: builds the same execution
/// context, but feeds batches to `sink` as they are produced instead of
/// collecting them. The context wiring is shared via [`execute_prepared_into`]
/// so the streaming and buffered paths can never diverge in setup.
pub async fn execute_prepared_streaming<'a, S: BatchSink>(
    db: GraphDbRef<'a>,
    vars: &VarRegistry,
    prepared: PreparedExecution,
    config: ContextConfig<'a, '_>,
    sink: &mut S,
) -> Result<()> {
    execute_prepared_into(db, vars, prepared, config, sink).await
}

async fn execute_prepared_into<'a, S: BatchSink>(
    db: GraphDbRef<'a>,
    vars: &VarRegistry,
    prepared: PreparedExecution,
    config: ContextConfig<'a, '_>,
    sink: &mut S,
) -> Result<()> {
    // Surface the materialization outcome in request tracking so a capped
    // (incomplete) closure is visible to clients, not just in logs, and so is
    // what ran: the rule set by content, where its stored rules came from, and
    // the data it ran over. An untracked query passes a disabled tracker,
    // which would discard the tally: skip building it (a copy of every
    // rule's name and hash).
    let tracker = config.tracker.filter(|tracker| tracker.is_enabled());
    if let (Some(diag), Some(tracker)) = (&prepared.reasoning_diagnostics, tracker) {
        // A caller under a non-root view policy (the request's, as settled
        // upstream, or the enforcer this execution runs under) is shown what
        // does not name the administrator's rules.
        let restricted = prepared.under_view_policy
            || config
                .policy_enforcer
                .as_ref()
                .is_some_and(|enforcer| !enforcer.is_root());
        let tally = fluree_db_core::ReasoningTally {
            capped: diag.capped,
            capped_reason: diag.capped_reason.clone(),
            derived_facts: Some(diag.facts_derived as u64),
            iterations: Some(diag.iterations as u64),
            duration_ms: diag.duration.as_millis() as u64,
            capped_rules: diag.capped_rules.clone(),
            pending_rules: diag.pending_rules.clone(),
            evaluation_time: diag.evaluation_time.clone(),
            rules_fired: diag
                .rules_fired
                .iter()
                .map(|(rule, n)| (rule.clone(), *n as u64))
                .collect(),
            rule_set: diag.rule_set.clone(),
            rules: diag
                .rule_digests
                .iter()
                .map(|(id, hash)| fluree_db_core::RuleTally {
                    id: id.clone(),
                    hash: hash.clone(),
                })
                .collect(),
            rules_source: prepared.rules_source.clone(),
            data: Some(fluree_db_core::ReasoningDataTally {
                ledger: db.snapshot.ledger_id.to_string(),
                t: db.t,
                commit_id: prepared.data_commit_id.clone(),
            }),
            index: None,
        };
        tracker.record_reasoning(if restricted {
            tally.for_restricted_view()
        } else {
            tally
        });
    }

    let reasoning_overlay: Option<ReasoningOverlay<'a>> = prepared
        .derived_overlay
        .as_ref()
        .map(|derived| ReasoningOverlay::new(db.overlay, derived.clone()));

    let effective_overlay: &dyn fluree_db_core::OverlayProvider = reasoning_overlay
        .as_ref()
        .map(|o| o as &dyn fluree_db_core::OverlayProvider)
        .unwrap_or(db.overlay);

    // Dataset execution scans through per-graph `GraphRef`s, not the
    // top-level context overlay — splice the derived-facts overlay into
    // every ref matching the primary execution view, and every named graph
    // of the same ledger a rule derived into, or datalog / OWL2-RL derived
    // facts are invisible to dataset queries.
    let patched_dataset = match (config.dataset, reasoning_overlay.as_ref()) {
        (Some(ds), Some(reasoning)) => {
            let mut graphs = vec![db.g_id];
            graphs.extend(reasoning.derived().graph_ids().filter(|g| *g != db.g_id));
            Some(ds.with_overlay_for_graphs(
                db.snapshot.ledger_id.as_str(),
                &graphs,
                db.t,
                effective_overlay,
            ))
        }
        _ => None,
    };

    let mut ctx = ExecutionContext::with_time_and_overlay(
        db.snapshot,
        vars,
        db.t,
        config.from_t,
        effective_overlay,
    );
    // Always propagate the graph id, even when no binary store is attached.
    //
    // Overlay-only historical queries (genesis snapshot + commit replay) must still
    // route all range queries through the correct graph partition in the overlay.
    ctx = ctx.with_graph_id(db.g_id);
    if let Some(runtime_small_dicts) = db
        .runtime_small_dicts
        .or_else(|| ExecutionContext::extract_runtime_small_dicts(db.snapshot))
    {
        ctx = ctx.with_runtime_small_dicts(runtime_small_dicts);
    }
    // Reasoning derived facts live in the overlay as decoded `Binding::Sid`
    // (they have no binary-store `s_id`). A binary scan otherwise late-
    // materializes base rows to `Binding::EncodedSid` whenever it believes the
    // store is authoritative for decoding — which it does when the effective
    // overlay reports epoch 0 (e.g. a fully-indexed ledger with no novelty, so
    // the base overlay epoch is 0 and the combined reasoning epoch is too).
    // `EncodedSid` and `Sid` are defined to never compare equal, so a join
    // between a base row and a derived fact about the same entity silently
    // yields nothing. Force eager materialization whenever reasoning produced
    // derived facts so every scan emits decoded `Sid`, keeping base and derived
    // bindings comparable on join keys.
    if db.eager || prepared.derived_overlay.is_some() {
        ctx = ctx.with_eager_materialization();
    }
    // Let the R2RML rewriter see whether entailment is active so it can refuse
    // an exact-class wildcard fusion that a subclass-entailed subject would
    // otherwise be dropped by.
    if prepared.reasoning_active {
        ctx = ctx.with_reasoning_active(true);
    }
    if let Some(derived) = prepared.derived_overlay.as_ref() {
        if let Some(ops) = crate::reasoning_ops::ReasoningOpsHandle::attach(
            derived,
            prepared.reasoning_memory_limit,
            ctx.overlay().content_version(),
        ) {
            ctx = ctx.with_reasoning_ops(ops);
        }
    }

    if let Some(tracker) = config.tracker {
        ctx = ctx.with_tracker(tracker.clone());
    }
    if let Some(cancellation) = config.cancellation {
        // F-AUD-3 site C: give this query its share of the process memory budget
        // instead of letting it (and every concurrent query) compare its own counter
        // against the FULL budget. `FLUREE_QUERY_BUDGET_SHARE_DIV` (default 1) is the
        // divisor; div==1 pins nothing, so the checkpoint falls back to the full
        // process budget exactly as before. An explicit ceiling already pinned by the
        // embedder wins (never clobbered). See `context::per_query_memory_ceiling`.
        let div = crate::context::query_budget_share_div();
        if div > 1 && cancellation.memory_limit().is_none() {
            let full = crate::context::query_memory_budget_bytes();
            if full != 0 {
                cancellation.set_memory_limit(crate::context::per_query_memory_ceiling(full, div));
            }
        }
        ctx = ctx.with_cancellation(cancellation);
    }
    if let Some(enforcer) = config.policy_enforcer {
        // Class statistics describe asserted data; with derived facts a
        // class policy must be selected by the subject's reasoned classes.
        let enforcer = if reasoning_overlay.is_some() {
            Arc::new(enforcer.for_reasoned_view())
        } else {
            enforcer
        };
        ctx = ctx.with_policy_enforcer(enforcer);
    }
    ctx.set_policy_source(config.policy_source);
    ctx.graph_policies = config.graph_policies.map(|policies| {
        if reasoning_overlay.is_some() {
            Arc::new(policies.for_reasoned_view())
        } else {
            policies
        }
    });
    if let Some(dataset) = patched_dataset.as_ref().or(config.dataset) {
        ctx = ctx.with_dataset(dataset);
    }
    if let Some((r2rml_provider, r2rml_table_provider)) = config.r2rml {
        ctx = ctx.with_r2rml_providers(r2rml_provider, r2rml_table_provider);
    }
    if let Some(p) = config.bm25_provider {
        ctx = ctx.with_bm25_provider(p);
    }
    if let Some(p) = config.vector_provider {
        ctx = ctx.with_vector_provider(p);
    }
    if config.strict_bind_errors {
        ctx = ctx.with_strict_bind_errors();
    }
    if let Some(vocab) = config.cypher_vocab.clone() {
        ctx.cypher_vocab = Some(vocab);
    }
    ctx.evaluation_time = config.evaluation_time.clone();
    if config.include_system_facts {
        ctx = ctx.with_include_system_facts(true);
    }
    if config.trust_fk_refs {
        ctx = ctx.with_trust_fk_refs(true);
    }
    if config.deterministic_scans {
        ctx = ctx.with_deterministic_scans(true);
    }
    if let Some(limit) = config.path_pair_limit {
        ctx = ctx.with_path_pair_limit(limit);
    }
    if let Some(store) = config.binary_store {
        ctx = ctx.with_binary_store(store, config.binary_g_id);
    }
    if let Some(dn) = config.dict_novelty {
        ctx = ctx.with_dict_novelty(dn);
    }
    if let Some(providers) = config.spatial_providers {
        ctx = ctx.with_spatial_providers(providers);
    }
    if let Some(providers) = config.fulltext_providers {
        ctx = ctx.with_fulltext_providers(providers);
    }
    ctx.english_lang_id = config.english_lang_id;
    if let Some(executor) = config.remote_service {
        ctx = ctx.with_remote_service(executor);
    }

    // Precompute which of the query's graphs are R2RML-backed: the members of
    // a dataset the query named, or otherwise the primary snapshot (a
    // single-source graph source query; a union default graph's members are
    // the primary ledger's own graphs). The provider is asked only about
    // graphs whose kind leaves it open; a native graph is never looked up, and
    // a lookup that fails fails the query rather than reading a graph source
    // as an empty graph.
    ctx.primary_kind = config.primary_kind;
    if let Some(provider) = ctx.r2rml_provider {
        let mut r2rml_ids = std::collections::HashSet::new();
        if let Some(dataset) = ctx.explicit_dataset() {
            for graph_ref in dataset.default_graphs() {
                if graph_ref.kind != MemberKind::Native
                    && provider.has_r2rml_mapping(&graph_ref.ledger_id).await?
                {
                    r2rml_ids.insert(Arc::clone(&graph_ref.ledger_id));
                }
            }
            for (iri, graph_ref) in dataset.named_graphs_iter() {
                if graph_ref.kind != MemberKind::Native
                    && provider.has_r2rml_mapping(&graph_ref.ledger_id).await?
                {
                    // Insert the graph IRI (not ledger_id) since graph.rs
                    // checks r2rml_graph_ids against the GRAPH pattern IRI.
                    r2rml_ids.insert(Arc::clone(iri));
                }
            }
        } else if config.primary_kind != MemberKind::Native
            && provider.has_r2rml_mapping(&db.snapshot.ledger_id).await?
        {
            r2rml_ids.insert(Arc::from(db.snapshot.ledger_id.as_str()));
        }
        ctx.r2rml_graph_ids = r2rml_ids;
    }

    crate::fast_path_outcome::stamp_index_scope("query", &ctx);

    // A sub-query plans at run time; name the variables in its plan errors.
    run_operator_streaming(prepared.operator, &ctx, sink)
        .await
        .map_err(|e| e.name_variables(vars))
}

/// Prepare and execute a query in a single call.
///
/// This is the canonical one-call entry point for callers that don't need to
/// separate preparation from execution. Callers that want to inspect or share
/// a `PreparedExecution` (for example, the view layer's eager + tracked
/// variants) should call [`prepare_execution`] / [`prepare_execution_with_config`]
/// and then [`execute_prepared`] explicitly.
pub async fn execute<'a>(
    db: GraphDbRef<'a>,
    vars: &VarRegistry,
    query: &ExecutableQuery,
    config: ContextConfig<'a, '_>,
) -> Result<Vec<Batch>> {
    // A `>= 2`-member default graph is a set (SPARQL §13.2); plan for it as
    // the dataset paths do, so the members' scans deduplicate on full rows.
    let mut prepare_config =
        PrepareConfig::default().for_request(config.tracker, config.cancellation.as_ref());
    prepare_config.planning = prepare_config.planning.with_dataset_scope(config.dataset);
    if let Some(dataset) = config.dataset {
        prepare_config = prepare_config.with_dataset(dataset);
    }
    let prepared = prepare_execution_with_config(db, query, &prepare_config)
        .await
        .map_err(|e| e.name_variables(vars))?;
    execute_prepared(db, vars, prepared, config).await
}
