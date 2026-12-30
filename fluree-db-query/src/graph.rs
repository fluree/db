//! GRAPH pattern operator - scopes inner patterns to a specific graph
//!
//! Implements SPARQL GRAPH semantics:
//! - `GRAPH <iri> { ... }`: Execute inner patterns against a specific named graph
//! - `GRAPH ?g { ... }`: If ?g is bound, use that graph; if unbound, iterate
//!   the **named graphs only** (per SPARQL 1.1 §13.3 the default graph is not
//!   part of the range of `?g`)
//!
//! Key semantics:
//! - GraphOperator is a **correlated operator** (like EXISTS/Subquery)
//! - For each parent row, inner patterns are executed in the appropriate graph context
//! - ?g is bound as an IRI term, in the form the context binds any IRI
//!   (`ExecutionContext::iri_binding`). Per the SPARQL algebra the
//!   `{?g → graph}` binding is JOINED with the inner solutions: an inner
//!   occurrence of `?g` bound to a different term drops the row, and `?g` is
//!   NOT in scope inside the group otherwise (`GRAPH ?g { FILTER(BOUND(?g)) }`
//!   is empty — W3C graph-variable-scope). As a join-equivalent optimization
//!   the value is seeded into the inner subplan when the inner *always* binds
//!   `?g` (a required top-level triple/path/sub-SELECT), narrowing the scan.
//! - Graph-not-found produces empty result (not an error)
//!
//! # Single-DB Mode
//!
//! In single-db mode (no dataset) every graph of the ledger lives in one
//! snapshot, partitioned by `g_id`. Named graphs resolve against the snapshot's
//! graph registry (user graphs, `g_id >= FIRST_USER_GRAPH_ID`) without an
//! explicit `FROM NAMED` (issue #1279), through the table every graph position
//! of a ledger shares (`TargetLedger::graph_position`): the ledger's own
//! address, in any spelling, EXPLICITLY addresses the default graph, `L#<g>`
//! the graph `<g>`, and reserved system graphs (txn-meta, config) stay private.
//! - `GRAPH <iri>` / bound `GRAPH ?g`: executes for a registered user graph,
//!   the ledger's own address, or an R2RML graph source; otherwise empty
//! - unbound `GRAPH ?g`: binds ?g to each registered user graph, under a name
//!   that reads it back (`L#<iri>` for a graph registered under the ledger's
//!   own address). The default graph is NOT enumerated — W3C-conformant since
//!   issue #1442; the #1279 implicit default-graph enumeration
//!   was dropped, while explicit addressing above is retained
//!
//! # Architecture
//!
//! GraphOperator:
//! 1. Receives input solutions from child operator
//! 2. For each input row, determines which graph(s) to query
//! 3. Switches active graph in ExecutionContext via `with_active_graph()`
//! 4. Executes inner patterns seeded with parent row bindings
//! 5. Merges results with parent row (like SubqueryOperator)

use crate::binary_scan::BinaryScanOperator;
use crate::binding::{Batch, Binding};
use crate::context::ExecutionContext;
use crate::error::Result;
use crate::execute::build_where_operators_seeded;
use crate::ir::{GraphName, Pattern, Ref, ServiceEndpoint, Term, TriplePattern};
use crate::operator::{BoxedOperator, Operator, OperatorState};
use crate::r2rml::sql_lane::join_key as term_key;
use crate::r2rml::{
    r2rml_unsupported_pattern_error, rewrite_patterns_for_r2rml_source, unsupported_subscope_error,
};
use crate::seed::{BatchSeedOperator, SeedOperator};
use crate::sort::SortSpec;
use crate::temporal_mode::PlanningContext;
use crate::var_registry::VarId;
use async_trait::async_trait;
use fluree_db_core::{FlakeValue, GraphId};
use fluree_db_r2rml::mapping::CompiledR2rmlMapping;
use std::collections::HashSet;
use std::sync::Arc;
// Note: tracing::debug removed to fix compilation - add tracing dependency if needed

/// Load the compiled R2RML mapping for `graph_iri`, which the caller has just
/// found to be an R2RML graph source, so [`rewrite_patterns_for_r2rml`] can
/// decide whether a same-subject `rdf:type` may be safely fused into a star
/// scan. `None` only when there is no provider. A failed load fails the query
/// rather than silently disabling the rewrite; the R2RML operator loads the
/// mapping again at setup, so within a query this is a cache hit under the
/// query-scoped catalog session.
async fn r2rml_mapping_for_rewrite(
    ctx: &ExecutionContext<'_>,
    graph_iri: &str,
) -> Result<Option<Arc<CompiledR2rmlMapping>>> {
    let Some(provider) = ctx.r2rml_provider else {
        return Ok(None);
    };
    let as_of_t = if ctx.explicit_dataset().is_some() {
        None
    } else {
        Some(ctx.to_t)
    };
    provider
        .compiled_mapping(graph_iri, as_of_t)
        .await
        .map(Some)
}

/// GRAPH pattern operator - scopes inner patterns to a specific graph
///
/// This is a correlated operator: for each input row, it executes the inner
/// patterns in the appropriate graph context (determined by the graph name).
pub struct GraphOperator {
    /// Child operator providing input solutions
    child: BoxedOperator,
    /// Graph name (IRI or variable)
    graph_name: GraphName,
    /// Inner patterns to execute within the graph context
    inner_patterns: Vec<Pattern>,
    /// Output schema (parent schema + any new vars from inner patterns)
    schema: Arc<[VarId]>,
    /// Operator state
    state: OperatorState,
    /// The parent batch whose `(row, graph)` executions are queued in `work`.
    parent_batch: Option<Batch>,
    /// The inner subplans still to run for `parent_batch`, in order.
    work: std::collections::VecDeque<GraphWork>,
    /// Planning context captured at planner-time for the per-row inner subplan.
    planning: PlanningContext,
    /// LIMIT budget forwarded from a downstream `LIMIT` (via row-preserving
    /// operators). Threaded into the per-parent-batch inner subplan so a scan
    /// under a GRAPH wrapper (notably an R2RML graph source) can early-terminate
    /// instead of reading the whole table.
    row_budget: Option<usize>,
    /// Scan-side top-k directive (PR-5): `(primary DESC sort var, LIMIT+OFFSET)`,
    /// threaded into the per-parent inner subplan exactly like `row_budget` so a
    /// `ORDER BY DESC(<scan col>) LIMIT k` above a GRAPH wrapper (an R2RML graph
    /// source) reaches the inner scan. Per-partition top-k is sound: any global
    /// top-k row from partition p is among p's k largest, so the global top-k is a
    /// subset of the union of the per-partition results (the authoritative sort
    /// above re-selects the exact k).
    topk: Option<(Vec<SortSpec>, usize)>,
    /// Plan-time decision: seed the enumerated graph variable into the inner
    /// subplan. True only when the inner patterns bind the graph var in EVERY
    /// solution (required top-level triple / property path / slice-free
    /// sub-SELECT — `self_produced_vars`), where seeding merely filters and is
    /// therefore equivalent to the SPARQL `{?g → graph}` join while strictly
    /// narrowing the inner scan. When false, the join is enforced at merge
    /// time instead, preserving `?g`-not-in-scope semantics for FILTER-only /
    /// OPTIONAL / UNION references (W3C graph-variable-scope).
    seed_graph_var: bool,
    /// Parent columns the block binds only in some solutions (under OPTIONAL,
    /// UNDEF, one UNION branch...). Seeding them would change what the block
    /// matches, so they are left out of the seed and joined afterwards.
    reconcile_vars: Vec<VarId>,
    /// Pooled graphs that can produce a solution when `?g` is unbound, from
    /// one probe of the pooled tree per open (see `probe_pooled_graphs`).
    /// Outer `None`: not probed yet; inner `None`: no pruning possible.
    pooled_hits: Option<Option<rustc_hash::FxHashSet<GraphId>>>,
    /// Graphs an unbound `?g` skips because a quad scan answered them (see
    /// [`crate::quad_block`]).
    skip: Option<Arc<crate::binary_scan::QuadGraphs>>,
    /// Dataset members another operator answers for
    /// ([`Self::skip_members`]).
    skip_members: std::collections::HashSet<Arc<str>>,
    /// A probe taken before `open` (see [`Self::probe_hit_count`]), which
    /// `open` keeps rather than probing again.
    primed_hits: Option<Option<rustc_hash::FxHashSet<GraphId>>>,
    /// The inner subplan being read, streaming its output batch by batch.
    stream: Option<InnerStream>,
    /// Whether every inner pattern is a triple, a FILTER, a BIND or a VALUES:
    /// each answers a seeded row from that row alone, so the block over a
    /// batch of parent rows answers what it answers over each row in turn
    /// (see [`Self::batch_work`]).
    conjunctive: bool,
    /// Every variable the inner patterns read ([`Pattern::referenced_vars`]):
    /// the parent columns a batched seed carries. Collected when a block
    /// first runs batched, so an operator that never does pays nothing.
    block_vars: Option<Vec<VarId>>,
}

/// Variables `patterns` binds in every solution, building on
/// [`crate::planner::must_bind_vars`] with the differences needed for
/// scope-seeding: early reads by OPTIONAL/MINUS, SILENT services, sliced
/// sub-selects, and search scores/distances/locations.
fn certain_vars(patterns: &[Pattern]) -> HashSet<VarId> {
    let mut certain = HashSet::new();
    let mut read_early: HashSet<VarId> = HashSet::new();
    for p in patterns {
        let bound = match p {
            Pattern::Optional(inner) | Pattern::Minus(inner) => {
                for v in inner.iter().flat_map(Pattern::referenced_vars) {
                    if !certain.contains(&v) {
                        read_early.insert(v);
                    }
                }
                continue;
            }
            Pattern::Union(branches) => branches
                .iter()
                .map(|b| certain_vars(b))
                .reduce(|mut all, branch| {
                    all.retain(|v| branch.contains(v));
                    all
                })
                .unwrap_or_default(),
            Pattern::Graph { name, patterns } => {
                let mut bound = certain_vars(patterns);
                if let GraphName::Var(v) = name {
                    bound.insert(*v);
                }
                bound
            }
            Pattern::Lookup(block) => {
                let mut bound = certain_vars(&block.patterns);
                if let GraphName::Var(v) = &block.name {
                    bound.insert(*v);
                }
                bound
            }
            Pattern::DefaultGraphSource { patterns } => certain_vars(patterns),
            // A SILENT service that fails binds nothing.
            Pattern::Service(sp) => {
                if sp.silent {
                    HashSet::new()
                } else {
                    certain_vars(&sp.patterns)
                }
            }
            // A sliced sub-SELECT is result-sensitive to per-row seeding.
            Pattern::Subquery(sq) => {
                if sq.limit.is_some() || sq.offset.is_some() {
                    HashSet::new()
                } else {
                    let inner = certain_vars(&sq.patterns);
                    sq.select
                        .iter()
                        .copied()
                        .filter(|v| inner.contains(v))
                        .collect()
                }
            }
            Pattern::EdgeAnnotation {
                edge,
                annotation,
                body,
                term,
            } => {
                let mut bound = certain_vars(body);
                bound.extend(edge.produced_vars());
                if let Ref::Var(v) = annotation {
                    bound.insert(*v);
                }
                bound.insert(*term);
                bound
            }
            // A search binds its hit in every row; scores, distances and
            // locations are left out.
            Pattern::IndexSearch(isp) => HashSet::from([isp.id_var]),
            Pattern::VectorSearch(vsp) => HashSet::from([vsp.id_var]),
            Pattern::GeoSearch(gsp) => HashSet::from([gsp.subject_var]),
            Pattern::S2Search(s2p) => HashSet::from([s2p.subject_var]),
            _ => crate::planner::must_bind_vars(p, crate::planner::BindTargets::MayBeUnbound),
        };
        certain.extend(bound.into_iter().filter(|v| !read_early.contains(v)));
    }
    certain
}

/// Variables that name a `GRAPH` or `SERVICE` scope anywhere in `patterns`
/// (plus `Lookup` inputs and graph variable), SERVICE bodies included (the
/// pattern walk stops at them).
fn collect_scope_name_vars(patterns: &[Pattern], out: &mut HashSet<VarId>) {
    crate::ir::walk::for_each_pattern_in(patterns, &mut |p| match p {
        Pattern::Graph {
            name: GraphName::Var(v),
            ..
        } => {
            out.insert(*v);
        }
        Pattern::Lookup(block) => {
            if let GraphName::Var(v) = &block.name {
                out.insert(*v);
            }
            out.extend(block.inputs());
        }
        Pattern::Service(sp) => {
            if let ServiceEndpoint::Var(v) = &sp.endpoint {
                out.insert(*v);
            }
            collect_scope_name_vars(&sp.patterns, out);
        }
        _ => {}
    });
}

/// Columns of `parent` that a scope over `patterns` binds only in some
/// solutions: they stay out of its seed and are joined afterwards (see
/// `join_value`). `scope_var`, the variable naming the scope, stays seeded.
pub(crate) fn vars_to_reconcile(
    parent: &[VarId],
    patterns: &[Pattern],
    scope_var: Option<VarId>,
) -> Vec<VarId> {
    let produced = crate::ir::pattern::produced_vars_of(patterns);
    let certain = certain_vars(patterns);
    // A nested `GRAPH ?h` or `SERVICE ?ep` needs the outer value: unseeded,
    // it would range over every named graph or ledger.
    let mut names_nested_scope: HashSet<VarId> = HashSet::new();
    collect_scope_name_vars(patterns, &mut names_nested_scope);
    parent
        .iter()
        .copied()
        .filter(|v| {
            produced.contains(v)
                && !certain.contains(v)
                && !names_nested_scope.contains(v)
                && Some(*v) != scope_var
        })
        .collect()
}

/// How a [`GraphWork`] item executes against the current parent batch.
#[derive(Clone, Copy, PartialEq, Eq)]
enum WorkMode {
    /// One parent row (`GraphWork::row_idx`).
    PerRow,
    /// Whole parent batch seeded with `ParentRows` (`open_batch_in_graph`).
    WholeBatch,
    /// Unseeded once-per-batch run, hash-joined on `reconcile_vars`.
    HashJoin,
}

/// One queued inner execution: a parent row's subplan in one graph.
struct GraphWork {
    row_idx: usize,
    graph_iri: Arc<str>,
    /// The graph variable an enumerated `GRAPH ?g` binds, with the binding
    /// of `graph_iri`.
    bind_graph: Option<(VarId, Binding)>,
    /// A data-bound `GRAPH ?g` naming a graph source no query reads as a graph:
    /// a refusal of that class (`QueryError::is_unreadable_graph_source`) while
    /// opening means no rows for this binding, not a failed query.
    unreadable_is_empty: bool,
    mode: WorkMode,
}

/// An inner subplan kept open across `next_batch` calls, so its rows stream
/// out as it produces them instead of being buffered whole (a graph source's
/// answer can be far larger than memory).
struct InnerStream {
    inner: BoxedOperator,
    graph_iri: Arc<str>,
    /// Provenance to stamp on each batch, for a multi-ledger dataset.
    stamp_ledger_id: Option<Arc<str>>,
    /// Whether the graph context also stamps scan output itself (the per-row
    /// path arms it; see [`GraphOperator::open_in_graph`]).
    arm_scan_provenance: bool,
    /// Where each output row's parent columns come from.
    parent: ParentColumns,
    /// The graph variable and the name it binds, `graph_iri` as the outer
    /// context binds an IRI (an enumerated `GRAPH ?g`).
    bind_graph: Option<(VarId, Binding)>,
    /// How the bindings this scope produces leave it for the outer context,
    /// built once when the subplan opens.
    crossing: crate::object_binding::ScopeCrossing,
    /// Net bytes the subplan recorded against the query budget during its own
    /// calls, released when it is exhausted: its build tables drop with it.
    /// Measured inside each call, because the operators above run between
    /// calls and record their own allocations on the same counter.
    charged: isize,
}

/// Where an inner subplan's output rows take their parent columns from. They
/// leave as the parent row had them, whatever the scope's seed turned them
/// into: in a namespace-neutral outer scope a stamped `IriMatch` and the raw
/// `Sid` it came from are different terms to a grouping or a join.
enum ParentColumns {
    /// The per-row path: the parent row each output row starts with.
    Row(Vec<Binding>),
    /// A block run once over the whole parent batch
    /// ([`GraphOperator::open_batch_in_graph`]): each output row names its
    /// parent row ([`ParentRows`]), whose columns are read from
    /// [`GraphOperator::parent_batch`]. A parent with no columns numbers
    /// nothing.
    Numbered,
    /// The graph-source path ([`GraphOperator::open_graph_batched`]), whose
    /// inner output carries the parent columns: its seed is the parent batch,
    /// decoded only where the source scope cannot decode what the outer
    /// scope binds, which the outer scope, holding the dictionaries, keys
    /// alike.
    Carried,
    /// Unseeded once-per-batch run: the remaining seed shares no variable with
    /// the block, so the block ran once for the whole parent batch and its rows
    /// hash-join `GraphOperator::parent_batch` on `reconcile_vars`.
    HashJoin(ParentHashIndex),
}

/// Hash index over `parent_batch` on `reconcile_vars[0]` for unseeded
/// once-per-batch `GRAPH` execution.
struct ParentHashIndex {
    /// Parent row indices grouped by decoded `term_key` of `reconcile_vars[0]`.
    by_key: rustc_hash::FxHashMap<crate::group_aggregate::GroupKeyOwned, Vec<usize>>,
    /// Parent row indices where `reconcile_vars[0]` is Unbound/Poisoned.
    unbound: Vec<usize>,
}

impl ParentHashIndex {
    fn build(parent_batch: &Batch, key_var: VarId, ctx: &ExecutionContext<'_>) -> Result<Self> {
        let key_col = parent_batch
            .schema()
            .iter()
            .position(|v| *v == key_var)
            .ok_or_else(|| {
                crate::error::QueryError::Internal(
                    "reconcile_var missing from parent batch schema".to_string(),
                )
            })?;
        let col = parent_batch.column_by_idx(key_col).ok_or_else(|| {
            crate::error::QueryError::Internal(
                "reconcile_var column missing from parent batch".to_string(),
            )
        })?;
        let mut by_key: rustc_hash::FxHashMap<crate::group_aggregate::GroupKeyOwned, Vec<usize>> =
            rustc_hash::FxHashMap::default();
        let mut unbound = Vec::new();
        for (row, b) in col.iter().enumerate() {
            if matches!(b, Binding::Unbound | Binding::Poisoned) {
                unbound.push(row);
            } else {
                let key = reconcile_key(b, ctx)?;
                by_key.entry(key).or_default().push(row);
            }
        }
        Ok(Self { by_key, unbound })
    }
}

/// Numbers the rows of a batched block's seed with their index in the parent
/// batch, in a column no query binds ([`Self::VAR`]). The block's operators
/// carry every seed column into the rows they derive from it, as they carry
/// the parent's own, so each output row names the parent row it extends.
struct ParentRows;

impl ParentRows {
    /// The column's variable. A [`crate::var_registry::VarRegistry`] gives out
    /// ids below `u16::MAX` only.
    const VAR: VarId = VarId(u16::MAX);

    /// `seed` with its rows numbered.
    fn number(seed: Batch) -> Result<Batch> {
        let (schema, mut columns, len) = seed.into_parts();
        if schema.contains(&Self::VAR) {
            return Err(crate::error::QueryError::Internal(
                "a batched GRAPH seed already numbers its rows".to_string(),
            ));
        }
        let dt = fluree_db_core::Sid::xsd_integer();
        let mut schema = schema.to_vec();
        schema.push(Self::VAR);
        columns.push(
            (0..len)
                .map(|row| Binding::lit(FlakeValue::Long(row as i64), dt.clone()))
                .collect(),
        );
        Ok(Batch::from_parts(Arc::from(schema), columns, len)?)
    }

    /// The parent row of each row of `batch`.
    fn of(batch: &Batch) -> Result<Vec<usize>> {
        let lost = || {
            crate::error::QueryError::Internal(
                "a batched GRAPH block's row lost its parent row".to_string(),
            )
        };
        batch
            .column(Self::VAR)
            .ok_or_else(lost)?
            .iter()
            .map(|b| match b {
                Binding::Lit {
                    val: FlakeValue::Long(row),
                    ..
                } => usize::try_from(*row).map_err(|_| lost()),
                _ => Err(lost()),
            })
            .collect()
    }
}

impl GraphOperator {
    /// Create a new GRAPH pattern operator
    ///
    /// # Arguments
    ///
    /// * `child` - Input solutions operator
    /// * `graph_name` - The graph name (concrete IRI or variable)
    /// * `inner_patterns` - Patterns to execute within the graph context
    pub fn new(
        child: BoxedOperator,
        graph_name: GraphName,
        inner_patterns: Vec<Pattern>,
        planning: PlanningContext,
    ) -> Self {
        // Compute output schema: parent schema + new vars from inner patterns
        let parent_schema: std::collections::HashSet<VarId> =
            child.schema().iter().copied().collect();

        // Collected in pattern order, not through a set: the output schema is
        // part of this operator's contract, and a parent that resolved column
        // positions against the schema declared at plan time (see
        // `r2rml::sql_lane::SqlBlockOperator`) needs the batches to match it. A
        // `HashSet` here seeds a fresh `RandomState` per construction, so with
        // two or more new variables the order differed run to run.
        let mut new_vars: Vec<VarId> = Vec::new();
        let push_new = |v: VarId, out: &mut Vec<VarId>| {
            if !parent_schema.contains(&v) && !out.contains(&v) {
                out.push(v);
            }
        };
        for p in &inner_patterns {
            for v in p.produced_vars() {
                push_new(v, &mut new_vars);
            }
        }

        // If graph_name is a variable, it may be bound by this operator
        if let GraphName::Var(var) = &graph_name {
            push_new(*var, &mut new_vars);
        }

        // Output schema = parent schema + new vars
        let mut schema_vec: Vec<VarId> = child.schema().to_vec();
        schema_vec.extend(&new_vars);
        let schema = Arc::from(schema_vec.into_boxed_slice());

        // Plan-time: seeding the graph var is join-equivalent only when the
        // inner always binds it (see the field doc on `seed_graph_var`).
        let seed_graph_var = match &graph_name {
            GraphName::Var(v) => crate::subquery::self_produced_vars(&inner_patterns).contains(v),
            GraphName::Iri(_) => false,
        };

        let graph_var = match &graph_name {
            GraphName::Var(v) => Some(*v),
            GraphName::Iri(_) => None,
        };
        let reconcile_vars = vars_to_reconcile(child.schema(), &inner_patterns, graph_var);

        let conjunctive = !inner_patterns.is_empty()
            && inner_patterns.iter().all(|p| {
                matches!(
                    p,
                    Pattern::Triple(_)
                        | Pattern::Filter(_)
                        | Pattern::Bind { .. }
                        | Pattern::Values { .. }
                )
            });

        Self {
            reconcile_vars,
            child,
            graph_name,
            inner_patterns,
            schema,
            conjunctive,
            block_vars: None,
            state: OperatorState::Created,
            parent_batch: None,
            work: std::collections::VecDeque::new(),
            planning,
            row_budget: None,
            topk: None,
            seed_graph_var,
            pooled_hits: None,
            skip: None,
            skip_members: std::collections::HashSet::new(),
            primed_hits: None,
            stream: None,
        }
    }

    /// The schema of the rows feeding the block.
    pub(crate) fn parent_schema(&self) -> &[VarId] {
        self.child.schema()
    }

    /// Swap the operator feeding the block, returning the previous one.
    pub(crate) fn replace_child(&mut self, child: BoxedOperator) -> BoxedOperator {
        std::mem::replace(&mut self.child, child)
    }

    /// Leave `graphs` out of an unbound `?g`'s enumeration: another path
    /// answered them.
    pub(crate) fn skip_graphs(&mut self, graphs: Arc<crate::binary_scan::QuadGraphs>) {
        self.skip = Some(graphs);
    }

    /// Leave these members of the dataset out, whether `?g` is bound to one or
    /// ranges over them all: another operator answers for them.
    pub(crate) fn skip_members(&mut self, members: std::collections::HashSet<Arc<str>>) {
        self.skip_members = members;
    }

    /// The graph IRI a binding of `?g` holds, if it can name one.
    pub(crate) fn graph_iri_of(
        ctx: &ExecutionContext<'_>,
        binding: &Binding,
    ) -> Result<Option<Arc<str>>> {
        Self::extract_graph_iri_from_binding(ctx, binding)
    }

    /// How many pooled graphs the block's probe leaves for an unbound `?g`,
    /// or `None` when no probe can prune. Kept for `open`.
    pub(crate) async fn probe_hit_count(
        &mut self,
        ctx: &ExecutionContext<'_>,
    ) -> Result<Option<usize>> {
        let hits = self.probe_pooled_graphs(ctx).await?;
        let count = hits.as_ref().map(rustc_hash::FxHashSet::len);
        self.primed_hits = Some(hits);
        Ok(count)
    }

    fn skipped(&self, g_id: GraphId) -> bool {
        self.skip.as_ref().is_some_and(|skip| skip.contains(g_id))
    }

    /// The pooled graphs worth visiting for an unbound `?g`: those whose
    /// rows match one required triple pattern of the block. A solution in
    /// graph `g` must match every required pattern in `g`, so a pooled graph
    /// without such a row produces nothing and is skipped.
    ///
    /// The probe reads the persisted pool at the index's `t`. Unindexed
    /// changes can add a match only in a graph they touch, so every pooled
    /// graph the overlay changed is a candidate too.
    ///
    /// `None` (visit every graph) when the probe can't answer: reading below
    /// the index's `t`, a history range, several ledgers, an overlay that
    /// can't name the graphs it changed, or no required pattern with a bound
    /// predicate.
    async fn probe_pooled_graphs(
        &self,
        ctx: &ExecutionContext<'_>,
    ) -> Result<Option<rustc_hash::FxHashSet<GraphId>>> {
        let Some(store) = ctx.binary_store() else {
            return Ok(None);
        };
        if store.pooled_graph_ids().is_empty()
            || ctx.to_t < store.max_t()
            || ctx.from_t.is_some()
            || ctx.is_history_range()
            || ctx.is_multi_ledger()
        {
            return Ok(None);
        }
        let changed = match ctx.overlay.filter(|o| !o.is_effectively_empty()) {
            None => Vec::new(),
            Some(overlay) => match overlay.overlay_graph_ids() {
                Some(graphs) => graphs,
                None => return Ok(None),
            },
        };
        let Some(pattern) = probe_pattern(&self.inner_patterns) else {
            return Ok(None);
        };
        let started = std::time::Instant::now();
        let mut persisted = ctx.clone();
        persisted.overlay = None;
        persisted.to_t = store.max_t();
        let mut probe =
            BinaryScanOperator::new(pattern.clone(), None, Vec::new()).into_pool_probe();
        probe.open(&persisted).await?;
        let hits = probe.drain_probe_graphs();
        probe.close();
        let Some(mut hits) = hits? else {
            return Ok(None);
        };
        let persisted_hits = hits.len();
        hits.extend(changed.iter().copied().filter(|&g| store.is_pooled(g)));
        tracing::debug!(
            persisted_hits,
            changed = changed.len(),
            candidates = hits.len(),
            pooled = store.pooled_graph_ids().len(),
            elapsed_us = started.elapsed().as_micros() as u64,
            "pool probe"
        );
        Ok(Some(hits))
    }

    /// Whether the probe ruled out the pooled graph named `iri`.
    fn pooled_graph_ruled_out(&self, ctx: &ExecutionContext<'_>, g_id: GraphId) -> bool {
        let Some(Some(hits)) = &self.pooled_hits else {
            return false;
        };
        ctx.binary_store()
            .is_some_and(|store| store.is_pooled(g_id) && !hits.contains(&g_id))
    }

    /// Whether an inner solution whose graph variable is `inner` joins the
    /// `{?g → graph}` binding of the graph it was read in: `name` as the outer
    /// scope binds it, `graph_iri` as the dataset spells it. An unbound `?g`
    /// joins any.
    ///
    /// Two deliberate edges (PR-1454 review): (1) an inner `?g` whose binding
    /// fails extraction (`extract → None`: a non-string literal, or an encoded
    /// form with no graph view) compares unequal and the row drops —
    /// lossy-but-safe over erroring mid-merge; (2) extraction honors the
    /// documented string-literal back-compat, so a plain-string graph name
    /// joins the IRI-valued enumeration by VALUE across term kinds where strict
    /// SPARQL term-equality would drop it (kept for pre-IRI-migration data).
    fn joins_graph(
        graph_ctx: &ExecutionContext<'_>,
        inner: Option<&Binding>,
        name: &Binding,
        graph_iri: &str,
    ) -> Result<bool> {
        Ok(match inner {
            Some(Binding::Unbound | Binding::Poisoned) | None => true,
            Some(b) => {
                b == name
                    || Self::extract_graph_iri_from_binding(graph_ctx, b)?.as_deref()
                        == Some(graph_iri)
            }
        })
    }

    /// Extract a graph IRI from a bound `?g`. Handles the IRI-typed forms a
    /// normal query produces — `<iri>` lowered to a `Sid` (decoded against the
    /// active snapshot), a raw `Iri`, or a cross-ledger `IriMatch` — plus the
    /// late-materialized `EncodedSid`/`EncodedLit` forms a binary-index scan
    /// binds (issue #1443: `?s :p ?g . FILTER EXISTS { GRAPH ?g { … } }`), and
    /// also a plain string literal for back-compat.
    fn extract_graph_iri_from_binding(
        ctx: &ExecutionContext<'_>,
        binding: &Binding,
    ) -> Result<Option<Arc<str>>> {
        if let Some(iri) = binding.get_iri() {
            return Ok(Some(Arc::clone(iri)));
        }
        Ok(match binding {
            Binding::Sid { sid, .. } => ctx.decode_sid(sid).map(Arc::from),
            Binding::Lit {
                val: FlakeValue::String(s),
                ..
            } => Some(Arc::from(s.as_str())),
            // Late-materialized bindings from the binary index: decode against
            // the active graph view, then extract from the decoded form.
            // Defense-in-depth: as of PR-1454's audit, every upstream
            // operator (hash join, filter/EXISTS seeding, merge) materializes
            // batches before they reach either extraction call site, so no
            // known plan shape delivers an encoded binding here — but that is
            // a property of operator internals, not of this function's
            // contract, and extraction must stay total across binding kinds.
            // (Subject/string dictionaries are store-global, so decoding
            // against the outer view is sound; when extraction DOES run in
            // the non-seeded UNION/OPTIONAL merge shape it is per inner row.)
            // A predicate IRI bound in predicate position (`ex:s1 ?g ?o .
            // GRAPH ?g { … }`).
            Binding::EncodedPid { p_id } => ctx
                .binary_store()
                .and_then(|store| store.resolve_predicate_iri(*p_id))
                .map(Arc::from),
            Binding::EncodedSid { .. } | Binding::EncodedLit { .. } => {
                match crate::group_aggregate::materialize_encoded(
                    binding,
                    ctx.term_view().as_ref(),
                )? {
                    Binding::Sid { sid, .. } => ctx.decode_sid(&sid).map(Arc::from),
                    Binding::Lit {
                        val: FlakeValue::String(s),
                        ..
                    } => Some(Arc::from(s.as_str())),
                    _ => None,
                }
            }
            _ => None,
        })
    }

    /// Refuse a graph scope over a dataset that reaches `iri`, a graph the
    /// dataset does not hold, where `iri` names a graph source. A source is
    /// read only as a named graph of the query's dataset; where the query shows
    /// it reaching for one from outside (a constant graph name, or a graph
    /// variable bound when the scope reads), it is told why, with the remedy,
    /// as a query over one graph is by the scan's policy gate. Any other graph
    /// outside the dataset reads nothing, as SPARQL defines it, and so does a
    /// source that no query reads as a graph.
    ///
    /// The provider keeps each name's answer for the query, so a name costs
    /// one lookup however many batches or rows reach it, and a name that
    /// cannot be a graph source's id is never looked up.
    ///
    /// Any spelling of a source's address names it (`addressed_source`). A
    /// constant naming a source no query reads as a graph is refused with that
    /// source's own reason, as on a query over one graph; a graph variable that
    /// took such a name reads nothing for that binding.
    async fn refuse_source_outside_dataset(
        ctx: &ExecutionContext<'_>,
        iri: &str,
        bound: bool,
    ) -> Result<()> {
        let Some(provider) = ctx.r2rml_provider else {
            return Ok(());
        };
        let Some((id, _)) = crate::dataset::addressed_source(iri) else {
            return Ok(());
        };
        match provider.has_r2rml_mapping(id.as_str()).await {
            // The source may be in the dataset under another name: then the
            // name to use is the answer, not adding the source again.
            Ok(true) => Err(match Self::member_reading(ctx, id.as_str()) {
                Some(member) => crate::r2rml::policy::named_otherwise(iri, &member),
                None => crate::r2rml::policy::outside_dataset(iri),
            }),
            Ok(false) => Ok(()),
            Err(e) if bound && e.is_unreadable_graph_source() => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// The name of the dataset member (or member alias) that reads graph
    /// source `id`'s data, the first in name order when several do.
    fn member_reading(ctx: &ExecutionContext<'_>, id: &str) -> Option<Arc<str>> {
        let ds = ctx.explicit_dataset()?;
        ds.named_graphs_iter()
            .chain(ds.named_graph_aliases_iter())
            .filter(|(_, graph)| graph.may_be_mapped() && graph.ledger_id.as_ref() == id)
            .map(|(name, _)| Arc::clone(name))
            .min()
    }

    /// Whether `GRAPH <name>`, with no dataset, reads a graph source through
    /// the provider. A name that spells a source's address is asked about by
    /// the source's id (`addressed_source`), so every spelling answers alike.
    /// One that pins a time is read only as a dataset member, whose pin the
    /// query pushes, so it is refused with the remedy rather than read at
    /// another state. A name that is no address is no source.
    async fn names_mapped_source(ctx: &ExecutionContext<'_>, name: &str) -> Result<bool> {
        let Some(provider) = ctx.r2rml_provider else {
            return Ok(false);
        };
        let Some((id, pinned)) = crate::dataset::addressed_source(name) else {
            return Ok(false);
        };
        let mapped = provider.has_r2rml_mapping(id.as_str()).await?;
        if mapped && pinned {
            return Err(crate::r2rml::policy::outside_dataset(name));
        }
        Ok(mapped)
    }

    /// Execute inner patterns in a specific graph, seeded with parent row
    /// (`Some(row_idx)`) or unseeded for a whole-batch hash-join (`None`).
    async fn open_in_graph(
        &mut self,
        ctx: &ExecutionContext<'_>,
        parent_batch: &Batch,
        row_idx: Option<usize>,
        graph_iri: Arc<str>,
        bind_graph: Option<(VarId, Binding)>,
    ) -> Result<()> {
        // Cross-ledger provenance for GRAPH patterns (see `stamp_ledger_of`).
        let stamp_ledger_id = stamp_ledger_of(ctx, &graph_iri);
        // The scans inside already stamp (the dataset spans ledgers), but a
        // BIND-minted term, a VALUES cell, and a property path do not unless
        // the context arms it — and each of those lands next to stamped scan
        // output, where a raw `Sid` never unifies. Same machinery as the
        // cross-ledger SERVICE path.
        let graph_ctx = graph_scope(ctx, &graph_iri, stamp_ledger_id.as_ref(), true);
        crate::fast_path_outcome::stamp_index_scope("graph", &graph_ctx);

        // Check if this graph is backed by an R2RML mapping.
        // Prefer the precomputed set (populated in runner.rs from the query's
        // graphs), but fall back to asking the provider dynamically for the
        // no-dataset single-source path where the GRAPH IRI may differ from the
        // ledger_id.
        let is_r2rml_gs = if ctx.r2rml_graph_ids.contains(graph_iri.as_ref()) {
            true
        } else if ctx.graph_is_native(&graph_iri) {
            // A registered graph, or a graph loaded as a ledger graph: never
            // R2RML, so skip the per-graph probe.
            false
        } else {
            Self::names_mapped_source(ctx, &graph_iri).await?
        };

        // Determine which patterns to use (rewritten for R2RML or original)
        let patterns_to_execute: std::borrow::Cow<'_, [Pattern]> = if is_r2rml_gs {
            // Rewrite triple patterns to R2RML patterns, read by the source's
            // id whatever name the graph scope gave it.
            let source = ctx.source_id_for(&graph_iri);
            let mapping = r2rml_mapping_for_rewrite(ctx, &source).await?;
            let rewrite_result = rewrite_patterns_for_r2rml_source(
                ctx,
                &crate::list_view::without_list_view(&self.inner_patterns),
                &source,
                mapping.as_deref(),
                ctx.trust_fk_refs,
            )
            .await?;

            // If there are unconverted patterns in an R2RML graph source, refuse
            // with a typed error. R2RML graph sources have no ledger-backed index,
            // so an unconverted pattern (a VARIABLE predicate paired with a BOUND
            // term) would silently return empty instead of the expected matches.
            // Fail explicitly with the stable `err:r2rml/UnsupportedPattern` code.
            if rewrite_result.unconverted_count > 0 {
                return Err(r2rml_unsupported_pattern_error(
                    &graph_iri,
                    rewrite_result.unconverted_count,
                ));
            }
            // Non-lowered sub-scope patterns (property/shortest paths,
            // subqueries) whose bodies would evaluate against the R2RML source's
            // empty native index and silently return no rows — fail loudly.
            if !rewrite_result.unsupported.is_empty() {
                return Err(unsupported_subscope_error(
                    &[&graph_iri],
                    &rewrite_result.unsupported,
                ));
            }

            std::borrow::Cow::Owned(rewrite_result.patterns)
        } else {
            std::borrow::Cow::Borrowed(&self.inner_patterns)
        };

        // Build seed operator from parent row (like EXISTS/Subquery). When this
        // enumeration binds the graph variable AND the inner subplan is
        // guaranteed to bind it in every solution (`seed_graph_var`, decided at
        // plan time), seed it as an IRI term so inner occurrences of `?g` — a
        // triple position, a sub-SELECT projecting `?g` — are constrained to
        // the active graph's name instead of scanning free and being joined
        // away at merge time. Join-equivalent by construction; strictly
        // narrows the inner scan. All other shapes rely on the merge-time
        // `{?g → graph}` join below.
        //
        // Bindings cross to and from this graph encoded (an arena literal
        // carries its graph), unless one side cannot decode them.
        let crossing = crate::object_binding::ScopeCrossing::between(ctx, &graph_ctx);
        let (mut schema_vec, mut row): (Vec<VarId>, Vec<Binding>) = match row_idx {
            Some(row_idx) => {
                let mut row: Vec<Binding> = parent_batch
                    .row_view(row_idx)
                    .expect("row_idx must be valid for batch")
                    .to_vec();
                crossing.enter(&mut row)?;
                if stamp_ledger_id.is_some() {
                    // Across a ledger boundary the parent's raw `Sid`s are stamped in
                    // the requester's ledger before seeding (see `stamp_seed_row`).
                    row = crate::dataset_operator::stamp_seed_row(row, ctx);
                }
                parent_batch
                    .schema()
                    .iter()
                    .copied()
                    .zip(row)
                    .filter(|(var, _)| !self.reconcile_vars.contains(var))
                    .unzip()
            }
            None => (Vec::new(), Vec::new()),
        };
        let seed = match &bind_graph {
            Some((var, name)) if self.seed_graph_var && !parent_batch.schema().contains(var) => {
                schema_vec.push(*var);
                let mut name = vec![name.clone()];
                if stamp_ledger_id.is_some() {
                    name = crate::dataset_operator::stamp_seed_row(name, ctx);
                }
                row.append(&mut name);
                SeedOperator::from_row(Arc::from(schema_vec.into_boxed_slice()), row)
            }
            _ => SeedOperator::from_row(Arc::from(schema_vec.into_boxed_slice()), row),
        };
        let mut inner = crate::analyze::adopt(
            build_where_operators_seeded(
                Some(Box::new(seed)),
                &patterns_to_execute,
                None,
                None,
                &self.planning,
            )?,
            0,
        );

        // A reconciling merge drops rows, so a bounded block could under-read.
        if self.reconcile_vars.is_empty() {
            if let Some(budget) = self.row_budget {
                inner.set_row_budget(budget);
            }
            if let Some((ordering, k)) = &self.topk {
                inner.set_topk(ordering, *k);
            }
        }
        // Rebuild-boundary memory accounting (D1): this correlated inner subplan is
        // rebuilt per parent row and is dropped when it is exhausted, so what it
        // records (hash-join / GROUP BY / fused-dim build tables) is provably freed
        // then and released in `next_streamed`. Without the release the counter
        // grows ~N× the true one-build peak across N rebuilds and false-aborts a
        // legitimate correlated query with a typed 507.
        let mem_before = graph_ctx.mem_used();
        inner.open(&graph_ctx).await?;
        let charged = graph_ctx.mem_used() as isize - mem_before as isize;
        let parent = match row_idx {
            Some(row_idx) => ParentColumns::Row(
                self.child
                    .schema()
                    .iter()
                    .map(|var| {
                        parent_batch
                            .get(row_idx, *var)
                            .cloned()
                            .unwrap_or(Binding::Unbound)
                    })
                    .collect(),
            ),
            None => ParentColumns::HashJoin(ParentHashIndex::build(
                parent_batch,
                self.reconcile_vars[0],
                ctx,
            )?),
        };
        self.stream = Some(InnerStream {
            inner,
            graph_iri,
            arm_scan_provenance: stamp_ledger_id.is_some(),
            stamp_ledger_id,
            parent,
            bind_graph,
            crossing,
            charged,
        });
        Ok(())
    }

    /// R2RML fast path: run a concrete-IRI graph-source block once over the
    /// WHOLE parent batch (uncorrelated), so the inner R2RML scan hash-joins all
    /// parent rows in a single pass instead of re-scanning the table per parent
    /// row (which is O(parent_rows × table_rows)).
    ///
    /// Sound because an R2RML block is a pure conjunction of scans + filters
    /// (the caller has verified the source and the rewrite rejects unconvertible
    /// patterns): running it once over the batch and hash-joining on the shared
    /// variables yields exactly the per-row correlated result.
    async fn open_graph_batched(
        &mut self,
        ctx: &ExecutionContext<'_>,
        parent_batch: &Batch,
        graph_iri: Arc<str>,
    ) -> Result<()> {
        let stamp_ledger_id = stamp_ledger_of(ctx, &graph_iri);
        let graph_ctx = graph_scope(ctx, &graph_iri, stamp_ledger_id.as_ref(), false);
        crate::fast_path_outcome::stamp_index_scope("graph", &graph_ctx);

        let source = ctx.source_id_for(&graph_iri);
        let mapping = r2rml_mapping_for_rewrite(ctx, &source).await?;
        let rewrite_result = rewrite_patterns_for_r2rml_source(
            ctx,
            &crate::list_view::without_list_view(&self.inner_patterns),
            &source,
            mapping.as_deref(),
            ctx.trust_fk_refs,
        )
        .await?;
        if rewrite_result.unconverted_count > 0 {
            return Err(r2rml_unsupported_pattern_error(
                &graph_iri,
                rewrite_result.unconverted_count,
            ));
        }
        // Non-lowered sub-scope patterns (property/shortest paths, subqueries)
        // that would silently evaluate against the R2RML source's empty native
        // index — fail loudly rather than return a wrong empty result.
        if !rewrite_result.unsupported.is_empty() {
            return Err(unsupported_subscope_error(
                &[&graph_iri],
                &rewrite_result.unsupported,
            ));
        }

        // The parent batch seeds the source: encoded, unless the source scope
        // cannot decode what the outer context binds (an outer union of
        // graphs over a store the source scope does not read).
        let crossing = crate::object_binding::ScopeCrossing::between(ctx, &graph_ctx);
        let mut seed_batch = crossing.enter_batch(parent_batch)?;
        let parent = if self.reconcile_vars.is_empty() {
            ParentColumns::Carried
        } else {
            let (schema, columns, len) = seed_batch.into_parts();
            let (schema, columns): (Vec<VarId>, Vec<Vec<Binding>>) = schema
                .iter()
                .copied()
                .zip(columns)
                .filter(|(var, _)| *var != ParentRows::VAR && !self.reconcile_vars.contains(var))
                .unzip();
            seed_batch = Batch::from_parts(Arc::from(schema), columns, len)?;
            if !parent_batch.schema().is_empty() {
                seed_batch = ParentRows::number(seed_batch)?;
            }
            ParentColumns::Numbered
        };
        let seed = BatchSeedOperator::from_batch(seed_batch);
        let mut inner = crate::analyze::adopt(
            build_where_operators_seeded(
                Some(Box::new(seed)),
                &rewrite_result.patterns,
                None,
                None,
                &self.planning,
            )?,
            1,
        );
        // Forward a downstream LIMIT budget so the inner scan early-terminates
        // instead of streaming the whole table out. Correctness
        // is bounded by the outer LIMIT; a per-parent-batch budget can over-read
        // across parent batches but never under-reads.
        // A reconciling merge drops rows, so a bounded block could under-read.
        if self.reconcile_vars.is_empty() {
            if let Some(budget) = self.row_budget {
                inner.set_row_budget(budget);
            }
            if let Some((ordering, k)) = &self.topk {
                inner.set_topk(ordering, *k);
            }
        }
        // Rebuild-boundary memory accounting (D1): this correlated inner subplan is
        // rebuilt per parent batch and is dropped when it is exhausted, so what it
        // records (hash-join / GROUP BY / fused-dim / parent-lookup builds) is
        // provably freed then and released in `close_batched`. Count only what it
        // records during its own calls: the operators above run between calls.
        let mem_before = graph_ctx.mem_used();
        inner.open(&graph_ctx).await?;
        let charged = graph_ctx.mem_used() as isize - mem_before as isize;
        self.stream = Some(InnerStream {
            inner,
            graph_iri,
            stamp_ledger_id,
            arm_scan_provenance: false,
            parent,
            bind_graph: None,
            crossing,
            charged,
        });
        Ok(())
    }

    /// The executions that answer the whole of `parent_batch` at once, one per
    /// graph, or `None` when the block runs per parent row.
    ///
    /// Only in a dataset that spans ledgers, over named graphs the caller
    /// loaded as ledger graphs, and for a conjunctive block
    /// ([`Self::conjunctive`]). Seeded with the whole batch, each inner row
    /// carries its parent row as the per-row seed carries it, so a FILTER or
    /// BIND reading an outer variable reads that row's value either way, and
    /// a triple, FILTER, BIND or VALUES answers each seeded row from that row
    /// alone: the block over the batch answers what it answers over each row
    /// in turn, in another order. The inner join then probes the batch's
    /// subjects together through the member's index, where the per-row block
    /// plans, opens and reads a leaflet per row.
    ///
    /// `GRAPH <iri>` runs once over a named graph; an unbound `GRAPH ?g` once
    /// per named graph. A `?g` the parent rows bind stays per row.
    fn batch_work(
        &self,
        ctx: &ExecutionContext<'_>,
        parent_batch: &Batch,
        graph_name: &GraphName,
    ) -> Option<std::collections::VecDeque<GraphWork>> {
        if !self.conjunctive {
            return None;
        }
        let ds = ctx
            .explicit_dataset()
            .filter(|ds| ds.spans_multiple_ledgers())?;
        let native = |iri: &str| ctx.graph_is_native(iri) && !ctx.r2rml_graph_ids.contains(iri);
        let work = |graph_iri: Arc<str>, bind_graph: Option<(VarId, Binding)>| GraphWork {
            row_idx: 0,
            graph_iri,
            bind_graph,
            unreadable_is_empty: false,
            mode: WorkMode::WholeBatch,
        };
        match graph_name {
            GraphName::Iri(iri) => {
                // Not in the dataset: the per-row path says whether that is no
                // output or a graph source to refuse.
                (ds.has_named_graph(iri) && native(iri))
                    .then(|| std::iter::once(work(iri.clone(), None)).collect())
            }
            GraphName::Var(var) => {
                if parent_batch.schema().contains(var) {
                    return None;
                }
                let iris = ds.named_graph_iris();
                iris.iter().all(|iri| native(iri)).then(|| {
                    iris.into_iter()
                        .map(|iri| {
                            let name = ctx.iri_binding(&iri);
                            work(iri, Some((*var, name)))
                        })
                        .collect()
                })
            }
        }
    }

    /// Run the block in `graph_iri` once over the whole `parent_batch`
    /// ([`Self::batch_work`]), seeded with the batch as the per-row path seeds
    /// a row: decoded where the scope cannot decode it, stamped in the outer
    /// scope's ledger, and with the graph variable bound when the block always
    /// binds it. The seed holds only the parent columns the block reads, and
    /// each seeded row its index in `parent_batch` ([`ParentRows`]), so the
    /// parent's columns leave as they came in.
    async fn open_batch_in_graph(
        &mut self,
        ctx: &ExecutionContext<'_>,
        parent_batch: &Batch,
        graph_iri: Arc<str>,
        bind_graph: Option<(VarId, Binding)>,
    ) -> Result<()> {
        let stamp_ledger_id = stamp_ledger_of(ctx, &graph_iri);
        let graph_ctx = graph_scope(ctx, &graph_iri, stamp_ledger_id.as_ref(), true);
        crate::fast_path_outcome::stamp_index_scope("graph", &graph_ctx);
        let crossing = crate::object_binding::ScopeCrossing::between(ctx, &graph_ctx);
        // The seed holds the parent columns the block reads, entered and
        // stamped for its scope; every parent column leaves from the parent
        // batch (`next_streamed`), so the others need not ride through the
        // block's joins.
        let inner_patterns = &self.inner_patterns;
        let block_vars = self.block_vars.get_or_insert_with(|| {
            let mut vars: Vec<VarId> = Vec::new();
            for v in inner_patterns.iter().flat_map(Pattern::referenced_vars) {
                if !vars.contains(&v) {
                    vars.push(v);
                }
            }
            vars
        });
        let len = parent_batch.len();
        let mut schema = Vec::new();
        let mut columns = Vec::new();
        for (i, var) in parent_batch.schema().iter().enumerate() {
            if block_vars.contains(var) && !self.reconcile_vars.contains(var) {
                if let Some(column) = parent_batch.column_by_idx(i) {
                    let mut column = column.to_vec();
                    crossing.enter(&mut column)?;
                    schema.push(*var);
                    columns.push(column);
                }
            }
        }
        if let Some((var, name)) = bind_graph
            .as_ref()
            .filter(|(var, _)| self.seed_graph_var && !parent_batch.schema().contains(var))
        {
            schema.push(*var);
            columns.push(vec![name.clone(); len]);
        }
        let mut seed = Batch::from_parts(Arc::from(schema), columns, len)?;
        if stamp_ledger_id.is_some() {
            seed = crate::dataset_operator::stamp_seed_batch(seed, ctx)?;
        }
        if !parent_batch.schema().is_empty() {
            seed = ParentRows::number(seed)?;
        }
        let mut inner = crate::analyze::adopt(
            build_where_operators_seeded(
                Some(Box::new(BatchSeedOperator::from_batch(seed))),
                &self.inner_patterns,
                None,
                None,
                &self.planning,
            )?,
            0,
        );
        // A reconciling merge drops rows, so a bounded block could under-read.
        if self.reconcile_vars.is_empty() {
            if let Some(budget) = self.row_budget {
                inner.set_row_budget(budget);
            }
            if let Some((ordering, k)) = &self.topk {
                inner.set_topk(ordering, *k);
            }
        }
        // Rebuild-boundary memory accounting, as on the per-row path: the
        // subplan's builds are freed when it is exhausted.
        let mem_before = graph_ctx.mem_used();
        inner.open(&graph_ctx).await?;
        let charged = graph_ctx.mem_used() as isize - mem_before as isize;
        self.stream = Some(InnerStream {
            inner,
            graph_iri,
            arm_scan_provenance: stamp_ledger_id.is_some(),
            stamp_ledger_id,
            parent: ParentColumns::Numbered,
            bind_graph,
            crossing,
            charged,
        });
        Ok(())
    }

    /// The next non-empty batch of the open inner subplan, in this operator's
    /// schema, or `None` once it is exhausted (it is then closed and its charge
    /// released) or when none is open.
    async fn next_streamed(&mut self, ctx: &ExecutionContext<'_>) -> Result<Option<Batch>> {
        let parent_len = self.child.schema().len();
        loop {
            let Some(st) = self.stream.as_mut() else {
                return Ok(None);
            };
            let graph_ctx = graph_scope(
                ctx,
                &st.graph_iri,
                st.stamp_ledger_id.as_ref(),
                st.arm_scan_provenance,
            );
            let mem_before = graph_ctx.mem_used();
            let next = st.inner.next_batch(&graph_ctx).await;
            st.charged += graph_ctx.mem_used() as isize - mem_before as isize;
            graph_ctx.check_cancelled()?;
            let Some(batch) = next? else {
                if let Some(mut st) = self.stream.take() {
                    st.inner.close();
                    ctx.release(st.charged.max(0) as usize);
                }
                return Ok(None);
            };
            if batch.is_empty() {
                continue;
            }
            // Stamp cross-ledger provenance before merging so the formatter
            // decodes SIDs against this graph's home ledger (see `open_in_graph`).
            // Only the columns the block bound: the parent's entered stamped
            // (`stamp_seed_row`), and a literal of theirs is in the outer
            // scope's terms already, which stamping would re-code as the
            // member's.
            let batch = match &st.stamp_ledger_id {
                Some(ledger_id) => {
                    let parent = self.child.schema();
                    crate::dataset_operator::stamp_bound_columns(
                        batch,
                        ledger_id,
                        &graph_ctx,
                        |var| var != ParentRows::VAR && !parent.contains(&var),
                    )?
                }
                None => batch,
            };
            // Only the columns this scope binds leave through the crossing; the
            // parent columns keep the outer graph's handles. A neutral scope's
            // columns leaving for a scope that holds the primary ledger's own
            // terms are brought into them.
            let crossing = &st.crossing;
            let mut entry = crate::dataset_operator::ScopeEntry::of(ctx);
            // An enumerated `GRAPH ?g` run over the whole batch: the
            // `{?g → graph}` binding joins the inner solutions, as on the
            // per-row path below.
            let batch = match (&st.parent, st.bind_graph.as_ref()) {
                (ParentColumns::Row(_), _) => batch,
                (_, Some((gvar, name))) if batch.schema().contains(gvar) => {
                    let mut keep = Vec::with_capacity(batch.len());
                    for row in 0..batch.len() {
                        let inner = batch.get(row, *gvar);
                        keep.push(Self::joins_graph(&graph_ctx, inner, name, &st.graph_iri)?);
                    }
                    match batch.filter_rows(&keep) {
                        Some(batch) => batch,
                        None => continue,
                    }
                }
                _ => batch,
            };
            if self.schema.is_empty() && !matches!(st.parent, ParentColumns::Row(_)) {
                return Ok(Some(Batch::empty_schema_with_len(batch.len())));
            }
            let out = match &st.parent {
                // The inner output carries the parent columns (threaded
                // through the multi-row seed) plus the new vars.
                ParentColumns::Carried => {
                    let mut out = crossing.leave_batch(batch, &self.schema, parent_len)?;
                    if let Some((gvar, name)) = st.bind_graph.as_ref() {
                        let rows = out.len();
                        let (schema, mut columns, len) = out.into_parts();
                        if let Some(i) = schema.iter().position(|v| v == gvar) {
                            columns[i] = vec![name.clone(); rows];
                        }
                        out = Batch::from_parts(schema, columns, len)?;
                    }
                    let (schema, columns, len) = out.into_parts();
                    let columns = columns.into_iter().map(|col| entry.column(col)).collect();
                    Batch::from_parts(schema, columns, len)?
                }
                // Each row's parent columns are its parent row's, read from
                // the parent batch as the per-row path copies its parent row;
                // the block's own columns leave through the crossing.
                ParentColumns::Numbered => {
                    let parent_batch = self.parent_batch.as_ref().ok_or_else(|| {
                        crate::error::QueryError::Internal(
                            "a batched GRAPH block streams without its parent batch".to_string(),
                        )
                    })?;
                    let rows = if parent_len == 0 {
                        Vec::new()
                    } else {
                        ParentRows::of(&batch)?
                    };
                    let n = batch.len();
                    // The inner columns move out (each is read once below),
                    // rather than being cloned.
                    let (inner_schema, mut inner_columns, _) = batch.into_parts();
                    let mut take = |var: VarId| {
                        inner_schema
                            .iter()
                            .position(|v| *v == var)
                            .map(|i| std::mem::take(&mut inner_columns[i]))
                    };
                    let leave_owned = |col: Vec<Binding>| -> Result<Vec<Binding>> {
                        if crossing.leaves_unchanged() {
                            return Ok(col);
                        }
                        col.into_iter().map(|b| crossing.leave(b)).collect()
                    };
                    let missing = || {
                        crate::error::QueryError::Internal(
                            "a batched GRAPH block's row names no parent row".to_string(),
                        )
                    };
                    let mut kept: Vec<usize> = (0..n).collect();
                    let mut reconciled: Vec<(usize, Vec<Binding>)> = Vec::new();
                    for (i, var) in self.schema.iter().take(parent_len).enumerate() {
                        if !self.reconcile_vars.contains(var) {
                            continue;
                        }
                        let values = match take(*var) {
                            Some(col) => leave_owned(col)?,
                            None => vec![Binding::Unbound; n],
                        };
                        reconciled.push((i, values));
                    }
                    for (i, values) in &mut reconciled {
                        let parent_col = parent_batch.column_by_idx(*i).ok_or_else(missing)?;
                        let mut joined = Vec::with_capacity(kept.len());
                        for &at in &kept {
                            let parent = parent_col.get(rows[at]).ok_or_else(missing)?;
                            if join_value(&mut values[at], Some(parent), ctx)? {
                                joined.push(at);
                            }
                        }
                        kept = joined;
                    }
                    if kept.is_empty() {
                        continue;
                    }
                    let columns = self
                        .schema
                        .iter()
                        .enumerate()
                        .map(|(i, var)| {
                            Ok(
                                if let Some((_, values)) =
                                    reconciled.iter_mut().find(|(col, _)| *col == i)
                                {
                                    entry.column(
                                        kept.iter()
                                            .map(|&at| {
                                                std::mem::replace(&mut values[at], Binding::Unbound)
                                            })
                                            .collect(),
                                    )
                                } else if i < parent_len {
                                    let parent =
                                        parent_batch.column_by_idx(i).ok_or_else(missing)?;
                                    // What the parent row left unbound (a VALUES
                                    // `UNDEF`, a branch that doesn't bind it), the
                                    // block may bind: the join takes the block's
                                    // term, which leaves as its own columns do.
                                    let mut bound_here = take(*var);
                                    kept.iter()
                                        .map(|&at| {
                                            let row = rows[at];
                                            match (parent.get(row), bound_here.as_mut()) {
                                                (Some(Binding::Unbound), Some(col)) => {
                                                    let b = crossing.leave(std::mem::replace(
                                                        &mut col[at],
                                                        Binding::Unbound,
                                                    ))?;
                                                    Ok(entry.binding(b))
                                                }
                                                (Some(b), _) => Ok(b.clone()),
                                                (None, _) => Err(missing()),
                                            }
                                        })
                                        .collect::<Result<Vec<Binding>>>()?
                                } else if let Some((_, name)) =
                                    st.bind_graph.as_ref().filter(|(gvar, _)| gvar == var)
                                {
                                    vec![name.clone(); kept.len()]
                                } else {
                                    match take(*var) {
                                        Some(mut col) => {
                                            let vals = if kept.len() == n {
                                                col
                                            } else {
                                                kept.iter()
                                                    .map(|&at| {
                                                        std::mem::replace(
                                                            &mut col[at],
                                                            Binding::Unbound,
                                                        )
                                                    })
                                                    .collect()
                                            };
                                            entry.column(leave_owned(vals)?)
                                        }
                                        None => vec![Binding::Unbound; kept.len()],
                                    }
                                },
                            )
                        })
                        .collect::<Result<Vec<Vec<Binding>>>>()?;
                    Batch::from_parts(self.schema.clone(), columns, kept.len())?
                }
                // Unseeded once-per-batch run: hash-join inner rows against
                // `parent_batch` on `self.reconcile_vars`.
                ParentColumns::HashJoin(index) => {
                    let parent_batch = self.parent_batch.as_ref().ok_or_else(|| {
                        crate::error::QueryError::Internal(
                            "an unseeded GRAPH block streams without its parent batch".to_string(),
                        )
                    })?;
                    let n = batch.len();
                    let (inner_schema, mut inner_columns, _) = batch.into_parts();
                    let mut take = |var: VarId| {
                        inner_schema
                            .iter()
                            .position(|v| *v == var)
                            .map(|i| std::mem::take(&mut inner_columns[i]))
                    };
                    let leave_owned = |col: Vec<Binding>| -> Result<Vec<Binding>> {
                        if crossing.leaves_unchanged() {
                            return Ok(col);
                        }
                        col.into_iter().map(|b| crossing.leave(b)).collect()
                    };
                    let missing = || {
                        crate::error::QueryError::Internal(
                            "parent column missing during GRAPH hash-join".to_string(),
                        )
                    };
                    // Leave reconciled columns once per inner batch, in
                    // `self.reconcile_vars` order (index 0 is `index`'s key).
                    let mut reconciled: Vec<(usize, Vec<Binding>)> =
                        Vec::with_capacity(self.reconcile_vars.len());
                    for var in &self.reconcile_vars {
                        let col_idx = self
                            .schema
                            .iter()
                            .take(parent_len)
                            .position(|v| v == var)
                            .ok_or_else(missing)?;
                        let values = match take(*var) {
                            Some(col) => leave_owned(col)?,
                            None => vec![Binding::Unbound; n],
                        };
                        reconciled.push((col_idx, values));
                    }
                    let mut pairs: Vec<(usize, usize)> = Vec::new();
                    for at in 0..n {
                        let key_val = &reconciled[0].1[at];
                        let all_parents;
                        let matched_parents;
                        let candidates: Box<dyn Iterator<Item = usize> + '_> =
                            if matches!(key_val, Binding::Unbound | Binding::Poisoned) {
                                all_parents = 0..parent_batch.len();
                                Box::new(all_parents)
                            } else {
                                let key = reconcile_key(key_val, ctx)?;
                                matched_parents = index.by_key.get(&key);
                                Box::new(
                                    matched_parents
                                        .into_iter()
                                        .flat_map(|rows| rows.iter().copied())
                                        .chain(index.unbound.iter().copied()),
                                )
                            };
                        for p_row in candidates {
                            let mut ok = true;
                            for (col_idx, values) in &reconciled[1..] {
                                let parent_col =
                                    parent_batch.column_by_idx(*col_idx).ok_or_else(missing)?;
                                let mut val = values[at].clone();
                                if !join_value(&mut val, parent_col.get(p_row), ctx)? {
                                    ok = false;
                                    break;
                                }
                            }
                            if ok {
                                pairs.push((p_row, at));
                            }
                        }
                    }
                    if pairs.is_empty() {
                        continue;
                    }
                    if self.schema.is_empty() {
                        return Ok(Some(Batch::empty_schema_with_len(pairs.len())));
                    }
                    let columns = self
                        .schema
                        .iter()
                        .enumerate()
                        .map(|(i, var)| {
                            Ok(
                                if let Some((_, values)) =
                                    reconciled.iter().find(|(col, _)| *col == i)
                                {
                                    let parent_col =
                                        parent_batch.column_by_idx(i).ok_or_else(missing)?;
                                    pairs
                                        .iter()
                                        .map(|&(p_row, at)| {
                                            let p = &parent_col[p_row];
                                            if matches!(p, Binding::Unbound | Binding::Poisoned) {
                                                entry.binding(values[at].clone())
                                            } else {
                                                p.clone()
                                            }
                                        })
                                        .collect()
                                } else if i < parent_len {
                                    let parent_col =
                                        parent_batch.column_by_idx(i).ok_or_else(missing)?;
                                    pairs
                                        .iter()
                                        .map(|&(p_row, _)| parent_col[p_row].clone())
                                        .collect()
                                } else if let Some((_, name)) =
                                    st.bind_graph.as_ref().filter(|(gvar, _)| gvar == var)
                                {
                                    vec![name.clone(); pairs.len()]
                                } else {
                                    match take(*var) {
                                        Some(col) => {
                                            let col = entry.column(leave_owned(col)?);
                                            pairs.iter().map(|&(_, at)| col[at].clone()).collect()
                                        }
                                        None => vec![Binding::Unbound; pairs.len()],
                                    }
                                },
                            )
                        })
                        .collect::<Result<Vec<Vec<Binding>>>>()?;
                    Batch::from_parts(self.schema.clone(), columns, pairs.len())?
                }
                // Per row: each inner solution joins the parent row.
                ParentColumns::Row(parent_row) => {
                    // SPARQL algebra: the `{?g → graph}` binding is JOINED with
                    // the inner solutions. A row whose inner `?g` is bound to a
                    // different term than the active graph's name is incompatible
                    // and is dropped — never overwritten (W3C graph-optional /
                    // graph-variable-join). Runs only when the enumeration binds a
                    // graph var the inner body actually carries; when the value
                    // was seeded (`seed_graph_var`) it short-circuits on the
                    // seeded binding itself (`joins_graph`).
                    let mut kept: Vec<usize> = Vec::with_capacity(batch.len());
                    for row in 0..batch.len() {
                        let keep = match &st.bind_graph {
                            Some((gvar, name)) => {
                                let inner = batch.get(row, *gvar);
                                Self::joins_graph(&graph_ctx, inner, name, &st.graph_iri)?
                            }
                            None => true,
                        };
                        if keep {
                            kept.push(row);
                        }
                    }
                    // The parent columns left out of the seed join here.
                    let mut reconciled = Vec::new();
                    for (i, var) in self.schema.iter().take(parent_len).enumerate() {
                        if !self.reconcile_vars.contains(var) {
                            continue;
                        }
                        let values = match batch.column(*var) {
                            Some(col) => crossing.leave_column(col, None)?,
                            None => vec![Binding::Unbound; batch.len()],
                        };
                        reconciled.push((i, values));
                    }
                    for (i, values) in &mut reconciled {
                        let mut joined = Vec::with_capacity(kept.len());
                        for &row in &kept {
                            if join_value(&mut values[row], Some(&parent_row[*i]), ctx)? {
                                joined.push(row);
                            }
                        }
                        kept = joined;
                    }
                    if kept.is_empty() {
                        continue;
                    }
                    if self.schema.is_empty() {
                        return Ok(Some(Batch::empty_schema_with_len(kept.len())));
                    }
                    let columns =
                        self.schema
                            .iter()
                            .enumerate()
                            .map(|(i, var)| {
                                Ok(
                                    if let Some((_, values)) =
                                        reconciled.iter().find(|(col, _)| *col == i)
                                    {
                                        entry.column(
                                            kept.iter().map(|&row| values[row].clone()).collect(),
                                        )
                                    } else if i < parent_len {
                                        match (&parent_row[i], batch.column(*var)) {
                                            // What the parent row left unbound, the
                                            // block may bind: the join takes the
                                            // block's term, which leaves as its own
                                            // columns do.
                                            (Binding::Unbound, Some(col)) => entry
                                                .column(crossing.leave_column(col, Some(&kept))?),
                                            // Copy the parent binding into every row.
                                            (parent, _) => vec![parent.clone(); kept.len()],
                                        }
                                    } else if let Some((_, name)) =
                                        st.bind_graph.as_ref().filter(|(gvar, _)| gvar == var)
                                    {
                                        // Bind ?g to the graph name as an IRI term (SPARQL
                                        // requires an IRI, not a string literal). The inner
                                        // subplan was seeded with the same value, so this is
                                        // consistent with — not an overwrite of — any inner
                                        // occurrence of the variable.
                                        vec![name.clone(); kept.len()]
                                    } else {
                                        match batch.column(*var) {
                                            Some(col) => entry
                                                .column(crossing.leave_column(col, Some(&kept))?),
                                            None => vec![Binding::Unbound; kept.len()],
                                        }
                                    },
                                )
                            })
                            .collect::<Result<Vec<Vec<Binding>>>>()?;
                    Batch::new(self.schema.clone(), columns)?
                }
            };
            return Ok(Some(out));
        }
    }
}

/// Decode any late-materialized `EncodedSid`/`EncodedLit` before keying so a
/// decoded IRI and an `EncodedSid` for the same IRI produce the same key.
fn reconcile_key(
    binding: &Binding,
    ctx: &ExecutionContext<'_>,
) -> Result<crate::group_aggregate::GroupKeyOwned> {
    let decoded = crate::group_aggregate::materialize_encoded(binding, ctx.term_view().as_ref())?;
    term_key(&decoded, ctx)
}

/// Joins a block's `value` with the `parent`'s for the same variable: `false`
/// when both are bound to different terms, otherwise `value` ends up holding
/// whichever side is bound.
pub(crate) fn join_value(
    value: &mut Binding,
    parent: Option<&Binding>,
    ctx: &ExecutionContext<'_>,
) -> Result<bool> {
    let Some(parent) = parent else {
        return Ok(true);
    };
    if matches!(parent, Binding::Unbound | Binding::Poisoned) {
        return Ok(true);
    }
    if !matches!(value, Binding::Unbound | Binding::Poisoned)
        && value != parent
        && reconcile_key(value, ctx)? != reconcile_key(parent, ctx)?
    {
        return Ok(false);
    }
    *value = parent.clone();
    Ok(true)
}

/// The ledger a `GRAPH` scope over `graph_iri` stamps its rows with: the
/// ledger of that named graph, when the dataset spans ledgers.
///
/// Inside a `GRAPH <iri> { .. }` scope only one graph is active, so the inner
/// `DatasetOperator`'s check of the *active* graphs never asks it to stamp,
/// and a scan there would emit `Binding::Sid`s coded in that graph's ledger,
/// which a reader outside decodes in the primary's. Stamping the scope's rows
/// with their ledger makes them `Binding::IriMatch`es, as a union of ledgers'
/// default graphs makes its members' rows; the scope reads its members
/// decoded (eager), since `stamp_provenance` cannot decode an encoded id.
fn stamp_ledger_of(ctx: &ExecutionContext<'_>, graph_iri: &str) -> Option<Arc<str>> {
    match &ctx.dataset {
        Some(ds) if ds.spans_multiple_ledgers() => {
            ds.named_graph(graph_iri).map(|g| Arc::clone(&g.ledger_id))
        }
        _ => None,
    }
}

/// The context a `GRAPH` scope over `graph_iri` runs in. A scope that stamps
/// its rows (`stamp_ledger_id`, see [`stamp_ledger_of`]) holds neutral
/// bindings: it reads its members decoded, through no store of the outer
/// scope's (whose ids name another ledger's terms), and, when `arm`, stamps
/// what its own scans and minted terms bind.
fn graph_scope<'a>(
    ctx: &ExecutionContext<'a>,
    graph_iri: &Arc<str>,
    stamp_ledger_id: Option<&Arc<str>>,
    arm: bool,
) -> ExecutionContext<'a> {
    let mut graph_ctx = ctx.with_active_graph(Arc::clone(graph_iri));
    if let Some(ledger_id) = stamp_ledger_id {
        graph_ctx.eager_materialization = true;
        graph_ctx.drop_binary_store();
        if arm {
            graph_ctx.scan_provenance_ledger = Some(Arc::clone(ledger_id));
        }
    }
    graph_ctx
}

/// The required triple pattern of a GRAPH block that best narrows a probe:
/// a top-level triple with a bound predicate, preferring a bound subject, then
/// a bound object. Triple-term and `rdf:reifies` patterns read their own lanes.
fn probe_pattern(patterns: &[Pattern]) -> Option<&TriplePattern> {
    patterns
        .iter()
        .filter_map(|p| match p {
            Pattern::Triple(tp) => Some(tp),
            _ => None,
        })
        .filter(|tp| match &tp.p {
            Ref::Sid(p) => !fluree_db_core::is_rdf_reifies(p),
            _ => false,
        })
        .filter(|tp| !matches!(tp.o, Term::Value(FlakeValue::TripleTerm(_))))
        .max_by_key(|tp| u8::from(matches!(tp.s, Ref::Sid(_))) * 2 + u8::from(!tp.o.is_var()))
}

#[async_trait]
impl Operator for GraphOperator {
    fn plan_children(&self) -> Vec<crate::plan_node::PlanChild<'_>> {
        vec![crate::plan_node::PlanChild::child(self.child.as_ref())]
    }
    fn children_mut(&mut self) -> Vec<&mut crate::operator::BoxedOperator> {
        vec![&mut self.child]
    }
    fn schema(&self) -> &[VarId] {
        &self.schema
    }

    fn set_row_budget(&mut self, budget: usize) {
        // Record the budget and thread it into the per-parent-batch inner subplan
        // (see the execute helpers). Do NOT forward to `self.child`: the child
        // produces parent rows that seed the correlated inner execution, which is
        // not row-preserving, so it must still yield every row the inner needs.
        self.row_budget = Some(budget);
    }

    fn set_topk(&mut self, ordering: &[SortSpec], k: usize) {
        // Record the top-k directive; threaded into the per-parent inner subplan
        // (like `row_budget`). NOT forwarded to `self.child` (the parent seed is
        // not the scan). Per-partition top-k is sound (see the field doc).
        self.topk = Some((ordering.to_vec(), k));
    }

    async fn open(&mut self, ctx: &ExecutionContext<'_>) -> Result<()> {
        self.child.open(ctx).await?;
        self.state = OperatorState::Open;
        self.pooled_hits = self.primed_hits.take();
        self.stream = None;
        self.work.clear();
        self.parent_batch = None;
        Ok(())
    }

    async fn next_batch(&mut self, ctx: &ExecutionContext<'_>) -> Result<Option<Batch>> {
        if self.state != OperatorState::Open {
            return Ok(None);
        }

        // Clone graph_name to avoid borrow conflicts when queueing executions
        let graph_name = self.graph_name.clone();

        loop {
            // The open inner subplan's next batch.
            if let Some(batch) = self.next_streamed(ctx).await? {
                return Ok(Some(batch));
            }
            // Then the next queued execution for the current parent batch.
            if let Some(work) = self.work.pop_front() {
                let parent_batch = self
                    .parent_batch
                    .take()
                    .expect("queued GRAPH work has its parent batch");
                let opened = match work.mode {
                    WorkMode::WholeBatch => {
                        self.open_batch_in_graph(
                            ctx,
                            &parent_batch,
                            work.graph_iri,
                            work.bind_graph,
                        )
                        .await
                    }
                    WorkMode::HashJoin => {
                        self.open_in_graph(
                            ctx,
                            &parent_batch,
                            None,
                            work.graph_iri,
                            work.bind_graph,
                        )
                        .await
                    }
                    WorkMode::PerRow => {
                        self.open_in_graph(
                            ctx,
                            &parent_batch,
                            Some(work.row_idx),
                            work.graph_iri,
                            work.bind_graph,
                        )
                        .await
                    }
                };
                self.parent_batch = Some(parent_batch);
                match opened {
                    Err(e) if work.unreadable_is_empty && e.is_unreadable_graph_source() => {}
                    opened => opened?,
                }
                continue;
            }

            // Get next batch from child
            let parent_batch = match self.child.next_batch(ctx).await? {
                Some(b) if !b.is_empty() => b,
                Some(_) => continue, // Skip empty batches
                None => {
                    self.state = OperatorState::Exhausted;
                    return Ok(None);
                }
            };

            // A conjunctive block over native graphs of a dataset that spans
            // ledgers runs once per graph over the whole batch.
            if let Some(work) = self.batch_work(ctx, &parent_batch, &graph_name) {
                if !work.is_empty() {
                    self.work = work;
                    self.parent_batch = Some(parent_batch);
                }
                continue;
            }

            // Fast path: a concrete-IRI R2RML graph source in single-db mode.
            // Run the whole parent batch through ONE uncorrelated scan so the
            // inner R2RML hash join joins all parent rows at once, instead of
            // re-scanning the table per parent row.
            if ctx.explicit_dataset().is_none() {
                if let GraphName::Iri(iri) = &graph_name {
                    let is_user_graph = ctx.single_db_user_graph_id(iri).is_some();
                    let is_alias = ctx.single_db_names_default_graph(iri);
                    let is_r2rml_gs = !is_user_graph
                        && !is_alias
                        && if ctx.r2rml_graph_ids.contains(iri.as_ref()) {
                            true
                        } else {
                            Self::names_mapped_source(ctx, iri).await?
                        };
                    if is_r2rml_gs {
                        self.open_graph_batched(ctx, &parent_batch, iri.clone())
                            .await?;
                        self.parent_batch = Some(parent_batch);
                        continue;
                    }
                }
            }

            // When the remaining seed (after withholding `reconcile_vars`)
            // shares no variable with the block, nothing narrows it per row:
            // run the block once per parent batch (per graph) and hash-join
            // its rows on `reconcile_vars`.
            let unseeded_hash_join = parent_batch.len() > 1
                && !self.reconcile_vars.is_empty()
                && !matches!(&graph_name, GraphName::Var(v) if parent_batch.schema().contains(v))
                && {
                    let inner_patterns = &self.inner_patterns;
                    let block_vars = self.block_vars.get_or_insert_with(|| {
                        let mut vars: Vec<VarId> = Vec::new();
                        for v in inner_patterns.iter().flat_map(Pattern::referenced_vars) {
                            if !vars.contains(&v) {
                                vars.push(v);
                            }
                        }
                        vars
                    });
                    parent_batch
                        .schema()
                        .iter()
                        .filter(|v| !self.reconcile_vars.contains(v))
                        .all(|v| !block_vars.contains(v))
                };

            // A concrete graph is a dataset member, or not, for every row alike:
            // look it up once per batch.
            let iri_in_dataset = match (&graph_name, ctx.explicit_dataset()) {
                (GraphName::Iri(iri), Some(ds)) => {
                    let held = ds.has_named_graph(iri);
                    if !held {
                        Self::refuse_source_outside_dataset(ctx, iri, false).await?;
                    }
                    held
                }
                _ => false,
            };

            // Queue each parent row's executions (run one at a time, streaming),
            // or one unseeded hash-join execution per graph when unseeded.
            let mut work: std::collections::VecDeque<GraphWork> = std::collections::VecDeque::new();
            let mode = if unseeded_hash_join {
                WorkMode::HashJoin
            } else {
                WorkMode::PerRow
            };
            let row_count = if unseeded_hash_join {
                1
            } else {
                parent_batch.len()
            };
            for row_idx in 0..row_count {
                match &graph_name {
                    GraphName::Iri(iri) => {
                        // Concrete graph: run inner patterns in that graph
                        // If graph doesn't exist in dataset → empty result
                        if ctx.explicit_dataset().is_some() {
                            if iri_in_dataset {
                                work.push_back(GraphWork {
                                    row_idx,
                                    graph_iri: iri.clone(),
                                    bind_graph: None,
                                    unreadable_is_empty: false,
                                    mode,
                                });
                            }
                            // else: graph not found → no output for this row
                        } else {
                            // Single-db: a registered user graph, a name of
                            // the default graph (`single_db_names_default_graph`),
                            // or an R2RML graph source.
                            ctx.refuse_dropped_graph(iri)?;
                            let is_user_graph = ctx.single_db_user_graph_id(iri).is_some();
                            let is_alias = ctx.single_db_names_default_graph(iri);
                            let is_r2rml_gs = !is_user_graph
                                && !is_alias
                                && if ctx.r2rml_graph_ids.contains(iri.as_ref()) {
                                    true
                                } else {
                                    Self::names_mapped_source(ctx, iri).await?
                                };

                            if is_user_graph || is_alias || is_r2rml_gs {
                                work.push_back(GraphWork {
                                    row_idx,
                                    graph_iri: iri.clone(),
                                    bind_graph: None,
                                    unreadable_is_empty: false,
                                    mode,
                                });
                            }
                        }
                    }
                    GraphName::Var(var) => {
                        // Check if ?g is already bound in parent row
                        if let Some(binding) = parent_batch.get(row_idx, *var) {
                            if let Some(bound_iri) =
                                Self::extract_graph_iri_from_binding(ctx, binding)?
                            {
                                // ?g already bound: use only that graph, read by
                                // its member's own name, which another spelling
                                // of that name resolves to once here rather than
                                // at every scan inside.
                                if let Some(ds) = ctx.explicit_dataset() {
                                    match ds.member_name(&bound_iri) {
                                        // A member the caller reads itself.
                                        Some(member) if self.skip_members.contains(&member) => {}
                                        Some(member) => work.push_back(GraphWork {
                                            row_idx,
                                            graph_iri: member,
                                            bind_graph: None,
                                            unreadable_is_empty: false,
                                            mode,
                                        }),
                                        // Not a member: no output, unless it
                                        // names a graph source.
                                        None => {
                                            Self::refuse_source_outside_dataset(
                                                ctx, &bound_iri, true,
                                            )
                                            .await?;
                                        }
                                    }
                                } else {
                                    // Single-db: same resolution as the concrete arm,
                                    // except for an IRI the data supplied that names a
                                    // graph source no query reads as a graph. A
                                    // constant naming it is refused; here it is a graph
                                    // outside the dataset, so this binding yields no
                                    // rows (SPARQL's answer) and the query goes on.
                                    let is_user_graph =
                                        ctx.single_db_user_graph_id(&bound_iri).is_some();
                                    let is_alias = ctx.single_db_names_default_graph(&bound_iri);
                                    let is_r2rml_gs = !is_user_graph
                                        && !is_alias
                                        && if ctx.r2rml_graph_ids.contains(bound_iri.as_ref()) {
                                            true
                                        } else {
                                            match Self::names_mapped_source(ctx, &bound_iri).await {
                                                Err(e) if e.is_unreadable_graph_source() => false,
                                                probed => probed?,
                                            }
                                        };

                                    if is_user_graph || is_alias || is_r2rml_gs {
                                        work.push_back(GraphWork {
                                            row_idx,
                                            graph_iri: bound_iri,
                                            bind_graph: None,
                                            // An empty mapping surfaces only when the
                                            // rewrite compiles it, as the work opens.
                                            unreadable_is_empty: is_r2rml_gs,
                                            mode,
                                        });
                                    }
                                }
                            }
                            // else: binding exists but isn't a string IRI → no output
                        } else {
                            // ?g unbound: iterate ALL named graphs, bind ?g
                            if let Some(ds) = ctx.explicit_dataset() {
                                for iri in ds.named_graph_iris() {
                                    if self.skip_members.contains(&iri) {
                                        continue;
                                    }
                                    work.push_back(GraphWork {
                                        row_idx,
                                        bind_graph: Some((*var, ctx.iri_binding(&iri))),
                                        graph_iri: iri,
                                        unreadable_is_empty: false,
                                        mode,
                                    });
                                }
                            } else {
                                // Single-db: bind ?g to each registered user
                                // graph (empty graphs emit no rows), under a
                                // name that reads it back. The default graph is
                                // NOT enumerated: per SPARQL 1.1, `GRAPH ?g`
                                // ranges over named graphs only (issue
                                // #1442 dropped the #1279 implicit
                                // enumeration). It remains explicitly
                                // addressable by the ledger's own address in
                                // the arms above.
                                if self.pooled_hits.is_none() {
                                    self.pooled_hits = Some(self.probe_pooled_graphs(ctx).await?);
                                }
                                for graph in ctx.single_db_user_graphs() {
                                    if self.pooled_graph_ruled_out(ctx, graph.g_id)
                                        || self.skipped(graph.g_id)
                                    {
                                        continue;
                                    }
                                    work.push_back(GraphWork {
                                        row_idx,
                                        graph_iri: graph.iri,
                                        bind_graph: Some((*var, graph.binding)),
                                        unreadable_is_empty: false,
                                        mode,
                                    });
                                }
                            }
                        }
                    }
                }
            }

            if !work.is_empty() {
                self.work = work;
                self.parent_batch = Some(parent_batch);
            }
        }
    }

    fn close(&mut self) {
        if let Some(mut st) = self.stream.take() {
            // Closed before its stream ran out (a LIMIT above was met): the
            // subplan's tables drop here. The query is ending, so its charge is
            // left with the handle.
            st.inner.close();
        }
        self.work.clear();
        self.parent_batch = None;
        self.child.close();
        self.state = OperatorState::Closed;
    }

    fn estimated_rows(&self) -> Option<usize> {
        // GRAPH patterns can multiply or filter rows; hard to estimate
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ir::triple::{Ref, Term, TriplePattern};
    use crate::var_registry::VarRegistry;
    use fluree_db_core::{DatatypeConstraint, LedgerSnapshot, Sid};

    // Helper test struct for creating operators with specific schemas
    struct TestChildOperator {
        schema: Arc<[VarId]>,
    }

    #[async_trait]
    impl Operator for TestChildOperator {
        fn schema(&self) -> &[VarId] {
            &self.schema
        }

        async fn open(&mut self, _ctx: &ExecutionContext<'_>) -> Result<()> {
            Ok(())
        }

        async fn next_batch(&mut self, _ctx: &ExecutionContext<'_>) -> Result<Option<Batch>> {
            Ok(None)
        }

        fn close(&mut self) {}
    }

    #[test]
    fn certain_vars_counts_patterns_that_always_bind() {
        use crate::ir::adapters::{
            GeoSearchCenter, GeoSearchPattern, IndexSearchPattern, IndexSearchTarget, S2QueryGeom,
            S2SearchPattern, VectorSearchPattern, VectorSearchTarget,
        };
        use crate::ir::term_components::{Component, TermComponentsPattern};

        let triple = |s: u16, o: u16| {
            TriplePattern::new(
                Ref::Var(VarId(s)),
                Ref::Sid(Sid::new(100, "p")),
                Term::Var(VarId(o)),
            )
        };
        let certain = |p: Pattern| {
            let mut vars: Vec<u16> = certain_vars(&[p]).into_iter().map(|v| v.0).collect();
            vars.sort_unstable();
            vars
        };

        let components = Pattern::TermComponents(TermComponentsPattern {
            term: VarId(0),
            subject: Component::Var(VarId(1)),
            predicate: Component::Var(VarId(2)),
            object: Component::Var(VarId(3)),
        });
        assert_eq!(certain(components), [0, 1, 2, 3]);

        let annotation = Pattern::EdgeAnnotation {
            edge: triple(0, 1),
            annotation: Ref::Var(VarId(2)),
            term: VarId(3),
            body: vec![
                Pattern::Triple(triple(2, 4)),
                Pattern::Optional(vec![Pattern::Triple(triple(2, 5))]),
            ],
        };
        assert_eq!(certain(annotation), [0, 1, 2, 3, 4]);

        let default_source = Pattern::DefaultGraphSource {
            patterns: vec![Pattern::Triple(triple(0, 1))],
        };
        assert_eq!(certain(default_source), [0, 1]);

        let index = Pattern::IndexSearch(IndexSearchPattern::new(
            "s:main",
            IndexSearchTarget::Const("q".to_string()),
            VarId(0),
        ));
        assert_eq!(certain(index), [0]);
        let vector = Pattern::VectorSearch(VectorSearchPattern::new(
            "s:main",
            VectorSearchTarget::Const(vec![1.0]),
            VarId(1),
        ));
        assert_eq!(certain(vector), [1]);
        let geo = Pattern::GeoSearch(GeoSearchPattern::new(
            Sid::new(100, "loc"),
            GeoSearchCenter::Const { lat: 0.0, lng: 0.0 },
            1.0,
            VarId(2),
        ));
        assert_eq!(certain(geo), [2]);
        let s2 = Pattern::S2Search(S2SearchPattern::within(
            VarId(3),
            S2QueryGeom::Wkt("POINT(0 0)".to_string()),
        ));
        assert_eq!(certain(s2), [3]);
    }

    #[test]
    fn test_graph_operator_schema_with_iri() {
        let child_schema: Arc<[VarId]> = Arc::from(vec![VarId(0), VarId(1)].into_boxed_slice());
        let child: BoxedOperator = Box::new(TestChildOperator {
            schema: child_schema.clone(),
        });

        let patterns = vec![Pattern::Triple(TriplePattern::new(
            Ref::Var(VarId(0)),
            Ref::Sid(Sid::new(100, "age")),
            Term::Var(VarId(2)), // New variable
        ))];

        let op = GraphOperator::new(
            child,
            GraphName::Iri(Arc::from("http://example.org/graph1")),
            patterns,
            crate::temporal_mode::PlanningContext::current(),
        );

        // Output schema should include parent vars + new var from pattern
        assert!(op.schema().contains(&VarId(0)));
        assert!(op.schema().contains(&VarId(1)));
        assert!(op.schema().contains(&VarId(2)));
    }

    #[test]
    fn test_graph_operator_schema_with_var() {
        let child_schema: Arc<[VarId]> = Arc::from(vec![VarId(0)].into_boxed_slice());
        let child: BoxedOperator = Box::new(TestChildOperator {
            schema: child_schema,
        });

        let patterns = vec![Pattern::Triple(TriplePattern::new(
            Ref::Var(VarId(0)),
            Ref::Sid(Sid::new(100, "name")),
            Term::Var(VarId(1)),
        ))];

        // Graph variable ?g = VarId(2)
        let op = GraphOperator::new(
            child,
            GraphName::Var(VarId(2)),
            patterns,
            crate::temporal_mode::PlanningContext::current(),
        );

        // Output schema should include parent var, new var from pattern, and graph var
        assert!(op.schema().contains(&VarId(0)));
        assert!(op.schema().contains(&VarId(1)));
        assert!(op.schema().contains(&VarId(2))); // Graph variable
    }

    /// The output schema is part of this operator's contract: `SqlBlockOperator`
    /// declares the same schema at plan time and hands its parent column
    /// positions resolved against it, so a mismatch is an error there rather
    /// than something to permute around. Deriving `new_vars` from a `HashSet`
    /// made the order differ run to run once a block bound two or more new
    /// variables — the existing schema tests use `contains`, so they could not
    /// see it. Assert the exact order, and repeatedly: a fresh `RandomState`
    /// per construction means one sample proves nothing.
    #[test]
    fn new_vars_follow_pattern_order_not_set_order() {
        let inner = |s: VarId, p: &str, o: VarId| {
            Pattern::Triple(TriplePattern::new(
                Ref::Var(s),
                Ref::Sid(Sid::new(100, p)),
                Term::Var(o),
            ))
        };

        for _ in 0..64 {
            let child: BoxedOperator = Box::new(TestChildOperator {
                schema: Arc::from(vec![VarId(0)].into_boxed_slice()),
            });
            // Five new variables: 1/5! chance of matching by luck per run.
            let patterns = vec![
                inner(VarId(0), "a", VarId(4)),
                inner(VarId(0), "b", VarId(2)),
                inner(VarId(0), "c", VarId(5)),
                inner(VarId(0), "d", VarId(1)),
                // A repeat must not re-add VarId(2), and VarId(0) is already
                // in the parent schema.
                inner(VarId(0), "e", VarId(2)),
                inner(VarId(0), "f", VarId(3)),
            ];
            let op = GraphOperator::new(
                child,
                GraphName::Iri(Arc::from("http://example.org/g")),
                patterns,
                crate::temporal_mode::PlanningContext::current(),
            );
            assert_eq!(
                op.schema(),
                &[VarId(0), VarId(4), VarId(2), VarId(5), VarId(1), VarId(3)],
                "parent schema then inner-produced vars in pattern order"
            );
        }
    }

    /// The graph variable is appended after the pattern-produced vars, and only
    /// when the patterns did not already bind it.
    #[test]
    fn graph_var_is_appended_deterministically() {
        for _ in 0..32 {
            let child: BoxedOperator = Box::new(TestChildOperator {
                schema: Arc::from(vec![VarId(0)].into_boxed_slice()),
            });
            let op = GraphOperator::new(
                child,
                GraphName::Var(VarId(9)),
                vec![
                    Pattern::Triple(TriplePattern::new(
                        Ref::Var(VarId(0)),
                        Ref::Sid(Sid::new(100, "name")),
                        Term::Var(VarId(2)),
                    )),
                    Pattern::Triple(TriplePattern::new(
                        Ref::Var(VarId(0)),
                        Ref::Sid(Sid::new(100, "age")),
                        Term::Var(VarId(1)),
                    )),
                ],
                crate::temporal_mode::PlanningContext::current(),
            );
            assert_eq!(op.schema(), &[VarId(0), VarId(2), VarId(1), VarId(9)]);
        }
    }

    #[test]
    fn test_extract_graph_iri_from_binding() {
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let ctx = ExecutionContext::new(&snapshot, &vars);

        // Raw IRI binding — the idiomatic `VALUES ?g { <iri> }` form
        let binding = Binding::Iri(Arc::from("urn:probegraph"));
        assert_eq!(
            GraphOperator::extract_graph_iri_from_binding(&ctx, &binding).unwrap(),
            Some(Arc::from("urn:probegraph"))
        );

        // Cross-ledger IriMatch carries the canonical IRI
        let binding = Binding::iri_match("urn:other", Sid::new(2, "x"), "other:main");
        assert_eq!(
            GraphOperator::extract_graph_iri_from_binding(&ctx, &binding).unwrap(),
            Some(Arc::from("urn:other"))
        );

        // String literal still accepted for back-compat
        let binding = Binding::Lit {
            val: FlakeValue::String("http://example.org/graph1".to_string()),
            dtc: DatatypeConstraint::Explicit(Sid::new(2, "string")),
            t: None,
            op: None,
            p_id: None,
        };
        assert_eq!(
            GraphOperator::extract_graph_iri_from_binding(&ctx, &binding).unwrap(),
            Some(Arc::from("http://example.org/graph1"))
        );

        // Non-string literal and Unbound return None
        let binding = Binding::Lit {
            val: FlakeValue::Long(42),
            dtc: DatatypeConstraint::Explicit(Sid::new(2, "long")),
            t: None,
            op: None,
            p_id: None,
        };
        assert_eq!(
            GraphOperator::extract_graph_iri_from_binding(&ctx, &binding).unwrap(),
            None
        );
        assert_eq!(
            GraphOperator::extract_graph_iri_from_binding(&ctx, &Binding::Unbound).unwrap(),
            None
        );
    }

    #[test]
    fn vars_to_reconcile_keeps_lookup_inputs_and_graph_var_seeded() {
        use crate::lookup::{Ask, Asked, LookupBlock, LookupDescription, LookupSource};

        let p_var = VarId(0);
        let g_var = VarId(1);
        let s_var = VarId(2);
        let opt_var = VarId(3);
        let lookup = Pattern::Lookup(LookupBlock {
            name: GraphName::Var(g_var),
            sources: vec![LookupSource {
                graph: Arc::from("http://example.org/api"),
                graph_source_id: Arc::from("api"),
                description: Arc::new(LookupDescription {
                    mapping: Arc::new(fluree_db_r2rml::mapping::CompiledR2rmlMapping::new(
                        Vec::new(),
                    )),
                    requests: Vec::new(),
                }),
                asks: vec![Ask {
                    subject: Asked::Var(p_var),
                    predicates: vec![Arc::from("http://example.org/ns/status")],
                }],
                required: Vec::new(),
            }],
            patterns: vec![Pattern::Optional(vec![Pattern::Triple(
                TriplePattern::new(
                    Ref::Var(p_var),
                    Ref::Sid(Sid::new(100, "status")),
                    Term::Var(s_var),
                ),
            )])],
        });
        let patterns = vec![
            lookup,
            Pattern::Optional(vec![Pattern::Triple(TriplePattern::new(
                Ref::Var(p_var),
                Ref::Sid(Sid::new(100, "extra")),
                Term::Var(opt_var),
            ))]),
        ];
        let reconciled = vars_to_reconcile(&[p_var, g_var, opt_var], &patterns, None);
        assert_eq!(
            reconciled,
            vec![opt_var],
            "Lookup inputs and graph var must stay seeded, while optional var is reconciled"
        );
    }
}
