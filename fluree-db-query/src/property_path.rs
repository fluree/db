//! Property path operator - transitive graph traversal
//!
//! Implements property path semantics for transitive predicates:
//! - `+` (one-or-more): Traverse at least one hop
//! - `*` (zero-or-more): Traverse zero or more hops (includes starting node)
//!
//! # Key semantics
//!
//! - BFS traversal with visited set for cycle detection
//! - Ref-only traversal: Only follows edges where object is a Sid (IRI reference)
//! - Short-circuits on cycles to prevent infinite loops
//! - Safety bound on max visited nodes to prevent runaway closure enumeration
//! - Zero-length matches of a SPARQL `elt*` / `elt?` path with both endpoints
//!   unbound range over **every RDF term of the active graph** (subjects and
//!   objects of any predicate, literals included — SPARQL 1.1 §18.4), not just
//!   the nodes touched by the path predicate. Cypher var-length shapes
//!   (untyped wildcard or hop-bounded) keep node-set semantics.
//!
//! # Correlated execution modes
//!
//! When both subject and object are variables, each input row is dispatched on
//! which of them the upstream child operator bound:
//!
//! | Subject | Object | Behavior |
//! |---------|--------|----------|
//! | Bound   | Unbound | Forward traversal from subject, bind reachable to object |
//! | Unbound | Bound   | Backward traversal to object, bind sources to subject |
//! | Bound   | Bound   | Reachability filter: keep row only if path exists |
//! | Unbound | Unbound | Full transitive closure of the path (`compute_closure`) |
//!
//! The "both unbound" case materializes the whole closure and is not optimized;
//! the bound-endpoint cases traverse from the bound side and stay cheap.

use crate::binary_scan::BinaryScanOperator;
use crate::binding::{Batch, Binding};
use crate::context::{ExecutionContext, PathGraph};
use crate::error::{QueryError, Result};
use crate::frontier::{overlay_dirty_ids, reserved_edge_pids, FrontierView, PathNode};
use crate::ir::triple::Ref;
use crate::ir::{PathModifier, PropertyPathPattern};
use crate::operator::{
    compute_trimmed_vars, effective_schema, trim_batch, BoxedOperator, Operator, OperatorState,
};
use crate::var_registry::VarId;
use async_trait::async_trait;
use fluree_db_core::range::range_with_overlay_tracked;
use fluree_db_core::{
    DatatypeConstraint, Flake, FlakeValue, IndexType, LedgerSnapshot, RangeMatch, RangeOptions,
    RangeTest, Sid,
};
use rustc_hash::{FxHashMap, FxHashSet};
use std::collections::{HashSet, VecDeque};
use std::sync::Arc;

/// Default maximum number of nodes a path traversal may visit —
/// a runaway-closure backstop, not a tuning knob. Overridable with
/// `FLUREE_PATH_MAX_VISITED` (read once per process) for graphs whose
/// legitimate traversals exceed it; see [`path_max_visited`].
pub const DEFAULT_MAX_VISITED: usize = 1_000_000;

/// The effective visited-node cap for path traversals (property paths and
/// shortest path): `FLUREE_PATH_MAX_VISITED` when set, else
/// [`DEFAULT_MAX_VISITED`]. Visited sets currently hold `Sid`s
/// (~60-100 bytes each with the string heap), so the cap also bounds
/// per-query memory: the 1M default admits ~100 MB worst case for a
/// pathological closure. Raise deliberately.
pub fn path_max_visited() -> usize {
    static CAP: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *CAP.get_or_init(|| {
        std::env::var("FLUREE_PATH_MAX_VISITED")
            .ok()
            .and_then(|v| v.parse().ok())
            .filter(|&v| v > 0)
            .unwrap_or(DEFAULT_MAX_VISITED)
    })
}

/// Fails once a path has computed more pairs than the context allows before
/// returning its first row (see [`ExecutionContext::path_pair_limit`]).
fn check_pair_limit(ctx: &ExecutionContext<'_>, pairs: usize) -> Result<()> {
    match ctx.path_pair_limit {
        Some(limit) if pairs > limit => Err(QueryError::ResourceLimit(format!(
            "Property path exceeded max result pairs ({limit})"
        ))),
        _ => Ok(()),
    }
}

/// Predicates a wildcard (untyped) path must never traverse: `rdf:type` (its
/// object is a class, not a node) and the `f:reifies*` reifier bundle (the
/// edge-annotation sidecar, hidden from variable-predicate reads). Data
/// properties are already excluded by the `Ref`-object filter in the scan.
#[inline]
pub(crate) fn is_reserved_edge_predicate(p: &Sid) -> bool {
    fluree_db_core::is_rdf_type(p) || fluree_db_core::is_scan_hidden_predicate(p)
}

/// Re-encode a pattern-constant predicate `Sid` into the active graph's dict,
/// falling back to the raw SID. A path runs against a per-`GRAPH` snapshot that
/// may code the same IRI differently than the primary snapshot the predicate
/// was encoded against; without this the traversal reads the wrong SID and finds
/// no edges. Thin wrapper over [`crate::context::reencode_sid`].
#[inline]
fn reencode_pred(ctx: &ExecutionContext<'_>, db: &fluree_db_core::LedgerSnapshot, p: &Sid) -> Sid {
    crate::context::reencode_sid(ctx, db, p).unwrap_or_else(|| p.clone())
}

/// One endpoint of a correlated path row, resolved from its constant or the
/// row's binding.
enum Endpoint {
    /// Unbound: the path ranges over it.
    Free,
    /// A node the path traverses from.
    Node(Sid),
    /// A bound term no edge of the path touches: a literal, or any other
    /// value that is no node. Only a zero-length match reaches it.
    Term(Binding),
    /// A value that matches nothing (a poisoned correlation).
    Nothing,
}

impl Endpoint {
    /// The node of a free or node endpoint.
    fn into_node(self) -> Option<Sid> {
        match self {
            Endpoint::Node(sid) => Some(sid),
            Endpoint::Free | Endpoint::Term(_) | Endpoint::Nothing => None,
        }
    }
}

/// Property path operator - transitive graph traversal
///
/// Supports two execution modes:
/// 1. **Unseeded mode** (no child): For constant-bound subject/object or both-variable closure
/// 2. **Correlated mode** (with child): For each input row, read bound var and traverse
///
/// The execution mode is determined at runtime based on the pattern and child bindings.
pub struct PropertyPathOperator {
    /// Optional child operator providing input solutions
    child: Option<BoxedOperator>,
    /// Property path pattern to execute
    pattern: PropertyPathPattern,
    /// Output schema (variables from subject and object)
    in_schema: Arc<[VarId]>,
    /// Operator state
    state: OperatorState,
    /// Safety bound for maximum visited nodes
    max_visited: usize,
    /// Results buffer for unseeded mode.
    ///
    /// Pairs carry full output terms (not just node ids): a zero-length
    /// `elt*` / `elt?` match can bind either endpoint to a literal, which a
    /// `(Sid, Sid)` pair cannot represent (pp16).
    results_buffer: Option<Vec<(Binding, Binding)>>,
    /// Results buffer index
    results_idx: usize,
    /// Current child batch being processed (correlated mode)
    current_child_batch: Option<Batch>,
    /// Current row index in child batch
    current_child_row: usize,
    /// Variables required by downstream operators; if set, output is trimmed.
    out_schema: Option<Arc<[VarId]>>,
}

impl PropertyPathOperator {
    /// Create a new property path operator
    ///
    /// # Arguments
    ///
    /// * `child` - Optional input solutions operator (for correlated execution)
    /// * `pattern` - Property path pattern to execute
    /// * `max_visited` - Maximum nodes to visit (safety bound)
    pub fn new(
        child: Option<BoxedOperator>,
        pattern: PropertyPathPattern,
        max_visited: usize,
    ) -> Self {
        // Build schema from pattern variables
        let mut schema_vec = Vec::with_capacity(2);
        if let Ref::Var(v) = &pattern.subject {
            schema_vec.push(*v);
        }
        if let Ref::Var(v) = &pattern.object {
            schema_vec.push(*v);
        }

        // If we have a child, extend schema with child's variables
        let schema: Arc<[VarId]> = if let Some(ref child) = child {
            let mut full_schema: Vec<VarId> = child.schema().to_vec();
            let seen: HashSet<VarId> = full_schema.iter().copied().collect();
            for v in schema_vec {
                if !seen.contains(&v) {
                    full_schema.push(v);
                }
            }
            Arc::from(full_schema.into_boxed_slice())
        } else {
            Arc::from(schema_vec.into_boxed_slice())
        };

        Self {
            child,
            pattern,
            in_schema: schema,
            state: OperatorState::Created,
            max_visited,
            results_buffer: None,
            results_idx: 0,
            current_child_batch: None,
            current_child_row: 0,
            out_schema: None,
        }
    }

    /// Create with default max_visited
    pub fn with_defaults(child: Option<BoxedOperator>, pattern: PropertyPathPattern) -> Self {
        Self::new(child, pattern, path_max_visited())
    }

    /// Trim output to only the specified downstream variables.
    pub fn with_out_schema(mut self, downstream_vars: Option<&[VarId]>) -> Self {
        self.out_schema = compute_trimmed_vars(&self.in_schema, downstream_vars);
        self
    }

    /// Whether a node reached at `depth` hops should be emitted, given the
    /// pattern's hop bounds. For an unbounded fixed path (`min_hops`/`max_hops`
    /// both `None`) this is `depth >= modifier-lower-bound`, reproducing the
    /// original `*`/`+` behavior exactly.
    fn emit_at_depth(&self, depth: u32) -> bool {
        depth >= self.pattern.effective_min_hops()
            && self.pattern.max_hops.is_none_or(|hi| depth <= hi)
    }

    /// Whether to keep expanding from a node reached at `depth` — only when a
    /// further hop could still land within `max_hops`. Always true when
    /// unbounded, so fixed `*`/`+` paths expand exactly as before.
    fn can_expand(&self, depth: u32) -> bool {
        self.pattern.max_hops.is_none_or(|hi| depth < hi)
    }

    /// One forward hop from `node`. For a simple/alternation path this is the
    /// ref objects of `(node, p, ?)` over every traversed predicate. For a
    /// composite path `(p1/p2/…)+` it follows the whole sub-path — the first
    /// step (`predicates`, `first_inverse`) then each `sequence_steps` entry,
    /// each honoring its own direction. For a wildcard (untyped Cypher) path it
    /// follows **any** node→node edge — a subject-prefix scan keeping only `Ref`
    /// objects and skipping the reserved predicates (`rdf:type`, `f:reifies*`).
    async fn forward_step(&self, ctx: &ExecutionContext<'_>, node: &Sid) -> Result<Vec<Sid>> {
        if self.pattern.wildcard {
            let graphs = ctx.path_graphs()?;
            let mut out = Vec::new();
            let flakes = self
                .read_edges(ctx, &graphs, IndexType::Spot, |_| {
                    RangeMatch::new().with_subject(node.clone())
                })
                .await?;
            for flake in flakes {
                if is_reserved_edge_predicate(&flake.p) {
                    continue;
                }
                if let FlakeValue::Ref(o) = flake.o {
                    out.push(o);
                }
            }
            return Ok(out);
        }
        // Traversing a step forward reads SPOT for a forward step and POST for
        // an inverse step (`^p` follows object→subject).
        let mut frontier = self
            .read_step(
                ctx,
                std::slice::from_ref(node),
                &self.pattern.predicates,
                self.pattern.first_inverse,
            )
            .await?;
        for step in &self.pattern.sequence_steps {
            if frontier.is_empty() {
                break;
            }
            frontier = self
                .read_step(ctx, &frontier, &step.predicates, step.inverse)
                .await?;
        }
        Ok(frontier)
    }

    /// One backward hop into `node`: the sources from which a single (composite)
    /// hop reaches `node`. Walks the unit in reverse, and each step is retreated
    /// the opposite way it is advanced (a forward step retreats via POST, an
    /// inverse step via SPOT). For a wildcard (untyped) path it follows any
    /// node→node edge backward — an object-prefix scan (OPST) skipping the
    /// reserved predicates.
    async fn backward_step(&self, ctx: &ExecutionContext<'_>, node: &Sid) -> Result<Vec<Sid>> {
        if self.pattern.wildcard {
            let graphs = ctx.path_graphs()?;
            let mut out = Vec::new();
            let flakes = self
                .read_edges(ctx, &graphs, IndexType::Opst, |_| {
                    RangeMatch::new().with_object(FlakeValue::Ref(node.clone()))
                })
                .await?;
            for flake in flakes {
                if is_reserved_edge_predicate(&flake.p) {
                    continue;
                }
                out.push(flake.s);
            }
            return Ok(out);
        }
        let mut frontier = vec![node.clone()];
        for step in self.pattern.sequence_steps.iter().rev() {
            frontier = self
                .read_step(ctx, &frontier, &step.predicates, !step.inverse)
                .await?;
            if frontier.is_empty() {
                return Ok(frontier);
            }
        }
        self.read_step(
            ctx,
            &frontier,
            &self.pattern.predicates,
            !self.pattern.first_inverse,
        )
        .await
    }

    /// Advance a frontier across one step in a chosen index direction: the
    /// deduped union over every `n` in `nodes` and every predicate in `preds`.
    /// `use_post = false` reads SPOT (subject `n` → ref objects); `use_post =
    /// true` reads POST (object `n` ← subjects). Forward traversal of a forward
    /// step (and backward traversal of an inverse step) uses SPOT; the opposite
    /// pairings use POST.
    async fn read_step(
        &self,
        ctx: &ExecutionContext<'_>,
        nodes: &[Sid],
        preds: &[Sid],
        use_post: bool,
    ) -> Result<Vec<Sid>> {
        let mut out = Vec::new();
        let mut seen: HashSet<Sid> = HashSet::new();
        for graph in &ctx.path_graphs()? {
            // Re-encode traversal predicates into this graph's dict (see
            // `reencode_pred`).
            let preds: Vec<Sid> = preds
                .iter()
                .map(|p| reencode_pred(ctx, graph.snapshot, p))
                .collect();
            for node in nodes {
                for pred in &preds {
                    let (index, range_match) = if use_post {
                        (
                            IndexType::Post,
                            RangeMatch::new()
                                .with_predicate(pred.clone())
                                .with_object(FlakeValue::Ref(node.clone())),
                        )
                    } else {
                        (
                            IndexType::Spot,
                            RangeMatch::new()
                                .with_subject(node.clone())
                                .with_predicate(pred.clone()),
                        )
                    };
                    let flakes = Self::read_graph_edges(ctx, graph, index, range_match).await?;
                    let view = self.pattern.list_view.as_deref();
                    // A list member is no edge of its predicate in the list
                    // view; the list's owner edge and cells are, below.
                    let hides_members = view.is_some_and(|v| v.may_hold_lists(pred));
                    let mut steps = Vec::new();
                    if let Some(view) = view {
                        steps =
                            crate::list_view::path_steps(ctx, graph, view, node, pred, use_post)
                                .await?;
                    }
                    for n in steps {
                        if seen.insert(n.clone()) {
                            out.push(n);
                        }
                    }
                    for flake in flakes {
                        if hides_members && crate::list_view::is_member(&flake) {
                            continue;
                        }
                        // POST yields the subject side; SPOT yields the ref object.
                        let next = if use_post {
                            Some(flake.s)
                        } else if let FlakeValue::Ref(o) = flake.o {
                            Some(o)
                        } else {
                            None
                        };
                        if let Some(n) = next {
                            if seen.insert(n.clone()) {
                                out.push(n);
                            }
                        }
                    }
                }
            }
        }
        Ok(out)
    }

    /// Edges matching `range_match` in every graph of `graphs` (see
    /// [`ExecutionContext::path_graphs`]), each filtered by its own graph's
    /// view policy. `range_match` builds the match per graph snapshot, so a
    /// pattern constant can re-encode into that graph's dictionary.
    async fn read_edges(
        &self,
        ctx: &ExecutionContext<'_>,
        graphs: &[PathGraph<'_>],
        index: IndexType,
        range_match: impl Fn(&LedgerSnapshot) -> RangeMatch,
    ) -> Result<Vec<Flake>> {
        let Some((first, rest)) = graphs.split_first() else {
            return Ok(Vec::new());
        };
        // Grow the first graph's edges rather than copying them, so the usual
        // single-graph read hands back its scan as is.
        let mut out =
            Self::read_graph_edges(ctx, first, index, range_match(first.snapshot)).await?;
        for graph in rest {
            let flakes =
                Self::read_graph_edges(ctx, graph, index, range_match(graph.snapshot)).await?;
            out.extend(flakes);
        }
        Ok(out)
    }

    /// Edges matching `range_match` in one graph, with view-policy filtering.
    ///
    /// Property paths read edges directly via `range_with_overlay`, which (like
    /// every raw-leaflet reader) bypasses the per-flake `filter_flakes` policy
    /// filtering that scan operators apply. Without this, a non-root view policy
    /// would let traversal visit and emit subjects/edges the policy hides. Hidden
    /// edges are removed here so the path neither traverses them nor reaches the
    /// nodes behind them, matching the per-flake semantics of the scan path.
    /// No-op for root / no policy (the filter short-circuits).
    ///
    /// Every edge read is charged to the query's fuel, as a row a range read
    /// returns: traversal reads each reached node's edges, so this prices
    /// the walk itself.
    async fn read_graph_edges(
        ctx: &ExecutionContext<'_>,
        graph: &PathGraph<'_>,
        index: IndexType,
        range_match: RangeMatch,
    ) -> Result<Vec<Flake>> {
        let flakes = range_with_overlay_tracked(
            graph.snapshot,
            graph.g_id,
            graph.overlay,
            index,
            RangeTest::Eq,
            range_match,
            RangeOptions::new().with_to_t(graph.to_t),
            Some(&ctx.tracker),
        )
        .await?;
        ctx.tracker.consume_fuel(
            flakes.len() as u64 * fluree_db_core::tracking::schedule::PER_ROW_MICRO_FUEL,
        )?;
        BinaryScanOperator::filter_flakes_by_enforcer(
            ctx,
            graph.policy_enforcer.as_ref(),
            graph.snapshot,
            graph.overlay,
            graph.to_t,
            graph.g_id,
            flakes,
        )
        .await
    }

    /// Layered BFS for a **bounded** path (`max_hops` set). Tracks visited per
    /// `(node, depth)` rather than per node, so a node first reached below
    /// `min_hops` can still be reached on a longer in-range path — the correct
    /// `*2..3` semantics (a plain node-visited set would suppress it, and then
    /// disagree with the bound-bound `path_exists` form). Output is de-duped.
    /// Termination is guaranteed by the finite depth cap. Only untyped paths
    /// reach the operator with bounds (typed bounded ranges lower to a UNION of
    /// fixed-length chains), so this never runs for SPARQL/typed paths.
    async fn traverse_bounded(
        &self,
        ctx: &ExecutionContext<'_>,
        anchor: &Sid,
        forward: bool,
        stop_at: Option<&Sid>,
    ) -> Result<Vec<Sid>> {
        let max = self
            .pattern
            .max_hops
            .expect("bounded traversal needs max_hops");
        let mut frontier: Vec<Sid> = vec![anchor.clone()];
        let mut seen_at_depth: HashSet<(Sid, u32)> = HashSet::new();
        seen_at_depth.insert((anchor.clone(), 0));
        let mut emitted: Vec<Sid> = Vec::new();
        let mut emitted_set: HashSet<Sid> = HashSet::new();
        if self.emit_at_depth(0) {
            emitted.push(anchor.clone());
            emitted_set.insert(anchor.clone());
            // Existence probe: stop as soon as the target is reached in range,
            // instead of enumerating the whole bounded frontier.
            if stop_at == Some(anchor) {
                return Ok(emitted);
            }
        }

        let mut depth = 0u32;
        while depth < max && !frontier.is_empty() {
            crate::fast_path_common::bail_if_cancelled(&ctx.cancellation)?;
            if seen_at_depth.len() >= self.max_visited {
                return Err(QueryError::ResourceLimit(format!(
                    "Property path exceeded max visited nodes ({})",
                    self.max_visited
                )));
            }
            let next_depth = depth + 1;
            let mut next_frontier: Vec<Sid> = Vec::new();
            for node in &frontier {
                let neighbors = if forward {
                    self.forward_step(ctx, node).await?
                } else {
                    self.backward_step(ctx, node).await?
                };
                for nb in neighbors {
                    if self.emit_at_depth(next_depth) && emitted_set.insert(nb.clone()) {
                        emitted.push(nb.clone());
                        if stop_at == Some(&nb) {
                            return Ok(emitted);
                        }
                    }
                    if seen_at_depth.insert((nb.clone(), next_depth)) {
                        next_frontier.push(nb);
                    }
                }
            }
            frontier = next_frontier;
            depth = next_depth;
        }
        Ok(emitted)
    }

    /// Traverse forward from a starting node (subject bound)
    ///
    /// Uses SPOT index: (subject=start, predicate=path_pred)
    /// Returns all reachable nodes via the transitive predicate.
    async fn traverse_forward(&self, ctx: &ExecutionContext<'_>, start: &Sid) -> Result<Vec<Sid>> {
        // ZeroOrOne (`p?`): the start node itself (zero-length) plus its direct
        // neighbors (one hop) — no transitive closure.
        if self.pattern.modifier == PathModifier::ZeroOrOne {
            let mut results: Vec<Sid> = vec![start.clone()];
            let mut seen: HashSet<Sid> = HashSet::from([start.clone()]);
            for obj in self.forward_step(ctx, start).await? {
                if seen.insert(obj.clone()) {
                    results.push(obj);
                }
            }
            return Ok(results);
        }
        if self.pattern.max_hops.is_some() {
            return self.traverse_bounded(ctx, start, true, None).await;
        }
        let mut visited: HashSet<Sid> = HashSet::new();
        let mut queue: VecDeque<(Sid, u32)> = VecDeque::new();
        let mut results: Vec<Sid> = Vec::new();
        let mut added_start_via_cycle = false;

        // Depth-0 start: emit only when in bounds (`*` / `*0..` include it).
        if self.pattern.modifier == PathModifier::ZeroOrMore && self.emit_at_depth(0) {
            results.push(start.clone());
        }
        visited.insert(start.clone());
        if self.can_expand(0) {
            queue.push_back((start.clone(), 0));
        }

        while let Some((current, depth)) = queue.pop_front() {
            crate::fast_path_common::bail_if_cancelled(&ctx.cancellation)?;
            // Safety bound check
            if visited.len() >= self.max_visited {
                return Err(QueryError::ResourceLimit(format!(
                    "Property path exceeded max visited nodes ({})",
                    self.max_visited
                )));
            }
            let next_depth = depth + 1;

            // Union of one forward hop over every traversed predicate. In
            // dataset mode this runs against a single active graph (there is no
            // meaningful dataset-wide `to_t` for multi-ledger datasets).
            for obj_sid in self.forward_step(ctx, &current).await? {
                // OneOrMore should still be able to emit `start` if a non-zero-length path
                // returns to it (cycle), even though `visited` contains `start`.
                if self.pattern.modifier == PathModifier::OneOrMore
                    && !added_start_via_cycle
                    && &obj_sid == start
                {
                    if self.emit_at_depth(next_depth) {
                        results.push(obj_sid.clone());
                    }
                    added_start_via_cycle = true;
                    continue;
                }
                if visited.insert(obj_sid.clone()) {
                    if self.emit_at_depth(next_depth) {
                        results.push(obj_sid.clone());
                    }
                    if self.can_expand(next_depth) {
                        queue.push_back((obj_sid, next_depth));
                    }
                }
            }
        }

        Ok(results)
    }

    /// Traverse backward to a target node (object bound)
    ///
    /// Uses POST index: (predicate=path_pred, object=target)
    /// Returns all nodes that can reach the target via the transitive predicate.
    async fn traverse_backward(
        &self,
        ctx: &ExecutionContext<'_>,
        target: &Sid,
    ) -> Result<Vec<Sid>> {
        // ZeroOrOne (`p?`): the target node itself (zero-length) plus its direct
        // predecessors (one backward hop) — no transitive closure.
        if self.pattern.modifier == PathModifier::ZeroOrOne {
            let mut results: Vec<Sid> = vec![target.clone()];
            let mut seen: HashSet<Sid> = HashSet::from([target.clone()]);
            for src in self.backward_step(ctx, target).await? {
                if seen.insert(src.clone()) {
                    results.push(src);
                }
            }
            return Ok(results);
        }
        if self.pattern.max_hops.is_some() {
            return self.traverse_bounded(ctx, target, false, None).await;
        }
        let mut visited: HashSet<Sid> = HashSet::new();
        let mut queue: VecDeque<(Sid, u32)> = VecDeque::new();
        let mut results: Vec<Sid> = Vec::new();
        let mut added_target_via_cycle = false;

        // Depth-0 target as its own source: emit only when in bounds.
        if self.pattern.modifier == PathModifier::ZeroOrMore && self.emit_at_depth(0) {
            results.push(target.clone());
        }
        visited.insert(target.clone());
        if self.can_expand(0) {
            queue.push_back((target.clone(), 0));
        }

        while let Some((current, depth)) = queue.pop_front() {
            crate::fast_path_common::bail_if_cancelled(&ctx.cancellation)?;
            // Safety bound check
            if visited.len() >= self.max_visited {
                return Err(QueryError::ResourceLimit(format!(
                    "Property path exceeded max visited nodes ({})",
                    self.max_visited
                )));
            }
            let next_depth = depth + 1;

            // Union of one backward hop over every traversed predicate.
            for src_sid in self.backward_step(ctx, &current).await? {
                if self.pattern.modifier == PathModifier::OneOrMore
                    && !added_target_via_cycle
                    && &src_sid == target
                {
                    if self.emit_at_depth(next_depth) {
                        results.push(src_sid.clone());
                    }
                    added_target_via_cycle = true;
                    continue;
                }
                if visited.insert(src_sid.clone()) {
                    if self.emit_at_depth(next_depth) {
                        results.push(src_sid.clone());
                    }
                    if self.can_expand(next_depth) {
                        queue.push_back((src_sid, next_depth));
                    }
                }
            }
        }

        Ok(results)
    }

    /// Whether zero-length matches of this pattern range over the whole
    /// graph's term universe (SPARQL 1.1 §18.4 `ZeroOrMorePath`/`ZeroOrOnePath`
    /// with both endpoints unbound) rather than the nodes touched by the path
    /// predicates.
    ///
    /// True only for the SPARQL-lowered shape: a typed (non-wildcard),
    /// unbounded (`min_hops`/`max_hops` unset) `*` or `?` path. Cypher
    /// var-length shapes — the untyped wildcard path and any hop-bounded
    /// range — keep the historical node-set behavior: Cypher paths range
    /// over nodes, not RDF terms.
    fn zero_length_spans_all_terms(&self) -> bool {
        !self.pattern.wildcard
            && self.pattern.min_hops.is_none()
            && self.pattern.max_hops.is_none()
            && matches!(
                self.pattern.modifier,
                PathModifier::ZeroOrMore | PathModifier::ZeroOrOne
            )
    }

    /// Every distinct RDF term of the active graph — each subject and each
    /// object (ref or literal) of any predicate — as output-ready bindings.
    ///
    /// This is the universe a zero-length `elt*` / `elt?` match pairs with
    /// itself when both endpoints are variables (pp16): per SPARQL 1.1 §18.4
    /// it spans *all* terms of the graph, including literals and terms only
    /// touched by predicates outside the path. The `f:reifies` sidecar is
    /// skipped (an implementation detail hidden from variable-predicate
    /// reads); `rdf:type` triples are real data and are included.
    ///
    /// Runs one policy-filtered full scan of the active graph. Only reached
    /// for both-variable unbounded `*`/`?` paths — already a full-closure
    /// enumeration — never for the bound-endpoint traversals.
    ///
    /// The output is inherently O(graph): §18.4 mandates every graph term as a
    /// zero-length self-pair, so the size cannot be reduced without dropping
    /// correct answers (that was the pp16 bug — the universe deliberately
    /// spans terms touched only by non-path predicates, and literals). Because
    /// this runs *before* the guarded BFS it cannot borrow that guard, so it
    /// polls cancellation itself, like every other loop here: a runaway
    /// `?s :p* ?o` is bounded by the query's timeout/cancellation — the right
    /// axis for an inherently full-graph enumeration. A hard term cap is
    /// deliberately NOT applied: `max_visited` is a traversal-depth bound
    /// (always `DEFAULT_MAX_VISITED`) and capping the universe by it would
    /// reject spec-valid queries on modestly large graphs. (The
    /// `range_with_overlay` read still materializes the scan, as the wildcard
    /// closure does; bounding the *input* is a separate, broader change.)
    async fn zero_length_universe(&self, ctx: &ExecutionContext<'_>) -> Result<Vec<Binding>> {
        let graphs = ctx.path_graphs()?;
        let flakes = self
            .read_edges(ctx, &graphs, IndexType::Spot, |_| RangeMatch::new())
            .await?;

        let mut seen_nodes: HashSet<Sid> = HashSet::new();
        // Literal term identity is (value, datatype-or-lang) — `Binding` has
        // no `Hash` impl, so dedupe on the raw pair.
        let mut seen_lits: HashSet<(FlakeValue, DatatypeConstraint)> = HashSet::new();
        let mut out: Vec<Binding> = Vec::new();
        for flake in flakes {
            // Interruptible like every other traverse/closure loop in this
            // file. This pre-BFS full-graph scan can't inherit the BFS's
            // cancellation poll, so it polls here — a large `?s :p* ?o` stays
            // killable by the query timeout instead of running to completion.
            crate::fast_path_common::bail_if_cancelled(&ctx.cancellation)?;
            if fluree_db_core::is_scan_hidden_predicate(&flake.p) {
                continue;
            }
            let Flake { s, o, dt, m, .. } = flake;
            if seen_nodes.insert(s.clone()) {
                out.push(Binding::sid(s));
            }
            match o {
                FlakeValue::Ref(obj) => {
                    if seen_nodes.insert(obj.clone()) {
                        out.push(Binding::sid(obj));
                    }
                }
                val => {
                    let dtc = match m.and_then(|meta| meta.lang.map(Arc::from)) {
                        Some(lang) => DatatypeConstraint::LangTag(lang),
                        None => DatatypeConstraint::Explicit(dt),
                    };
                    if seen_lits.insert((val.clone(), dtc.clone())) {
                        out.push(Binding::Lit {
                            val,
                            dtc,
                            t: None,
                            op: None,
                            p_id: None,
                        });
                    }
                }
            }
        }
        if let Some(view) = self.pattern.list_view.as_deref() {
            for cell in crate::list_view::cell_nodes(ctx, &graphs, view).await? {
                if seen_nodes.insert(cell.clone()) {
                    out.push(Binding::sid(cell));
                }
            }
        }
        Ok(out)
    }

    /// Compute full transitive closure for a predicate (both vars unbound).
    ///
    /// Returns pairs (start, reachable) consistent with modifier semantics.
    /// Pairs are full terms: zero-length matches can bind literals (pp16).
    async fn compute_closure(&self, ctx: &ExecutionContext<'_>) -> Result<Vec<(Binding, Binding)>> {
        // Composite hops aren't a single readable edge, so the in-memory
        // adjacency shortcut below doesn't apply. Seed from every node that can
        // begin a hop and run the composite-aware forward traversal from each.
        //
        // NOTE: this both-unbound composite closure is not optimized — it runs a
        // separate per-frontier BFS for each start rather than building a
        // reusable adjacency map, so `?s (a/b)+ ?o` over a large graph can be
        // expensive. The bound-endpoint cases (one side fixed) stay cheap.
        if self.pattern.is_composite() {
            let starts = self.composite_start_candidates(ctx).await?;
            let start_set: HashSet<Sid> = starts.iter().cloned().collect();
            let mut out = Vec::new();
            for start in &starts {
                for reachable in self.traverse_forward(ctx, start).await? {
                    out.push((Binding::sid(start.clone()), Binding::sid(reachable)));
                }
                check_pair_limit(ctx, out.len())?;
            }
            // For `*`/`?` the zero-length path pairs each term of the
            // zero-length universe with itself. `traverse_forward` already
            // emits `(n, n)` for start nodes, so only add self-pairs for
            // terms that never begin a hop. For the SPARQL shape that
            // universe is every term of the graph (pp16); for hop-bounded
            // (Cypher) shapes it stays the composite path's own domain.
            if matches!(
                self.pattern.modifier,
                PathModifier::ZeroOrMore | PathModifier::ZeroOrOne
            ) {
                if self.zero_length_spans_all_terms() {
                    for term in self.zero_length_universe(ctx).await? {
                        if let Binding::Sid { sid, .. } = &term {
                            if start_set.contains(sid) {
                                continue;
                            }
                        }
                        out.push((term.clone(), term));
                    }
                } else {
                    for node in self.composite_domain_nodes(ctx).await? {
                        if !start_set.contains(&node) {
                            out.push((Binding::sid(node.clone()), Binding::sid(node)));
                        }
                    }
                }
            }
            return Ok(out);
        }

        // Pull all edges for every traversed predicate using PSOT
        // (predicate-indexed) and merge them into one adjacency map — for an
        // alternation path `(a|b)*` the closure spans both predicates' edges.
        let graphs = ctx.path_graphs()?;
        // Fx-hashed: the closure below emits its pairs in `nodes` order, which
        // is then fixed by the edges read, so an unordered answer pages with
        // LIMIT/OFFSET without skipping or repeating a pair. A std set seeds
        // each instance at random.
        let mut adj: FxHashMap<Sid, Vec<Sid>> = FxHashMap::default();
        let mut nodes: FxHashSet<Sid> = FxHashSet::default();
        let mut edge = |s: Sid, o: Sid| {
            nodes.insert(s.clone());
            nodes.insert(o.clone());
            adj.entry(s).or_default().push(o);
        };
        let ingest = |flake: fluree_db_core::Flake, edge: &mut dyn FnMut(Sid, Sid)| {
            if let FlakeValue::Ref(o) = flake.o {
                edge(flake.s, o);
            }
        };
        if self.pattern.wildcard {
            // Wildcard closure: every node→node edge except the reserved ones.
            // A full PSOT scan (no predicate bound) over the active graph.
            let flakes = self
                .read_edges(ctx, &graphs, IndexType::Psot, |_| RangeMatch::new())
                .await?;
            for flake in flakes {
                if !is_reserved_edge_predicate(&flake.p) {
                    ingest(flake, &mut edge);
                }
            }
        } else {
            let view = self.pattern.list_view.as_deref();
            for pred in &self.pattern.predicates {
                // Re-encode into each graph's dict — see `reencode_pred`.
                let flakes = self
                    .read_edges(ctx, &graphs, IndexType::Psot, |db| {
                        RangeMatch::predicate(reencode_pred(ctx, db, pred))
                    })
                    .await?;
                let hides_members = view.is_some_and(|v| v.may_hold_lists(pred));
                for flake in flakes {
                    if !(hides_members && crate::list_view::is_member(&flake)) {
                        ingest(flake, &mut edge);
                    }
                }
                if let Some(view) = view {
                    for (s, o) in crate::list_view::path_edges(ctx, &graphs, view, pred).await? {
                        edge(s, o);
                    }
                }
            }
        }

        let mut out: Vec<(Binding, Binding)> = Vec::new();

        // Zero-length matches for the SPARQL `*`/`?` shape: every term of the
        // graph pairs with itself (pp16 — includes literals and terms only
        // touched by non-path predicates). The per-start depth-0 emissions
        // below are suppressed in this mode so no self-pair is duplicated.
        // Wildcard/bounded (Cypher) shapes keep the node-set behavior.
        let spans_all_terms = self.zero_length_spans_all_terms();
        if spans_all_terms {
            for term in self.zero_length_universe(ctx).await? {
                out.push((term.clone(), term));
            }
        }

        // ZeroOrOne (`p?`): each node maps to itself (zero-length; via the
        // universe above in SPARQL mode) and to its direct neighbors (one
        // hop) — no closure.
        if self.pattern.modifier == PathModifier::ZeroOrOne {
            for n in &nodes {
                check_pair_limit(ctx, out.len())?;
                let mut seen: HashSet<Sid> = HashSet::from([n.clone()]);
                if !spans_all_terms {
                    out.push((Binding::sid(n.clone()), Binding::sid(n.clone())));
                }
                if let Some(nexts) = adj.get(n) {
                    for m in nexts {
                        if seen.insert(m.clone()) {
                            out.push((Binding::sid(n.clone()), Binding::sid(m.clone())));
                        }
                    }
                }
            }
            return Ok(out);
        }

        for start in &nodes {
            // Poll cancellation per start node: a both-vars-unbound closure over a
            // dense graph runs `nodes × edges × depth` work, and the bounded
            // branch below would otherwise be uninterruptible (only the unbounded
            // branch polls per dequeue).
            crate::fast_path_common::bail_if_cancelled(&ctx.cancellation)?;
            check_pair_limit(ctx, out.len())?;
            // Bounded path: layered (node, depth) BFS over the adjacency map, so
            // a node first reached below `min_hops` can still be reached on a
            // longer in-range path (matches `traverse_bounded`).
            if let Some(max) = self.pattern.max_hops {
                let mut frontier: Vec<Sid> = vec![start.clone()];
                let mut seen_at_depth: HashSet<(Sid, u32)> = HashSet::new();
                seen_at_depth.insert((start.clone(), 0));
                let mut emitted: HashSet<Sid> = HashSet::new();
                if self.emit_at_depth(0) {
                    out.push((Binding::sid(start.clone()), Binding::sid(start.clone())));
                    emitted.insert(start.clone());
                }
                let mut depth = 0u32;
                while depth < max && !frontier.is_empty() {
                    crate::fast_path_common::bail_if_cancelled(&ctx.cancellation)?;
                    if seen_at_depth.len() >= self.max_visited {
                        return Err(QueryError::ResourceLimit(format!(
                            "Property path exceeded max visited nodes ({})",
                            self.max_visited
                        )));
                    }
                    let next_depth = depth + 1;
                    let mut next_frontier: Vec<Sid> = Vec::new();
                    for node in &frontier {
                        if let Some(nexts) = adj.get(node) {
                            for n in nexts {
                                if self.emit_at_depth(next_depth) && emitted.insert(n.clone()) {
                                    out.push((
                                        Binding::sid(start.clone()),
                                        Binding::sid(n.clone()),
                                    ));
                                }
                                if seen_at_depth.insert((n.clone(), next_depth)) {
                                    next_frontier.push(n.clone());
                                }
                            }
                        }
                    }
                    frontier = next_frontier;
                    depth = next_depth;
                }
                continue;
            }

            // BFS from start using adjacency only (no DB calls).
            let mut visited: HashSet<Sid> = HashSet::new();
            let mut queue: VecDeque<(Sid, u32)> = VecDeque::new();

            // In SPARQL mode the zero-length universe above already emitted
            // every self-pair (including this start's).
            if self.pattern.modifier == PathModifier::ZeroOrMore
                && self.emit_at_depth(0)
                && !spans_all_terms
            {
                out.push((Binding::sid(start.clone()), Binding::sid(start.clone())));
            }
            visited.insert(start.clone());
            if self.can_expand(0) {
                queue.push_back((start.clone(), 0));
            }

            let mut added_self_via_cycle = false;
            while let Some((cur, depth)) = queue.pop_front() {
                crate::fast_path_common::bail_if_cancelled(&ctx.cancellation)?;
                check_pair_limit(ctx, out.len())?;
                if visited.len() >= self.max_visited {
                    return Err(QueryError::ResourceLimit(format!(
                        "Property path exceeded max visited nodes ({})",
                        self.max_visited
                    )));
                }
                let next_depth = depth + 1;
                if let Some(nexts) = adj.get(&cur) {
                    for n in nexts {
                        if self.pattern.modifier == PathModifier::OneOrMore
                            && !added_self_via_cycle
                            && n == start
                        {
                            if self.emit_at_depth(next_depth) {
                                out.push((
                                    Binding::sid(start.clone()),
                                    Binding::sid(start.clone()),
                                ));
                            }
                            added_self_via_cycle = true;
                            continue;
                        }
                        if visited.insert(n.clone()) {
                            if self.emit_at_depth(next_depth) {
                                out.push((Binding::sid(start.clone()), Binding::sid(n.clone())));
                            }
                            if self.can_expand(next_depth) {
                                queue.push_back((n.clone(), next_depth));
                            }
                        }
                    }
                }
            }
        }

        Ok(out)
    }

    /// The nodes from which a composite hop can begin — the endpoints touched by
    /// the first step: its edges' subjects for a forward leading step, or their
    /// ref objects when the leading step is inverse. Used to seed the
    /// both-unbound closure.
    async fn composite_start_candidates(&self, ctx: &ExecutionContext<'_>) -> Result<Vec<Sid>> {
        let graphs = ctx.path_graphs()?;
        let mut seen: HashSet<Sid> = HashSet::new();
        let mut out = Vec::new();
        for pred in &self.pattern.predicates {
            // Re-encode into each graph's dict — see `reencode_pred`.
            let flakes = self
                .read_edges(ctx, &graphs, IndexType::Psot, |db| {
                    RangeMatch::predicate(reencode_pred(ctx, db, pred))
                })
                .await?;
            let mut edges: Vec<(Sid, Option<Sid>)> = flakes
                .into_iter()
                .map(|flake| match flake.o {
                    FlakeValue::Ref(o) => (flake.s, Some(o)),
                    _ => (flake.s, None),
                })
                .collect();
            if let Some(view) = self.pattern.list_view.as_deref() {
                let list_edges = crate::list_view::path_edges(ctx, &graphs, view, pred).await?;
                edges.extend(list_edges.into_iter().map(|(s, o)| (s, Some(o))));
            }
            for (s, o) in edges {
                let candidate = if self.pattern.first_inverse {
                    o
                } else {
                    Some(s)
                };
                if let Some(c) = candidate {
                    if seen.insert(c.clone()) {
                        out.push(c);
                    }
                }
            }
        }
        Ok(out)
    }

    /// Every node touched by any step of a composite path — the subjects and ref
    /// objects of all step predicates. This is the domain over which a `*`/`?`
    /// zero-length match pairs each node with itself (mirrors how the simple-path
    /// closure tracks both subjects and objects).
    ///
    /// Fx-hashed for the same reason as the closure's node set: the caller
    /// emits a self-pair per node in this set's order.
    async fn composite_domain_nodes(&self, ctx: &ExecutionContext<'_>) -> Result<FxHashSet<Sid>> {
        let graphs = ctx.path_graphs()?;
        let mut nodes: FxHashSet<Sid> = FxHashSet::default();
        let all_preds = self.pattern.predicates.iter().chain(
            self.pattern
                .sequence_steps
                .iter()
                .flat_map(|s| s.predicates.iter()),
        );
        for pred in all_preds {
            // Re-encode into each graph's dict — see `reencode_pred`.
            let flakes = self
                .read_edges(ctx, &graphs, IndexType::Psot, |db| {
                    RangeMatch::predicate(reencode_pred(ctx, db, pred))
                })
                .await?;
            for flake in flakes {
                nodes.insert(flake.s);
                if let FlakeValue::Ref(o) = flake.o {
                    nodes.insert(o);
                }
            }
            if let Some(view) = self.pattern.list_view.as_deref() {
                for (s, o) in crate::list_view::path_edges(ctx, &graphs, view, pred).await? {
                    nodes.insert(s);
                    nodes.insert(o);
                }
            }
        }
        Ok(nodes)
    }

    /// Check if a path exists between two nodes
    ///
    /// Used for reachability filter when both subject and object are bound.
    async fn path_exists(
        &self,
        ctx: &ExecutionContext<'_>,
        start: &Sid,
        target: &Sid,
    ) -> Result<bool> {
        // Bounded path: reuse the exact layered (node, depth) traversal the
        // bound-unbound form uses, so the two never disagree — a node-only
        // visited set here would suppress an intermediate that must be revisited
        // at a later depth (e.g. A→B, A→C→B, B→D; `A-[*3..3]->D` via A-C-B-D).
        if self.pattern.max_hops.is_some() {
            if let Some(lane) = self.id_lane(ctx)? {
                let target_node = lane.view.node_for_sid(target);
                let reached = self
                    .traverse_bounded_ids(ctx, &lane, start, true, Some(target))
                    .await?;
                return Ok(reached.contains(&target_node));
            }
            return Ok(self
                .traverse_bounded(ctx, start, true, Some(target))
                .await?
                .iter()
                .any(|reached| reached == target));
        }

        // Zero-length path — only when the bounds admit depth 0.
        if self.pattern.modifier == PathModifier::ZeroOrMore
            && start == target
            && self.emit_at_depth(0)
        {
            return Ok(true);
        }

        // ZeroOrOne (`p?`): zero-length (start == target) or a single direct hop.
        if self.pattern.modifier == PathModifier::ZeroOrOne {
            if start == target {
                return Ok(true);
            }
            return Ok(self
                .forward_step(ctx, start)
                .await?
                .iter()
                .any(|o| o == target));
        }

        if let Some(lane) = self.id_lane(ctx)? {
            return self.path_exists_ids(ctx, &lane, start, target).await;
        }

        let mut visited: HashSet<Sid> = HashSet::new();
        let mut queue: VecDeque<(Sid, u32)> = VecDeque::new();

        visited.insert(start.clone());
        if self.can_expand(0) {
            queue.push_back((start.clone(), 0));
        }

        while let Some((current, depth)) = queue.pop_front() {
            crate::fast_path_common::bail_if_cancelled(&ctx.cancellation)?;
            if visited.len() >= self.max_visited {
                return Err(QueryError::ResourceLimit(format!(
                    "Property path exceeded max visited nodes ({})",
                    self.max_visited
                )));
            }
            let next_depth = depth + 1;

            for obj_sid in self.forward_step(ctx, &current).await? {
                // Reaching the target at an in-bounds depth proves a path. The
                // check runs on every encounter (before the visited gate), so a
                // target first seen below `min_hops` can still match at a deeper,
                // in-range depth.
                if &obj_sid == target && self.emit_at_depth(next_depth) {
                    return Ok(true);
                }

                if visited.insert(obj_sid.clone()) && self.can_expand(next_depth) {
                    queue.push_back((obj_sid, next_depth));
                }
            }
        }

        Ok(false)
    }

    /// Try to build the batched raw-id lane for this pattern over the active
    /// view. `None` = the lane can't serve it and the caller keeps the
    /// per-node Sid traversal: no binary store, active policy (batched base
    /// reads bypass the flake-level policy filter), multi-ledger, eager
    /// materialization (reasoning overlays carry Sid-space derived facts whose
    /// namespace codes may not resolve against this store), an overlay that
    /// can't be summarized per subject, a composite path (its per-sub-step
    /// direction flips stay on the Sid lane for now), a typed predicate
    /// that exists only in novelty, or a path over more than one graph (the
    /// lane reads a single graph's index).
    fn id_lane(&self, ctx: &ExecutionContext<'_>) -> Result<Option<PathIdLane>> {
        // Raw ids name no list cell, which nothing stores.
        let walks_lists = self
            .pattern
            .list_view
            .as_deref()
            .is_some_and(|view| crate::list_view::walks_lists(&self.pattern, view));
        if self.pattern.is_composite() || walks_lists {
            return Ok(None);
        }
        let Some(store) = ctx.binary_store.as_ref() else {
            return Ok(None);
        };
        if !ctx.allow_unfiltered() || ctx.is_multi_ledger() || ctx.eager_materialization {
            return Ok(None);
        }
        let graphs = ctx.path_graphs()?;
        let [graph] = graphs.as_slice() else {
            return Ok(None);
        };
        let (overlay, to_t) = (graph.overlay, graph.to_t);
        let Some(dirty) = overlay_dirty_ids(overlay, ctx.binary_g_id, store) else {
            return Ok(None);
        };
        let store = Arc::clone(store);
        let reserved_pids = reserved_edge_pids(&store);
        let typed_pids = if self.pattern.wildcard {
            None
        } else {
            let mut pids = Vec::with_capacity(self.pattern.predicates.len());
            for pred in &self.pattern.predicates {
                match store.sid_to_p_id(pred) {
                    Some(p_id) => pids.push(p_id),
                    // Predicate unknown to the base index: base has no such
                    // edges; only novelty could. Let the Sid lane handle it.
                    None if !overlay.is_effectively_empty() => return Ok(None),
                    // No novelty either — the predicate has no edges at all;
                    // it simply contributes nothing to the expansion.
                    None => {}
                }
            }
            Some(pids)
        };
        Ok(Some(PathIdLane {
            view: FrontierView {
                store,
                g_id: ctx.binary_g_id,
                to_t,
                dirty,
                tracker: ctx.tracker.clone(),
            },
            typed_pids,
            reserved_pids,
        }))
    }

    /// Object bindings of a forward traversal from `start`: the raw-id lane
    /// when the view allows (results stay `EncodedSid` — no dictionary work in
    /// the operator, late-materialized downstream like binary-scan bindings),
    /// the Sid traversal otherwise.
    async fn traverse_forward_bindings(
        &self,
        ctx: &ExecutionContext<'_>,
        start: &Sid,
    ) -> Result<Vec<Binding>> {
        if self.pattern.modifier != PathModifier::ZeroOrOne {
            if let Some(lane) = self.id_lane(ctx)? {
                let nodes = if self.pattern.max_hops.is_some() {
                    self.traverse_bounded_ids(ctx, &lane, start, true, None)
                        .await?
                } else {
                    self.traverse_ids(ctx, &lane, start, true).await?
                };
                return Ok(nodes.iter().map(|n| lane.binding_for_node(n)).collect());
            }
        }
        let sids = self.traverse_forward(ctx, start).await?;
        Ok(sids.into_iter().map(Binding::sid).collect())
    }

    /// Source bindings of a backward traversal into `target` (mirrors
    /// [`Self::traverse_forward_bindings`]).
    async fn traverse_backward_bindings(
        &self,
        ctx: &ExecutionContext<'_>,
        target: &Sid,
    ) -> Result<Vec<Binding>> {
        if self.pattern.modifier != PathModifier::ZeroOrOne {
            if let Some(lane) = self.id_lane(ctx)? {
                let nodes = if self.pattern.max_hops.is_some() {
                    self.traverse_bounded_ids(ctx, &lane, target, false, None)
                        .await?
                } else {
                    self.traverse_ids(ctx, &lane, target, false).await?
                };
                return Ok(nodes.iter().map(|n| lane.binding_for_node(n)).collect());
            }
        }
        let sids = self.traverse_backward(ctx, target).await?;
        Ok(sids.into_iter().map(Binding::sid).collect())
    }

    /// Raw-id port of the unbounded (`*`/`+`) BFS in
    /// [`Self::traverse_forward`]/[`Self::traverse_backward`]:
    /// level-synchronous, each level expanded with one batched call instead of
    /// a probe per node, state keyed by persisted `s_id` — the dictionary is
    /// never touched for persisted results.
    async fn traverse_ids(
        &self,
        ctx: &ExecutionContext<'_>,
        lane: &PathIdLane,
        anchor: &Sid,
        forward: bool,
    ) -> Result<Vec<PathNode>> {
        let anchor_node = lane.view.node_for_sid(anchor);
        let mut visited: FxHashSet<PathNode> = FxHashSet::default();
        let mut results: Vec<PathNode> = Vec::new();
        let mut added_anchor_via_cycle = false;

        if self.pattern.modifier == PathModifier::ZeroOrMore && self.emit_at_depth(0) {
            results.push(anchor_node.clone());
        }
        visited.insert(anchor_node.clone());
        let mut frontier: Vec<PathNode> = vec![anchor_node.clone()];
        let mut depth = 0u32;

        while !frontier.is_empty() {
            crate::fast_path_common::bail_if_cancelled(&ctx.cancellation)?;
            if visited.len() >= self.max_visited {
                return Err(QueryError::ResourceLimit(format!(
                    "Property path exceeded max visited nodes ({})",
                    self.max_visited
                )));
            }
            let next_depth = depth + 1;
            let nbrs = lane.expand(ctx, self, &frontier, forward).await?;
            let mut next: Vec<PathNode> = Vec::new();
            for nb in nbrs {
                // Mirrors the Sid lane: a non-zero-length cycle back to the
                // anchor still emits it once under `+`, even though the anchor
                // is already visited.
                if self.pattern.modifier == PathModifier::OneOrMore
                    && !added_anchor_via_cycle
                    && nb == anchor_node
                {
                    if self.emit_at_depth(next_depth) {
                        results.push(nb);
                    }
                    added_anchor_via_cycle = true;
                    continue;
                }
                if visited.insert(nb.clone()) {
                    if self.emit_at_depth(next_depth) {
                        results.push(nb.clone());
                    }
                    if self.can_expand(next_depth) {
                        next.push(nb);
                    }
                }
            }
            frontier = next;
            depth = next_depth;
        }

        Ok(results)
    }

    /// Raw-id port of [`Self::traverse_bounded`]: identical layered
    /// `(node, depth)` semantics — per-level dedup only, so a node first
    /// reached below `min_hops` can still be reached on a longer in-range
    /// path — with each level expanded in one batched call.
    async fn traverse_bounded_ids(
        &self,
        ctx: &ExecutionContext<'_>,
        lane: &PathIdLane,
        anchor: &Sid,
        forward: bool,
        stop_at: Option<&Sid>,
    ) -> Result<Vec<PathNode>> {
        let max = self
            .pattern
            .max_hops
            .expect("bounded traversal needs max_hops");
        let anchor_node = lane.view.node_for_sid(anchor);
        let stop_node = stop_at.map(|s| lane.view.node_for_sid(s));
        let mut emitted: Vec<PathNode> = Vec::new();
        let mut emitted_set: FxHashSet<PathNode> = FxHashSet::default();
        // Counts distinct (node, depth) pairs like the Sid lane's
        // `seen_at_depth` (each level's expansion is already deduped).
        let mut expanded_pairs: usize = 1;
        if self.emit_at_depth(0) {
            emitted.push(anchor_node.clone());
            emitted_set.insert(anchor_node.clone());
            // Existence probe: stop as soon as the target is reached in range.
            if stop_node.as_ref() == Some(&anchor_node) {
                return Ok(emitted);
            }
        }

        let mut frontier: Vec<PathNode> = vec![anchor_node];
        let mut depth = 0u32;
        'levels: while depth < max && !frontier.is_empty() {
            crate::fast_path_common::bail_if_cancelled(&ctx.cancellation)?;
            if expanded_pairs >= self.max_visited {
                return Err(QueryError::ResourceLimit(format!(
                    "Property path exceeded max visited nodes ({})",
                    self.max_visited
                )));
            }
            let next_depth = depth + 1;
            let nbrs = lane.expand(ctx, self, &frontier, forward).await?;
            expanded_pairs += nbrs.len();
            for nb in &nbrs {
                if self.emit_at_depth(next_depth) && emitted_set.insert(nb.clone()) {
                    emitted.push(nb.clone());
                    if stop_node.as_ref() == Some(nb) {
                        break 'levels;
                    }
                }
            }
            frontier = nbrs;
            depth = next_depth;
        }
        Ok(emitted)
    }

    /// Raw-id port of the unbounded reachability check in
    /// [`Self::path_exists`] (bounded, zero-length and `p?` forms are handled
    /// by the caller before reaching here).
    async fn path_exists_ids(
        &self,
        ctx: &ExecutionContext<'_>,
        lane: &PathIdLane,
        start: &Sid,
        target: &Sid,
    ) -> Result<bool> {
        let start_node = lane.view.node_for_sid(start);
        let target_node = lane.view.node_for_sid(target);
        let mut visited: FxHashSet<PathNode> = FxHashSet::default();
        visited.insert(start_node.clone());
        let mut frontier: Vec<PathNode> = vec![start_node];
        let mut depth = 0u32;

        while !frontier.is_empty() {
            crate::fast_path_common::bail_if_cancelled(&ctx.cancellation)?;
            if visited.len() >= self.max_visited {
                return Err(QueryError::ResourceLimit(format!(
                    "Property path exceeded max visited nodes ({})",
                    self.max_visited
                )));
            }
            let next_depth = depth + 1;
            let nbrs = lane.expand(ctx, self, &frontier, true).await?;
            let mut next: Vec<PathNode> = Vec::new();
            for nb in nbrs {
                // Checked on every encounter (before the visited gate), so a
                // target first seen below `min_hops` can still match deeper.
                if nb == target_node && self.emit_at_depth(next_depth) {
                    return Ok(true);
                }
                if visited.insert(nb.clone()) && self.can_expand(next_depth) {
                    next.push(nb);
                }
            }
            frontier = next;
            depth = next_depth;
        }
        Ok(false)
    }

    /// Execute unseeded mode (no child operator)
    ///
    /// This is called once during open() to compute all results.
    async fn execute_unseeded(&mut self, ctx: &ExecutionContext<'_>) -> Result<()> {
        // Pattern constants are encoded in the requesting query's namespace
        // space; re-encode into the active graph (as `process_correlated_row`
        // does) so a divergent-namespace endpoint traverses — and is emitted —
        // as the graph's own SID. Falls back to the raw SID when undecodable.
        let db_for_encode = ctx.path_snapshot()?;
        let reencode = |s: &Sid| -> Sid {
            crate::context::reencode_sid(ctx, db_for_encode, s).unwrap_or_else(|| s.clone())
        };
        let results = match (&self.pattern.subject, &self.pattern.object) {
            (Ref::Sid(subj), Ref::Var(_)) => {
                // Subject constant, object variable -> forward traversal
                let subj = reencode(subj);
                let reachable = self.traverse_forward_bindings(ctx, &subj).await?;
                reachable
                    .into_iter()
                    .map(|obj| (Binding::sid(subj.clone()), obj))
                    .collect()
            }
            (Ref::Var(_), Ref::Sid(obj)) => {
                // Subject variable, object constant -> backward traversal
                let obj = reencode(obj);
                let sources = self.traverse_backward_bindings(ctx, &obj).await?;
                sources
                    .into_iter()
                    .map(|subj| (subj, Binding::sid(obj.clone())))
                    .collect()
            }
            (Ref::Var(_), Ref::Var(_)) => self.compute_closure(ctx).await?,
            (Ref::Sid(subj), Ref::Sid(obj)) => {
                // Both constants: reachability check (0/1 rows). We use a dummy pair to indicate 1 row.
                let (subj, obj) = (reencode(subj), reencode(obj));
                if self.path_exists(ctx, &subj, &obj).await? {
                    vec![(Binding::sid(subj), Binding::sid(obj))]
                } else {
                    vec![]
                }
            }
            _ => {
                return Err(QueryError::InvalidQuery(
                    "Property path subject/object must be Var or Sid".to_string(),
                ));
            }
        };

        check_pair_limit(ctx, results.len())?;
        self.results_buffer = Some(results);
        self.results_idx = 0;
        Ok(())
    }

    /// Rows for a correlated row one of whose endpoints is a bound term no
    /// edge touches (a literal, say). Only a zero-length match reaches it,
    /// pairing the term with itself, and only where zero-length matches range
    /// over the graph's terms (SPARQL `*` and `?`): `+` has none, and Cypher
    /// paths range over nodes. A term no triple holds is not among the graph's
    /// terms, so it has no zero-length match either (the W3C
    /// `values_and_path` case). `other` is the other endpoint, bound to `term`
    /// when free.
    async fn term_endpoint_rows(
        &self,
        ctx: &ExecutionContext<'_>,
        child_batch: &Batch,
        row_idx: usize,
        term: &Binding,
        other: &Endpoint,
        other_var: Option<VarId>,
    ) -> Result<Vec<Vec<Binding>>> {
        if !self.zero_length_spans_all_terms() {
            return Ok(Vec::new());
        }
        let bind_other = match other {
            Endpoint::Free => true,
            Endpoint::Term(other) => {
                if !crate::object_binding::same_term_in(term, other, Some(ctx))? {
                    return Ok(Vec::new());
                }
                false
            }
            Endpoint::Node(_) | Endpoint::Nothing => return Ok(Vec::new()),
        };
        if !self.literal_in_graph(ctx, term).await? {
            return Ok(Vec::new());
        }
        let row = self
            .in_schema
            .iter()
            .map(|var| {
                if bind_other && Some(*var) == other_var {
                    return term.clone();
                }
                child_batch
                    .column(*var)
                    .map_or(Binding::Unbound, |col| col[row_idx].clone())
            })
            .collect();
        Ok(vec![row])
    }

    /// Whether a literal is a term of the path's graphs: the object of a
    /// triple the query can see. One read of the triples holding its value.
    /// An encoded literal decodes through the scope's term view.
    async fn literal_in_graph(&self, ctx: &ExecutionContext<'_>, term: &Binding) -> Result<bool> {
        let decoded;
        let term = match term {
            Binding::EncodedLit { .. } => {
                decoded =
                    crate::group_aggregate::materialize_encoded(term, ctx.term_view().as_ref())?;
                &decoded
            }
            other => other,
        };
        let Binding::Lit { val, dtc, .. } = term else {
            return Ok(false);
        };
        let graphs = ctx.path_graphs()?;
        let flakes = self
            .read_edges(ctx, &graphs, IndexType::Opst, |_| {
                RangeMatch::new().with_object(val.clone())
            })
            .await?;
        Ok(flakes.iter().any(|flake| {
            if flake.o != *val || fluree_db_core::is_reserved_reifies_predicate(&flake.p) {
                return false;
            }
            match (dtc, flake.m.as_ref().and_then(|meta| meta.lang.as_deref())) {
                (DatatypeConstraint::LangTag(want), Some(lang)) => want.as_ref() == lang,
                (DatatypeConstraint::Explicit(dt), None) => *dt == flake.dt,
                _ => false,
            }
        }))
    }

    /// Process a single child row in correlated mode
    async fn process_correlated_row(
        &self,
        ctx: &ExecutionContext<'_>,
        child_batch: &Batch,
        row_idx: usize,
    ) -> Result<Vec<Vec<Binding>>> {
        // Determine what's bound from child
        let subj_var = match &self.pattern.subject {
            Ref::Var(v) => Some(*v),
            _ => None,
        };
        let obj_var = match &self.pattern.object {
            Ref::Var(v) => Some(*v),
            _ => None,
        };

        // Get bound values from child
        let subj_binding = subj_var.and_then(|v| child_batch.column(v).map(|col| &col[row_idx]));
        let obj_binding = obj_var.and_then(|v| child_batch.column(v).map(|col| &col[row_idx]));

        // The snapshot the path's graphs share a namespace table with.
        let db_for_encode = ctx.path_snapshot()?;

        // Resolve each endpoint from its constant or the child's binding.
        //
        // Note: lowering may produce `Ref::Iri` constants to support cross-ledger joins.
        // For property paths we must traverse SIDs, so we opportunistically encode IRIs
        // against the selected active graph's namespace table.
        let binary_store = ctx.binary_store.as_ref();
        let resolve = |term: &Ref, binding: Option<&Binding>| -> Result<Endpoint> {
            // An IRI is a node, one the ledger has never seen included (it
            // encodes under the empty namespace, and no edge touches it).
            let iri_endpoint = |iri: &str, as_term: Binding| match db_for_encode.encode_iri(iri) {
                Some(sid) => Endpoint::Node(sid),
                None => Endpoint::Term(as_term),
            };
            Ok(match term {
                // Re-encode a pattern-constant endpoint into the active graph
                // (like the `Ref::Iri` arm) so a divergent-namespace endpoint
                // matches; falls back to the raw SID when undecodable.
                Ref::Sid(s) => Endpoint::Node(
                    crate::context::reencode_sid(ctx, db_for_encode, s)
                        .unwrap_or_else(|| s.clone()),
                ),
                Ref::Iri(iri) => iri_endpoint(iri, Binding::Iri(iri.clone())),
                Ref::Var(_) => match binding {
                    None | Some(Binding::Unbound) => Endpoint::Free,
                    // A poisoned correlation value matches nothing.
                    Some(Binding::Poisoned) => Endpoint::Nothing,
                    Some(Binding::Sid { sid: s, .. }) => Endpoint::Node(s.clone()),
                    Some(b @ (Binding::IriMatch { iri, .. } | Binding::Iri(iri))) => {
                        iri_endpoint(iri, b.clone())
                    }
                    // Indexed BinaryScan emits late-materialized EncodedSid for a
                    // correlated path endpoint (e.g. the ?mid of `?s p1 ?mid . ?mid p2+ ?o`
                    // with a bound subject), and a batched join lane binds a subject
                    // minted since the last index by its novelty id. Resolve the id
                    // (only meaningful within this single ledger, which property paths
                    // already require) to its IRI through the novelty-aware graph view,
                    // then re-encode against the same graph — matching the
                    // `IriMatch`/`Iri` arms above. Subject ids are the store's, the same
                    // in every graph, so a decoder with no graph resolves it whatever
                    // graphs are active. An id that cannot be resolved is an error, not
                    // an unbound endpoint.
                    Some(b @ Binding::EncodedSid { s_id, .. }) => {
                        let view = ctx
                            .term_view()
                            .or_else(|| {
                                binary_store.map(|store| {
                                    fluree_db_binary_index::TermView::new(
                                        Arc::clone(store),
                                        ctx.dict_novelty.clone(),
                                    )
                                    .with_namespace_codes_fallback(
                                        ctx.namespace_codes_fallback.clone(),
                                    )
                                    .with_tracker(ctx.tracker.clone())
                                })
                            })
                            .ok_or_else(|| {
                                QueryError::Internal(format!(
                                    "property path endpoint {b:?} has no store to decode it"
                                ))
                            })?;
                        let iri = view
                            .resolve_subject_iri(*s_id)
                            .map_err(|e| QueryError::from_io("property path endpoint", e))?;
                        iri_endpoint(&iri, b.clone())
                    }
                    // A predicate the scan reached in predicate position (`ex:s1 ?p ?o .
                    // ?p ex:parentProp+ ?super`).
                    Some(b @ Binding::EncodedPid { p_id }) => {
                        let iri = binary_store
                            .and_then(|st| st.resolve_predicate_iri(*p_id))
                            .ok_or_else(|| {
                                QueryError::Internal(format!(
                                    "property path endpoint {b:?} names no predicate"
                                ))
                            })?;
                        iri_endpoint(iri, b.clone())
                    }
                    // A literal, or any other value that is no node.
                    Some(other) => Endpoint::Term(other.clone()),
                },
            })
        };

        let subj = resolve(&self.pattern.subject, subj_binding)?;
        let obj = resolve(&self.pattern.object, obj_binding)?;
        let (subj_sid, obj_sid) = match (subj, obj) {
            (Endpoint::Nothing, _) | (_, Endpoint::Nothing) => return Ok(Vec::new()),
            (Endpoint::Term(term), other) => {
                return self
                    .term_endpoint_rows(ctx, child_batch, row_idx, &term, &other, obj_var)
                    .await;
            }
            (other, Endpoint::Term(term)) => {
                return self
                    .term_endpoint_rows(ctx, child_batch, row_idx, &term, &other, subj_var)
                    .await;
            }
            (subj, obj) => (subj.into_node(), obj.into_node()),
        };

        // Determine execution mode based on what's bound
        match (subj_sid, obj_sid) {
            (Some(start), None) => {
                // Subject bound, object unbound -> forward traversal
                let reachable = self.traverse_forward_bindings(ctx, &start).await?;

                // Build output rows
                let mut rows = Vec::with_capacity(reachable.len());
                for obj in reachable {
                    let mut row: Vec<Binding> = Vec::with_capacity(self.in_schema.len());
                    // Copy child bindings
                    for var in self.in_schema.iter() {
                        if let Some(col) = child_batch.column(*var) {
                            row.push(col[row_idx].clone());
                        } else if Some(*var) == obj_var {
                            row.push(obj.clone());
                        } else if Some(*var) == subj_var {
                            row.push(Binding::sid(start.clone()));
                        } else {
                            row.push(Binding::Unbound);
                        }
                    }
                    rows.push(row);
                }
                Ok(rows)
            }
            (None, Some(target)) => {
                // Object bound, subject unbound -> backward traversal
                let sources = self.traverse_backward_bindings(ctx, &target).await?;

                let mut rows = Vec::with_capacity(sources.len());
                for subj in sources {
                    let mut row: Vec<Binding> = Vec::with_capacity(self.in_schema.len());
                    for var in self.in_schema.iter() {
                        if let Some(col) = child_batch.column(*var) {
                            row.push(col[row_idx].clone());
                        } else if Some(*var) == subj_var {
                            row.push(subj.clone());
                        } else if Some(*var) == obj_var {
                            row.push(Binding::sid(target.clone()));
                        } else {
                            row.push(Binding::Unbound);
                        }
                    }
                    rows.push(row);
                }
                Ok(rows)
            }
            (Some(start), Some(target)) => {
                // Both bound -> reachability filter
                let exists = self.path_exists(ctx, &start, &target).await?;
                if exists {
                    // Keep this row unchanged
                    let mut row: Vec<Binding> = Vec::with_capacity(self.in_schema.len());
                    for var in self.in_schema.iter() {
                        if let Some(col) = child_batch.column(*var) {
                            row.push(col[row_idx].clone());
                        } else {
                            row.push(Binding::Unbound);
                        }
                    }
                    Ok(vec![row])
                } else {
                    // Filter out this row
                    Ok(vec![])
                }
            }
            (None, None) => {
                // Neither bound in correlated mode: treat as a bounded full closure for this predicate.
                // This commonly happens when the only child is the seed operator.
                let pairs = self.compute_closure(ctx).await?;
                let mut rows = Vec::with_capacity(pairs.len());
                for (subj, obj) in pairs {
                    let mut row: Vec<Binding> = Vec::with_capacity(self.in_schema.len());
                    for var in self.in_schema.iter() {
                        if let Some(col) = child_batch.column(*var) {
                            row.push(col[row_idx].clone());
                        } else if Some(*var) == subj_var {
                            row.push(subj.clone());
                        } else if Some(*var) == obj_var {
                            row.push(obj.clone());
                        } else {
                            row.push(Binding::Unbound);
                        }
                    }
                    rows.push(row);
                }
                Ok(rows)
            }
        }
    }
}

#[async_trait]
impl Operator for PropertyPathOperator {
    fn plan_children(&self) -> Vec<crate::plan_node::PlanChild<'_>> {
        self.child
            .as_deref()
            .map(|c| vec![crate::plan_node::PlanChild::child(c)])
            .unwrap_or_default()
    }
    fn children_mut(&mut self) -> Vec<&mut crate::operator::BoxedOperator> {
        self.child.iter_mut().collect()
    }
    fn schema(&self) -> &[VarId] {
        effective_schema(&self.out_schema, &self.in_schema)
    }

    async fn open(&mut self, ctx: &ExecutionContext<'_>) -> Result<()> {
        if let Some(child) = &mut self.child {
            // Correlated mode: open child
            child.open(ctx).await?;
        } else {
            // Unseeded mode: execute traversal now
            self.execute_unseeded(ctx).await?;
        }
        self.state = OperatorState::Open;
        Ok(())
    }

    async fn next_batch(&mut self, ctx: &ExecutionContext<'_>) -> Result<Option<Batch>> {
        if self.state != OperatorState::Open {
            return Ok(None);
        }

        if self.child.is_none() {
            // Unseeded mode: return buffered results
            let results = self
                .results_buffer
                .as_ref()
                .ok_or_else(|| QueryError::OperatorNotOpened)?;

            if self.results_idx >= results.len() {
                self.state = OperatorState::Exhausted;
                return Ok(None);
            }

            // Build a batch from results
            const BATCH_SIZE: usize = 1024;
            let end = std::cmp::min(self.results_idx + BATCH_SIZE, results.len());
            let batch_results = &results[self.results_idx..end];
            self.results_idx = end;

            if batch_results.is_empty() {
                self.state = OperatorState::Exhausted;
                return Ok(None);
            }
            // Each emitted row is charged, as a scan charges its rows.
            ctx.tracker.consume_fuel(
                batch_results.len() as u64 * fluree_db_core::tracking::schedule::PER_ROW_MICRO_FUEL,
            )?;

            // A both-constant path (e.g. `:a0 (:p)* :a1`, pp36) binds no
            // variables, so `in_schema` is empty and `Batch::new` would infer
            // `len = 0` from the missing first column, silently dropping the
            // existence row (`test_batch_new_loses_len_for_empty_schema`).
            // Mirror `GraphOperator`/`SubqueryOperator::drain_buffer`: emit an
            // empty-schema batch that preserves the row count (out_schema is
            // also empty here, so there is nothing to trim).
            if self.in_schema.is_empty() {
                return Ok(Some(Batch::empty_schema_with_len(batch_results.len())));
            }

            // Build columns
            let mut columns: Vec<Vec<Binding>> = self
                .in_schema
                .iter()
                .map(|_| Vec::with_capacity(batch_results.len()))
                .collect();

            let subj_var = match &self.pattern.subject {
                Ref::Var(v) => Some(*v),
                _ => None,
            };
            let obj_var = match &self.pattern.object {
                Ref::Var(v) => Some(*v),
                _ => None,
            };

            for (subj, obj) in batch_results {
                for (col_idx, var) in self.in_schema.iter().enumerate() {
                    if Some(*var) == subj_var {
                        columns[col_idx].push(subj.clone());
                    } else if Some(*var) == obj_var {
                        columns[col_idx].push(obj.clone());
                    } else {
                        columns[col_idx].push(Binding::Unbound);
                    }
                }
            }

            let batch = crate::dataset_operator::stamp_if_armed(
                Batch::new(self.in_schema.clone(), columns)?,
                ctx,
            )?;
            return Ok(trim_batch(&self.out_schema, batch));
        }

        // Correlated mode: process child rows
        loop {
            // Get next child batch if needed
            if self.current_child_batch.is_none() {
                let child = self.child.as_mut().unwrap();
                match child.next_batch(ctx).await? {
                    Some(batch) if !batch.is_empty() => {
                        self.current_child_batch = Some(batch);
                        self.current_child_row = 0;
                    }
                    Some(_) => continue, // Empty batch, try next
                    None => {
                        self.state = OperatorState::Exhausted;
                        return Ok(None);
                    }
                }
            }

            let child_batch = self.current_child_batch.as_ref().unwrap();

            // Process rows from current child batch
            let mut all_rows: Vec<Vec<Binding>> = Vec::new();

            while self.current_child_row < child_batch.len() {
                let rows = self
                    .process_correlated_row(ctx, child_batch, self.current_child_row)
                    .await?;
                self.current_child_row += 1;
                all_rows.extend(rows);

                // Return batch if we have enough rows
                if all_rows.len() >= 1024 {
                    break;
                }
            }

            // Clear current batch if exhausted
            if self.current_child_row >= child_batch.len() {
                self.current_child_batch = None;
            }

            if !all_rows.is_empty() {
                ctx.tracker.consume_fuel(
                    all_rows.len() as u64 * fluree_db_core::tracking::schedule::PER_ROW_MICRO_FUEL,
                )?;
                // Same empty-schema guard as unseeded mode (pp36): a
                // both-constant path over a variable-free child produces rows
                // with no columns; preserve the row count instead of letting
                // `Batch::new` collapse it to zero.
                if self.in_schema.is_empty() {
                    return Ok(Some(Batch::empty_schema_with_len(all_rows.len())));
                }

                // Build batch from rows
                let mut columns: Vec<Vec<Binding>> = self
                    .in_schema
                    .iter()
                    .map(|_| Vec::with_capacity(all_rows.len()))
                    .collect();

                for row in all_rows {
                    for (col_idx, binding) in row.into_iter().enumerate() {
                        columns[col_idx].push(binding);
                    }
                }

                let batch = crate::dataset_operator::stamp_if_armed(
                    Batch::new(self.in_schema.clone(), columns)?,
                    ctx,
                )?;
                return Ok(trim_batch(&self.out_schema, batch));
            }

            // No rows from this batch, try next
        }
    }

    fn close(&mut self) {
        if let Some(ref mut child) = self.child {
            child.close();
        }
        self.results_buffer = None;
        self.current_child_batch = None;
        self.state = OperatorState::Closed;
    }

    fn estimated_rows(&self) -> Option<usize> {
        // Hard to estimate for transitive traversal
        None
    }
}

/// Batched raw-id lane for one (non-composite) property-path traversal: the
/// shared frontier view plus this pattern's resolved predicate set.
struct PathIdLane {
    view: FrontierView,
    /// Base p_ids of the traversed predicates (alternation = several).
    /// `None` = wildcard path (any non-reserved node→node edge).
    typed_pids: Option<Vec<u32>>,
    /// Reserved edge predicates (`rdf:type`, `f:reifies*`) as base p_ids,
    /// dropped from wildcard expansion.
    reserved_pids: FxHashSet<u32>,
}

impl PathIdLane {
    /// The output binding for a traversal result: persisted nodes stay raw
    /// (`EncodedSid`, late-materialized downstream); novelty-only nodes carry
    /// their Sid.
    fn binding_for_node(&self, node: &PathNode) -> Binding {
        match node {
            PathNode::Id(s_id) => Binding::encoded_sid(*s_id),
            PathNode::Novel(sid) => Binding::sid(sid.clone()),
        }
    }

    /// One hop for the whole frontier: batched galloping sweeps for clean
    /// persisted nodes, per-node Sid probes (which merge novelty) for
    /// dirty/novelty-only ones. Returns the deduped union of neighbor nodes —
    /// including already-visited ones; the caller applies its own
    /// visited/emit rules. Persisted ids come back sorted for determinism.
    async fn expand(
        &self,
        ctx: &ExecutionContext<'_>,
        op: &PropertyPathOperator,
        frontier: &[PathNode],
        forward: bool,
    ) -> Result<Vec<PathNode>> {
        // Forward traversal of a forward step (and backward of an inverse
        // step) follows out-edges; the opposite pairings follow in-edges —
        // the raw-id analogue of `read_step`'s SPOT/POST direction choice.
        let use_post = if forward {
            op.pattern.first_inverse
        } else {
            !op.pattern.first_inverse
        };
        let (use_out, use_in) = (!use_post, use_post);

        let mut batched: Vec<u64> = Vec::new();
        let mut fallback: Vec<Sid> = Vec::new();
        for node in frontier {
            match node {
                PathNode::Id(s_id) if self.view.is_clean(*s_id, use_out, use_in) => {
                    batched.push(*s_id);
                }
                PathNode::Id(_) => fallback.push(self.view.sid_for_node(node)?),
                PathNode::Novel(sid) => fallback.push(sid.clone()),
            }
        }
        batched.sort_unstable();
        batched.dedup();
        tracing::debug!(
            batched = batched.len(),
            fallback = fallback.len(),
            forward,
            "property path raw-id expand"
        );

        let mut pairs: Vec<(u64, u64)> = Vec::new();
        if !batched.is_empty() {
            if use_post {
                let keep = |p_id: u32| match &self.typed_pids {
                    Some(pids) => pids.contains(&p_id),
                    None => !self.reserved_pids.contains(&p_id),
                };
                self.view.in_edges(&batched, keep, &mut pairs)?;
            } else {
                match &self.typed_pids {
                    Some(pids) => {
                        for p_id in pids {
                            self.view.out_typed(*p_id, &batched, &mut pairs)?;
                        }
                    }
                    None => {
                        self.view
                            .out_wildcard(&batched, &self.reserved_pids, &mut pairs)?;
                    }
                }
            }
        }

        let mut seen_ids: FxHashSet<u64> = FxHashSet::default();
        let mut ids: Vec<u64> = Vec::new();
        for (_, dst) in pairs {
            if seen_ids.insert(dst) {
                ids.push(dst);
            }
        }
        ids.sort_unstable();
        let mut out: Vec<PathNode> = ids.into_iter().map(PathNode::Id).collect();

        if !fallback.is_empty() {
            let mut seen_novel: FxHashSet<Sid> = FxHashSet::default();
            for sid in &fallback {
                let nbrs = if forward {
                    op.forward_step(ctx, sid).await?
                } else {
                    op.backward_step(ctx, sid).await?
                };
                for nb in nbrs {
                    match self.view.node_for_sid(&nb) {
                        PathNode::Id(id) => {
                            if seen_ids.insert(id) {
                                out.push(PathNode::Id(id));
                            }
                        }
                        PathNode::Novel(sid) => {
                            if seen_novel.insert(sid.clone()) {
                                out.push(PathNode::Novel(sid));
                            }
                        }
                    }
                }
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ir::triple::Ref;
    use fluree_db_core::Sid;

    fn make_pattern(subj: Ref, pred: Sid, modifier: PathModifier, obj: Ref) -> PropertyPathPattern {
        PropertyPathPattern::new(subj, pred, modifier, obj)
    }

    /// An encoded endpoint the context cannot decode is an error, not an
    /// unbound endpoint that would pair the row with the whole closure.
    #[test]
    fn undecodable_encoded_endpoint_is_an_error() {
        let pattern = make_pattern(
            Ref::Var(VarId(0)),
            Sid::new(2, "next"),
            PathModifier::OneOrMore,
            Ref::Var(VarId(1)),
        );
        let op = PropertyPathOperator::with_defaults(None, pattern);
        let child = Batch::new(
            Arc::from(vec![VarId(0)].into_boxed_slice()),
            vec![vec![Binding::encoded_sid(7)]],
        )
        .expect("batch");
        // A context with no index has no view to decode an id through.
        let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
        let vars = crate::var_registry::VarRegistry::new();
        let ctx = ExecutionContext::new(&snapshot, &vars);
        let result = futures::executor::block_on(op.process_correlated_row(&ctx, &child, 0));
        assert!(
            matches!(&result, Err(e) if e.to_string().contains("property path endpoint")),
            "{result:?}"
        );
    }

    /// A literal endpoint is a term no edge touches. One no triple holds is not
    /// among the graph's terms either, so not even a zero-length match reaches
    /// it (the W3C `values_and_path` case), and it is not an unbound endpoint
    /// ranging over the closure.
    #[test]
    fn literal_no_triple_holds_has_no_match() {
        let lit = Binding::lit(FlakeValue::Long(30), Sid::new(2, "integer"));
        let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
        let vars = crate::var_registry::VarRegistry::new();
        let ctx = ExecutionContext::new(&snapshot, &vars);
        let child = Batch::new(
            Arc::from(vec![VarId(0)].into_boxed_slice()),
            vec![vec![lit]],
        )
        .expect("batch");
        for modifier in [
            PathModifier::ZeroOrMore,
            PathModifier::ZeroOrOne,
            PathModifier::OneOrMore,
        ] {
            let pattern = make_pattern(
                Ref::Var(VarId(0)),
                Sid::new(2, "next"),
                modifier,
                Ref::Var(VarId(1)),
            );
            let op = PropertyPathOperator::with_defaults(None, pattern);
            let rows = futures::executor::block_on(op.process_correlated_row(&ctx, &child, 0))
                .expect("rows");
            assert!(rows.is_empty(), "{modifier:?}: {rows:?}");
        }
    }

    /// A path with both ends free computes all its pairs before it returns
    /// a row. Past the context's pair limit it fails instead of holding them.
    #[test]
    fn an_unseeded_path_stops_at_the_pair_limit() {
        use fluree_db_reasoner::{DerivedFactsBuilder, FrozenSameAs};
        const NODES: usize = 10;
        let next = Sid::new(100, "next");
        let node = |i: usize| Sid::new(100, format!("n{i}"));
        let mut builder = DerivedFactsBuilder::with_capacity(NODES);
        builder.extend((0..NODES - 1).map(|i| {
            fluree_db_core::Flake::new(
                node(i),
                next.clone(),
                FlakeValue::Ref(node(i + 1)),
                fluree_db_core::edge::id_datatype_sid(),
                1,
                true,
                None,
            )
        }));
        let overlay = builder.build(FrozenSameAs::empty(), 1);
        let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
        let vars = crate::var_registry::VarRegistry::new();
        let pairs = |limit: Option<usize>| -> Result<usize> {
            let mut ctx =
                ExecutionContext::with_time_and_overlay(&snapshot, &vars, 1, None, &overlay);
            if let Some(limit) = limit {
                ctx = ctx.with_path_pair_limit(limit);
            }
            let pattern = make_pattern(
                Ref::Var(VarId(0)),
                next.clone(),
                PathModifier::OneOrMore,
                Ref::Var(VarId(1)),
            );
            let mut op = PropertyPathOperator::with_defaults(None, pattern);
            futures::executor::block_on(async {
                op.open(&ctx).await?;
                let mut rows = 0;
                while let Some(batch) = op.next_batch(&ctx).await? {
                    rows += batch.len();
                }
                Ok(rows)
            })
        };
        let closure = NODES * (NODES - 1) / 2;
        assert_eq!(pairs(None).expect("no limit"), closure);
        assert_eq!(pairs(Some(closure)).expect("at the limit"), closure);
        assert!(
            matches!(pairs(Some(closure - 1)), Err(QueryError::ResourceLimit(_))),
            "a closure one pair over the limit must fail"
        );
    }

    #[test]
    fn test_property_path_schema_forward() {
        // Subject constant, object variable -> schema has only object var
        let pattern = make_pattern(
            Ref::Sid(Sid::new(1, "alice")),
            Sid::new(2, "knows"),
            PathModifier::OneOrMore,
            Ref::Var(VarId(0)),
        );

        let op: PropertyPathOperator = PropertyPathOperator::with_defaults(None, pattern);

        assert_eq!(op.schema(), &[VarId(0)]);
    }

    #[test]
    fn test_property_path_schema_backward() {
        // Subject variable, object constant -> schema has only subject var
        let pattern = make_pattern(
            Ref::Var(VarId(0)),
            Sid::new(2, "knows"),
            PathModifier::ZeroOrMore,
            Ref::Sid(Sid::new(1, "bob")),
        );

        let op: PropertyPathOperator = PropertyPathOperator::with_defaults(None, pattern);

        assert_eq!(op.schema(), &[VarId(0)]);
    }

    #[test]
    fn test_property_path_schema_both_vars() {
        // Both subject and object are variables
        let pattern = make_pattern(
            Ref::Var(VarId(0)),
            Sid::new(2, "knows"),
            PathModifier::OneOrMore,
            Ref::Var(VarId(1)),
        );

        let op: PropertyPathOperator = PropertyPathOperator::with_defaults(None, pattern);

        assert_eq!(op.schema(), &[VarId(0), VarId(1)]);
    }

    #[test]
    fn test_property_path_max_visited_configurable() {
        let pattern = make_pattern(
            Ref::Sid(Sid::new(1, "alice")),
            Sid::new(2, "knows"),
            PathModifier::OneOrMore,
            Ref::Var(VarId(0)),
        );

        let op: PropertyPathOperator = PropertyPathOperator::new(None, pattern, 100);

        assert_eq!(op.max_visited, 100);
    }
}
