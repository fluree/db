//! WHERE clause planning and operator building
//!
//! Builds operators for WHERE clause patterns including:
//! - Triple patterns (DatasetOperator / BinaryScanOperator, NestedLoopJoinOperator)
//! - Filter patterns (FilterOperator)
//! - Optional patterns (OptionalOperator)
//! - Values patterns (ValuesOperator)
//! - Bind patterns (BindOperator)
//! - Union patterns (UnionOperator)
//! - And more...

use crate::binary_scan::EmitMask;
use crate::bind::BindOperator;
use crate::bm25::Bm25SearchOperator;
use crate::cyclic_bgp::{analyze_cyclic_bgp, CyclicBgpOperator};
use crate::distinct::DistinctOperator;
use crate::error::{QueryError, Result};
use crate::eval::{expression_is_duplication_safe, PreparedBoolExpression};
use crate::exists::ExistsOperator;
use crate::filter::{contains_exists, FilterOperator};
use crate::hash_join::HashJoinPlanner;
use crate::ir::pattern::bind_referenced_vars;
use crate::ir::triple::{Ref, Term, TriplePattern};
use crate::ir::{CompareOp, Expression, Function, Pattern};
use crate::join::NestedLoopJoinOperator;
use crate::minus::MinusOperator;
use crate::operator::inline::InlineOperator;
use crate::operator::{BoxedOperator, Operator};
use crate::optional::{GroupedPatternOptionalBuilder, OptionalOperator, PlanTreeOptionalBuilder};
use crate::planner::{
    analyze_property_join, is_property_join, must_bind_vars, reorder_patterns_for_goal,
    BindTargets, SeedVars,
};
use crate::property_join::PropertyJoinOperator;
use crate::property_path::PropertyPathOperator;
use crate::range_semijoin::{RangeSemiJoinCondition, RangeSemiJoinOperator};
use crate::seed::EmptyOperator;
use crate::semijoin::SemijoinOperator;
use crate::subquery::SubqueryOperator;
use crate::temporal_mode::PlanningContext;
use crate::union::UnionOperator;
use crate::values::ValuesOperator;
use crate::var_registry::VarId;
use fluree_db_core::{IndexType, ObjectBounds, StatsView};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use super::pushdown::extract_bounds_from_filters;

// ============================================================================
// Edge-annotation IR expansion (M1b)
// ============================================================================
//
// `Pattern::EdgeAnnotation { edge, annotation, body }` is flattened
// at planner time into the body, the reifier's `rdf:reifies` link with
// its term components, and an existence check on the base edge. The
// standard scan / join machinery handles the rest. Policy on the link is
// checked on its triple term (`QueryPolicyEnforcer::term_visible`).

/// Expand every `Pattern::EdgeAnnotation` in `patterns` into its
/// triple-chain equivalent, recursing through every container pattern (`Optional`, `Union`, `Minus`, `Exists`,
/// `NotExists`, `Graph`, `Service`, `Subquery`).
///
/// Each expanded triple chain is wrapped in
/// [`Pattern::DefaultGraphSource`] so the f:reifies* lookups
/// correlate per source under multi-source default-graph queries
/// (`from: [g1, g2]`). The wrapper is suppressed when the expansion
/// runs inside an explicit `Pattern::Graph` — that wrapper already
/// scopes execution to a single graph per iteration, so the extra
/// per-source layer would be redundant.
///
/// Exposed at crate scope so `/explain` can run the same expansion
/// the executor does — otherwise edge-annotation queries would
/// surface as empty in the explain output.
pub fn expand_edge_annotation_patterns(patterns: &[Pattern]) -> Vec<Pattern> {
    expand_edge_annotation_patterns_for(patterns, true)
}

/// [`expand_edge_annotation_patterns`], wrapping each chain in
/// [`Pattern::DefaultGraphSource`] only when `union` says the default graph
/// is a union of two or more graphs. Otherwise the chain stays in the
/// enclosing block, where the planner orders it with everything else.
pub fn expand_edge_annotation_patterns_for(patterns: &[Pattern], union: bool) -> Vec<Pattern> {
    let mut out = Vec::with_capacity(patterns.len());
    for p in patterns {
        expand_one_into(p.clone(), &mut out, !union);
    }
    sink_filters_into_annotation_chains(&mut out);
    out
}

/// Cheap, allocation-free check for any `Pattern::EdgeAnnotation`
/// anywhere in the tree. Lets the WHERE
/// planner skip the `expand_edge_annotation_patterns` clone+rebuild on
/// the common non-RDF-1.2 path. Exhaustive over `Pattern` so a new
/// container variant forces a decision here rather than silently hiding
/// an annotation from expansion.
pub(crate) fn pattern_tree_has_edge_annotation(patterns: &[Pattern]) -> bool {
    patterns.iter().any(|p| match p {
        Pattern::EdgeAnnotation { .. } => true,
        Pattern::Optional(inner)
        | Pattern::Minus(inner)
        | Pattern::Exists(inner)
        | Pattern::NotExists(inner) => pattern_tree_has_edge_annotation(inner),
        Pattern::Union(branches) => branches.iter().any(|b| pattern_tree_has_edge_annotation(b)),
        Pattern::Graph { patterns, .. } => pattern_tree_has_edge_annotation(patterns),
        Pattern::Service(sp) => pattern_tree_has_edge_annotation(&sp.patterns),
        Pattern::Lookup(block) => pattern_tree_has_edge_annotation(&block.patterns),
        Pattern::Subquery(sq) => pattern_tree_has_edge_annotation(&sq.patterns),
        Pattern::DefaultGraphSource { patterns } => pattern_tree_has_edge_annotation(patterns),
        Pattern::Triple(_)
        | Pattern::ListView(_)
        | Pattern::PropertyPath(_)
        | Pattern::TermComponents(_)
        | Pattern::ShortestPath(_)
        | Pattern::Filter(_)
        | Pattern::Bind { .. }
        | Pattern::Unwind { .. }
        | Pattern::Values { .. }
        | Pattern::IndexSearch(_)
        | Pattern::VectorSearch(_)
        | Pattern::R2rml(_)
        | Pattern::GeoSearch(_)
        | Pattern::S2Search(_) => false,
    })
}

fn expand_one_into(pattern: Pattern, out: &mut Vec<Pattern>, one_graph: bool) {
    match pattern {
        Pattern::EdgeAnnotation {
            edge,
            annotation,
            body,
            term,
        } => {
            // Build the chain (the body, the annotation's link to the edge,
            // and the edge) into a local vector. It is wrapped in
            // `Pattern::DefaultGraphSource` when the default graph is a union,
            // so the per-source iteration correlates them; otherwise one graph
            // is in scope and the chain joins its enclosing block.
            //
            // The order is the planner's tie-break: the body and the link are
            // probes by reifier, and the term's components then decode from
            // the bound term. Estimates still decide where they differ (a
            // constant subject anchors the components through the term
            // dictionary).
            //
            // Annotation syntax asserts its triple (RDF 1.2): a reifier may
            // reify a triple that is not asserted, and such a link must not
            // match `s p o {| … |}`. The components bind every position of the
            // edge, so the edge only checks existence; as a joined triple the
            // planner drove from it, scanning the whole predicate (LDBC IC7).
            let base_edge = Pattern::Exists(vec![Pattern::Triple(edge.clone())]);
            let mut chain: Vec<Pattern> = Vec::new();

            // 1. Body patterns (recursively expanded so nested annotations —
            //    though M0 rejects them — flatten too). The body inherits
            //    this expansion's wrapper context.
            for inner in body {
                expand_one_into(inner, &mut chain, true);
            }

            // 2. The annotation's `rdf:reifies` link to the edge's triple
            //    term, related to its components.
            let reifies = Ref::Sid(fluree_db_core::Sid::new(
                fluree_vocab::namespaces::RDF,
                fluree_vocab::rdf_names::REIFIES,
            ));
            crate::ir::term_components::link_patterns(
                annotation,
                edge,
                reifies,
                || term,
                &|_| None,
                &mut chain,
            );
            chain.push(base_edge);

            // Under a default-graph union the `DefaultGraphSource` wrapper
            // switches the execution context to one member at a time, so the
            // body and the link come from the same graph.

            if one_graph {
                // One graph is in scope (an enclosing `Pattern::Graph`, or a
                // default graph that is not a union), so no correlation layer
                // is needed and the chain joins its enclosing block.
                out.extend(chain);
            } else {
                out.push(Pattern::DefaultGraphSource { patterns: chain });
            }
        }

        // Recurse into compound containers so nested EdgeAnnotation
        // patterns inside Optional/Union/Minus/Exists/NotExists/
        // Graph/Service/Subquery get expanded too. The `map_subpatterns`
        // helper rebuilds the surrounding container around the result.
        Pattern::Graph { .. } => {
            // Inside an explicit Pattern::Graph, expansion must
            // suppress the DefaultGraphSource wrapper — propagate
            // `one_graph = true`.
            let expanded = pattern
                .map_subpatterns(&mut |inner| expand_edge_annotation_patterns_inside_graph(&inner));
            out.push(expanded);
        }
        Pattern::Optional(_)
        | Pattern::Minus(_)
        | Pattern::Exists(_)
        | Pattern::NotExists(_)
        | Pattern::Union(_)
        | Pattern::Service(_)
        | Pattern::Subquery(_)
        | Pattern::DefaultGraphSource { .. } => {
            // Container patterns inherit the current `one_graph` context.
            let was_inside = one_graph;
            let expanded = pattern.map_subpatterns(&mut |inner| {
                let mut out = Vec::with_capacity(inner.len());
                for p in inner {
                    expand_one_into(p, &mut out, was_inside);
                }
                sink_filters_into_annotation_chains(&mut out);
                out
            });
            out.push(expanded);
        }

        other => out.push(other),
    }
}

/// Recursive entry that propagates `one_graph = true`. Used by the
/// `Pattern::Graph` arm above so its inner subtree doesn't synthesize
/// a redundant `DefaultGraphSource`.
fn expand_edge_annotation_patterns_inside_graph(patterns: &[Pattern]) -> Vec<Pattern> {
    let mut out = Vec::with_capacity(patterns.len());
    for p in patterns {
        expand_one_into(p.clone(), &mut out, true);
    }
    sink_filters_into_annotation_chains(&mut out);
    out
}

/// Copy a `FILTER` into the [`Pattern::DefaultGraphSource`] wrapper that binds
/// every variable it mentions.
///
/// [`expand_edge_annotation_patterns`] wraps each expanded annotation chain in
/// `DefaultGraphSource`. [`collect_inner_join_block`] collects `Values`,
/// `Triple`, `Bind` **and `Filter`**, breaking only on its `_` arm — and
/// `DefaultGraphSource` is what hits that arm. So a `FILTER` written beside an
/// annotation (`?s :knows ?o {| :confidence ?c |} FILTER(?c > 0.97)`) starts a
/// block of its own whose `triples` vector is empty.
/// [`extract_bounds_from_filters`] returns early on `object_vars.is_empty()`,
/// and the threshold is left as a `FilterOperator` above the wrapper: every
/// annotation is read and materialized before a single row is discarded, so a
/// selective threshold costs exactly what no threshold costs.
///
/// Putting a copy inside puts it in the chain's *body*, which every annotation
/// lane plans through the ordinary block builder — so the body scan picks up
/// the same `ObjectBounds` pushdown an unannotated triple has always had.
/// Nothing new is taught to the scan layer.
///
/// # Copy, not move
///
/// That `collect_inner_join_block` collects filters is also why this copies
/// rather than relocates. A filter in the outer list was already feeding
/// `extract_bounds_from_filters` for any *sibling* triple in its block, so
/// removing it would trade one pushdown for another rather than add one:
///
/// ```text
/// ?s :knows ?o {| :confidence ?c |}      # the wrapper
/// ?a :confidence ?c .                    # a plain sibling, bounds from the filter
/// FILTER(?c > 0.7)
/// ```
///
/// Leaving the original in place keeps the sibling's bound and adds the
/// wrapper's, and nothing outside the wrapper changes at all — which is also
/// what makes the soundness argument below a statement about the wrapper only.
/// The cost is one redundant predicate evaluation per surviving row, on rows
/// the inner copy has already admitted.
///
/// A filter is only duplicated when [`expression_is_duplication_safe`] holds.
/// `FILTER(?c > RAND())` evaluated twice keeps a different set of rows than the
/// same filter evaluated once, so a non-deterministic expression is *moved*, as
/// before — correct, and no worse than the previous behaviour.
///
/// # Why this is sound
///
/// The wrapper binds no variable of its own and unions its per-source inner
/// results row-wise, so `filter(union(a, b))` is `union(filter(a), filter(b))`.
/// Two conditions keep that argument trivial:
///
/// - Every variable the filter mentions is produced by a **top-level triple
///   inside the wrapper**. The filter therefore cannot observe a binding the
///   wrapper does not make, and cannot cross an `OPTIONAL`'s left-join
///   boundary — an `OPTIONAL` nested in the chain produces its variables
///   through a sub-pattern, not a top-level triple, so it never passes.
/// - The expression reads nothing but its row ([`Expression::reads_dataset`]).
///   Inside the wrapper the execution context is switched to one source at a
///   time — an `EXISTS` or a fact-reading function moved inside would see one
///   source where it used to see the whole default graph.
///
/// A filter failing either test stays exactly where it was, and a list with no
/// wrapper in it returns after one scan, so no unannotated query pays for this.
///
/// # Not reachable inside SERVICE
///
/// `Pattern::Service` carries both a rewritten `sp.patterns` and a verbatim
/// `source_body` text slice, and `map_subpatterns` rewrites only the former —
/// so a sink inside a SERVICE body would desync the two representations. It is
/// unreachable today because a SERVICE body is shipped as text to the remote
/// endpoint rather than planned locally, and an RDF 1.2 annotation inside one
/// is not a supported shape. Noted rather than guarded: if SERVICE bodies ever
/// gain local planning, this pass needs a `Pattern::Service` exclusion.
fn sink_filters_into_annotation_chains(patterns: &mut Vec<Pattern>) {
    if !patterns
        .iter()
        .any(|p| matches!(p, Pattern::DefaultGraphSource { .. }))
    {
        return;
    }

    // Variables each wrapper's top-level triples bind, positionally.
    let bindable: Vec<Option<HashSet<VarId>>> = patterns
        .iter()
        .map(|p| match p {
            Pattern::DefaultGraphSource { patterns } => Some(
                patterns
                    .iter()
                    .filter_map(Pattern::as_triple)
                    .flat_map(TriplePattern::produced_vars)
                    .collect(),
            ),
            _ => None,
        })
        .collect();

    // `(filter index, wrapper index, duplicate)`, in source order. `duplicate`
    // is false only for an expression that cannot be evaluated twice, which is
    // relocated the way this pass originally worked.
    let mut moves: Vec<(usize, usize, bool)> = Vec::new();
    for (i, p) in patterns.iter().enumerate() {
        let Pattern::Filter(expr) = p else { continue };
        if expr.reads_dataset() {
            continue;
        }
        let vars = expr.referenced_vars();
        if vars.is_empty() {
            continue;
        }
        // The earliest wrapper binding all of them: the filter then runs as
        // early as it legally can, which is the point of the exercise. A
        // variable shared by two wrappers is an equijoin between them, so
        // constraining the first constrains both.
        if let Some(w) = bindable.iter().position(|b| {
            b.as_ref()
                .is_some_and(|bound| vars.iter().all(|v| bound.contains(v)))
        }) {
            moves.push((i, w, crate::eval::expression_is_duplication_safe(expr)));
        }
    }
    if moves.is_empty() {
        return;
    }

    // Append in source order so sibling filters keep their relative order,
    // then remove back-to-front — so earlier indices stay valid — only those
    // originals that could not be safely duplicated.
    for &(fi, wi, _) in &moves {
        let f = patterns[fi].clone();
        if let Pattern::DefaultGraphSource { patterns: inner } = &mut patterns[wi] {
            inner.push(f);
        }
    }
    for &(fi, _, duplicate) in moves.iter().rev() {
        if !duplicate {
            patterns.remove(fi);
        }
    }
}

#[inline]
fn filter_not_bound_var(expr: &Expression) -> Option<VarId> {
    match expr {
        Expression::Call { func, args } if *func == crate::ir::Function::Not && args.len() == 1 => {
            match &args[0] {
                Expression::Call { func, args }
                    if *func == crate::ir::Function::Bound && args.len() == 1 =>
                {
                    match &args[0] {
                        Expression::Var(v) => Some(*v),
                        _ => None,
                    }
                }
                _ => None,
            }
        }
        _ => None,
    }
}

fn names_a_var_twice(triple: &TriplePattern) -> bool {
    let vars = triple.produced_vars();
    (1..vars.len()).any(|i| vars[..i].contains(&vars[i]))
}

#[inline]
fn pattern_list_contains_var(patterns: &[Pattern], v: VarId) -> bool {
    patterns.iter().any(|p| p.referenced_vars().contains(&v))
}

/// Strategy for executing an EXISTS / NOT EXISTS pattern.
///
/// Picked by [`choose_exists_strategy`] from the outer schema and the inner
/// patterns alone — no operator construction, no stats, no I/O. Kept as a
/// distinct type so unit tests can pin the decision without standing up a
/// full operator tree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ExistsStrategy {
    /// As `Semijoin`, with the inner always seeded by the outer rows' keys, a
    /// chunk at a time. Used when the inner holds a lookup
    /// ([`crate::lookup`]): run once and alone it would have no subjects to
    /// ask about, or would ask about every subject it can find for itself.
    /// The keys are every outer variable the inner reads, produced or not, as
    /// the seed carries them.
    SeededSemijoin { key_vars: Vec<VarId> },
    /// Build the inner solution once into a hash set keyed by `key_vars`,
    /// probe per outer row. Used when the inner is correlated to the outer
    /// only via vars the inner itself produces.
    Semijoin { key_vars: Vec<VarId> },
    /// Rebuild and re-execute the inner per outer row. Used when the inner
    /// is uncorrelated (no shared produced vars with outer) or references
    /// outer-only consumed vars (e.g. `FILTER(?p = ?q)` where `?p` is
    /// produced only by the outer).
    Exists {
        /// Reason recorded for tracing / debugging.
        reason: ExistsFallbackReason,
    },
}

/// Why a strategy fell back to per-row `Exists` rather than `Semijoin`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExistsFallbackReason {
    /// Inner shares no produced vars with the outer schema — fully uncorrelated.
    Uncorrelated,
    /// Inner references an outer var it doesn't produce, so it can't run standalone.
    OuterOnlyConsumed,
    /// Inner contains a `GRAPH ?g { … }` whose graph variable is bound by the
    /// outer schema. Standalone evaluation would enumerate every named graph
    /// and bind `?g` as a raw `Binding::Iri`, whose hash key never matches the
    /// outer scan's `Sid`/`EncodedSid` representation of the same IRI — and it
    /// is also strictly more work than per-row seeding, which resolves the one
    /// named graph the row's `?g` addresses (issue #1443).
    GraphVarCorrelated,
}

/// True when any pattern (recursing through pattern containers) is a
/// `GRAPH ?g { … }` whose graph variable appears in `outer`.
fn has_outer_correlated_graph_var(patterns: &[Pattern], outer: &HashSet<VarId>) -> bool {
    // Expression-embedded pattern lists (`FILTER(EXISTS { … } && …)`,
    // `BIND(EXISTS { … } AS ?x)`, pattern comprehensions) hide the same
    // correlated-GRAPH shape one level down.
    fn expr_embeds(expr: &Expression, outer: &HashSet<VarId>) -> bool {
        let mut found = false;
        expr.for_each_embedded_patterns(&mut |ps| {
            if !found && has_outer_correlated_graph_var(ps, outer) {
                found = true;
            }
        });
        found
    }
    patterns.iter().any(|p| match p {
        Pattern::Graph { name, patterns } => {
            matches!(name, crate::ir::GraphName::Var(v) if outer.contains(v))
                || has_outer_correlated_graph_var(patterns, outer)
        }
        Pattern::Optional(inner)
        | Pattern::Minus(inner)
        | Pattern::Exists(inner)
        | Pattern::NotExists(inner)
        | Pattern::DefaultGraphSource { patterns: inner } => {
            has_outer_correlated_graph_var(inner, outer)
        }
        Pattern::Union(branches) => branches
            .iter()
            .any(|b| has_outer_correlated_graph_var(b, outer)),
        Pattern::Subquery(sq) => has_outer_correlated_graph_var(&sq.patterns, outer),
        // PR-1454 review (bplatz + local): these bodies are walked
        // transparently by `produced_vars`, so without matching arms here a
        // correlated `GRAPH ?g` inside them still selected Semijoin and
        // re-opened the #1443 cross-encoding hash mismatch this fallback
        // exists to close.
        Pattern::Service(sp) => has_outer_correlated_graph_var(&sp.patterns, outer),
        Pattern::EdgeAnnotation { body, .. } => has_outer_correlated_graph_var(body, outer),
        Pattern::Filter(expr) => expr_embeds(expr, outer),
        Pattern::Bind { expr, .. } => expr_embeds(expr, outer),
        Pattern::Unwind { var: _, list } => expr_embeds(list, outer),
        _ => false,
    })
}

/// Pure decision: pick an [`ExistsStrategy`] from the outer schema and the
/// inner patterns. No side effects, no I/O — unit-testable in isolation.
pub(crate) fn choose_exists_strategy(
    outer_schema: &[VarId],
    inner_patterns: &[Pattern],
) -> ExistsStrategy {
    // Vars PRODUCED by inner patterns (Triple, Bind, Values, etc.).
    // Vars only consumed (e.g. in FILTER expressions) cannot serve as semijoin keys.
    let inner_produced_vars: HashSet<VarId> = inner_patterns
        .iter()
        .flat_map(Pattern::produced_vars)
        .collect();

    // Key vars in outer schema order (stable, matches column layout).
    let key_vars: Vec<VarId> = outer_schema
        .iter()
        .copied()
        .filter(|v| inner_produced_vars.contains(v))
        .collect();

    // Inner references an outer var it doesn't produce (e.g., FILTER(?p = ?q)
    // where ?p is outer-only): inner cannot run standalone → must seed per row.
    let outer_set: HashSet<VarId> = outer_schema.iter().copied().collect();
    if crate::lookup::any_lookup(inner_patterns) {
        let read: HashSet<VarId> = inner_patterns
            .iter()
            .flat_map(Pattern::referenced_vars)
            .collect();
        let key_vars: Vec<VarId> = outer_schema
            .iter()
            .copied()
            .filter(|v| read.contains(v))
            .collect();
        if !key_vars.is_empty() {
            return ExistsStrategy::SeededSemijoin { key_vars };
        }
    }
    let outer_only_consumed = inner_patterns
        .iter()
        .flat_map(Pattern::referenced_vars)
        .any(|v| outer_set.contains(&v) && !inner_produced_vars.contains(&v));

    if outer_only_consumed {
        ExistsStrategy::Exists {
            reason: ExistsFallbackReason::OuterOnlyConsumed,
        }
    } else if key_vars.is_empty() {
        ExistsStrategy::Exists {
            reason: ExistsFallbackReason::Uncorrelated,
        }
    } else if has_outer_correlated_graph_var(inner_patterns, &outer_set) {
        // A GRAPH graph-variable correlated with the outer must be seeded per
        // row: the standalone inner would enumerate all named graphs and key
        // `?g` as `Binding::Iri`, which can never hash-match the outer scan's
        // encoded representation (see `ExistsFallbackReason::GraphVarCorrelated`).
        ExistsStrategy::Exists {
            reason: ExistsFallbackReason::GraphVarCorrelated,
        }
    } else {
        ExistsStrategy::Semijoin { key_vars }
    }
}

/// Row estimate for the patterns ahead of an EXISTS. A term decomposition
/// whose term a triple of the block binds decodes one term per row, joining
/// its components to that triple; the branch estimate would price it as a
/// scan of every term. Estimate it as that join: each component variable
/// stands for the term variable.
fn estimate_outer_rows(patterns: &[Pattern], stats: &StatsView) -> f64 {
    let triple_vars: HashSet<VarId> = patterns
        .iter()
        .filter(|p| matches!(p, Pattern::Triple(_)))
        .flat_map(Pattern::produced_vars)
        .collect();
    let mut alias: HashMap<VarId, VarId> = HashMap::new();
    for p in patterns {
        if let Pattern::TermComponents(tc) = p {
            if triple_vars.contains(&tc.term) {
                for c in tc.components() {
                    if let crate::ir::Component::Var(v) = c {
                        alias.insert(*v, tc.term);
                    }
                }
            }
        }
    }
    let aliased = |v: &VarId| *alias.get(v).unwrap_or(v);
    let rows: Vec<Pattern> = patterns
        .iter()
        .filter(|p| !matches!(p, Pattern::TermComponents(tc) if triple_vars.contains(&tc.term)))
        .map(|p| match p {
            Pattern::Triple(tp) if !alias.is_empty() => {
                let mut tp = tp.clone();
                if let Ref::Var(v) = &mut tp.s {
                    *v = aliased(v);
                }
                if let Ref::Var(v) = &mut tp.p {
                    *v = aliased(v);
                }
                if let Term::Var(v) = &mut tp.o {
                    *v = aliased(v);
                }
                Pattern::Triple(tp)
            }
            other => other.clone(),
        })
        .collect();
    crate::planner::estimate_branch_cardinality(&rows, Some(stats))
}

/// Build the operator for an EXISTS / NOT EXISTS, whose body has a solution or not
/// with the values of each outer row in place.
///
/// Mostly the body has the same solutions when run once by itself, and
/// [`build_exists_strategy`] tells how. Where it has not, it is run from every row.
fn build_exists(
    child: BoxedOperator,
    outer_patterns: &[Pattern],
    inner_patterns: &[Pattern],
    negated: bool,
    stats: Option<Arc<StatsView>>,
    planning: PlanningContext,
) -> BoxedOperator {
    let body = crate::exists::deciding_patterns(inner_patterns);
    let outer: HashSet<VarId> = child.schema().iter().copied().collect();
    // A lookup is seeded with the rows' values, whatever is around it.
    if !crate::lookup::any_lookup(&body) && !crate::exists::runs_alone(&body, &outer) {
        tracing::debug!(
            strategy = "exists",
            negated,
            reason = "an outer variable is read before the body binds it",
            inner_pattern_count = body.len(),
            "exists dispatch",
        );
        return Box::new(ExistsOperator::new(child, body, negated, stats, planning));
    }
    build_exists_strategy(child, outer_patterns, &body, negated, stats, planning)
}

/// Build the operator for an EXISTS / NOT EXISTS using [`choose_exists_strategy`].
///
/// Picks `SemijoinOperator` (build-once + hash probe) when the inner pattern is
/// correlated to the outer solely via produced vars, otherwise `ExistsOperator`
/// (per-row correlated rebuild). Shared by [`build_exists`] and the
/// `OPTIONAL { ... } FILTER(!bound(?v))` rewrite, whose body is evaluated by
/// itself and joined to the outer rows. The latter relied on `ExistsOperator`
/// unconditionally before this helper existed, which timed out on large outer
/// streams.
///
/// `outer_patterns` are the patterns the child evaluates, whose estimate
/// against the inner body's lets the semijoin choose a seeded build.
fn build_exists_strategy(
    child: BoxedOperator,
    outer_patterns: &[Pattern],
    inner_patterns: &[Pattern],
    negated: bool,
    stats: Option<Arc<StatsView>>,
    planning: PlanningContext,
) -> BoxedOperator {
    let strategy = choose_exists_strategy(child.schema(), inner_patterns);
    match strategy {
        ExistsStrategy::SeededSemijoin { key_vars } => Box::new(
            SemijoinOperator::new(
                child,
                inner_patterns.to_vec(),
                key_vars,
                negated,
                stats,
                planning,
            )
            .always_seeded(),
        ),
        ExistsStrategy::Semijoin { key_vars } => {
            tracing::debug!(
                strategy = "semijoin",
                negated,
                key_var_count = key_vars.len(),
                inner_pattern_count = inner_patterns.len(),
                "exists dispatch",
            );
            let estimates = stats.as_deref().map(|s| {
                (
                    estimate_outer_rows(outer_patterns, s),
                    crate::planner::estimate_branch_cardinality(inner_patterns, Some(s)),
                )
            });
            let op = SemijoinOperator::new(
                child,
                inner_patterns.to_vec(),
                key_vars,
                negated,
                stats,
                planning,
            );
            Box::new(match estimates {
                Some((outer, inner)) => op.with_estimates(outer, inner),
                None => op,
            })
        }
        ExistsStrategy::Exists { reason } => {
            tracing::debug!(
                strategy = "exists",
                negated,
                reason = ?reason,
                inner_pattern_count = inner_patterns.len(),
                "exists dispatch",
            );
            Box::new(ExistsOperator::new(
                child,
                inner_patterns.to_vec(),
                negated,
                stats,
                planning,
            ))
        }
    }
}

fn collect_grouped_single_triple_optionals(
    patterns: &[Pattern],
    start: usize,
    required_schema: &[VarId],
) -> (Vec<TriplePattern>, usize) {
    let mut triples = Vec::new();
    let mut seen_object_vars = HashSet::new();
    let mut i = start;
    let mut subject_var: Option<VarId> = None;

    while let Some(Pattern::Optional(inner_patterns)) = patterns.get(i) {
        if inner_patterns.len() != 1 {
            break;
        }
        let Some(triple) = inner_patterns[0].as_triple().cloned() else {
            break;
        };
        let Some(s_var) = triple.s.as_var() else {
            break;
        };
        let Some(o_var) = triple.o.as_var() else {
            break;
        };
        if triple.dtc.is_some() || !triple.p_bound() {
            break;
        }
        if !required_schema.contains(&s_var) || required_schema.contains(&o_var) {
            break;
        }
        if subject_var.is_none() {
            subject_var = Some(s_var);
        }
        if subject_var != Some(s_var) || !seen_object_vars.insert(o_var) {
            break;
        }
        triples.push(triple);
        i += 1;
    }

    (triples, i)
}

// ============================================================================
// Variable statistics (needed-vars + join participation)
// ============================================================================

/// Count each variable's mentions across `patterns`, and collect the set of them.
///
/// A variable counted twice is a join variable, which a scan has to emit
/// (`emit_mask_for_triple`). One counted once is unread: the annotation-chain
/// elision (`elide_redundant_chain`) and `elide_unread_term_binds` drop the
/// lookup that binds it. A mention this misses is therefore a cartesian
/// product or an unbound variable, so the count is taken from
/// [`Pattern::referenced_vars`], which names every kind of pattern, and no
/// second list of them is kept here.
pub fn collect_var_stats(
    patterns: &[Pattern],
    counts: &mut HashMap<VarId, usize>,
    vars: &mut HashSet<VarId>,
) {
    for v in patterns.iter().flat_map(Pattern::referenced_vars) {
        *counts.entry(v).or_default() += 1;
        vars.insert(v);
    }
}

/// Compute WHERE-level variable stats used for emission pruning.
///
/// Returns:
/// - `var_counts`: how many times each var appears across patterns.
/// - `protected_vars`: vars that must not be pruned from scan output.
#[inline]
fn compute_where_var_stats(
    patterns: &[Pattern],
    needed_vars: &HashSet<VarId>,
) -> (HashMap<VarId, usize>, HashSet<VarId>) {
    let mut counts: HashMap<VarId, usize> = HashMap::new();
    let mut all_vars: HashSet<VarId> = HashSet::new();
    collect_var_stats(patterns, &mut counts, &mut all_vars);

    // Today we treat "needed after WHERE" vars as protected.
    // (Join vars are protected via `var_counts` in `emit_mask_for_triple`.)
    (counts, needed_vars.clone())
}

// ============================================================================
// Inner join block types
// ============================================================================

/// Results of filter bounds pushdown: object bounds extracted from filters and
/// the indices of filters consumed by the pushdown.
///
/// Computed by [`extract_bounds_from_filters`] and threaded into block builders
/// so that consumed filters are not re-applied and object bounds are pushed
/// down into scan operators.
pub struct FilterPushdown {
    pub object_bounds: HashMap<VarId, ObjectBounds>,
    pub consumed_indices: Vec<usize>,
}

/// Augment required_where_vars with a precomputed suffix variable set.
///
/// When projection pushdown is active, each operator must keep variables
/// that are either required by the post-WHERE pipeline (`required_where_vars`)
/// or referenced by subsequent patterns (suffix). This union ensures that
/// operators don't trim variables that later patterns need for correlation.
fn augment_with_suffix(
    required_where_vars: Option<&[VarId]>,
    suffix_vars: &HashSet<VarId>,
) -> Option<Vec<VarId>> {
    required_where_vars.map(|rwv| {
        let mut combined: HashSet<VarId> = rwv.iter().copied().collect();
        combined.extend(suffix_vars);
        combined.into_iter().collect()
    })
}

/// Precompute cumulative suffix variable sets for each pattern position.
///
/// `suffix_vars[j]` = union of all variables from `patterns[j..]`.
/// `suffix_vars[patterns.len()]` = empty (no suffix).
///
/// Only computed when `required_where_vars` is `Some` (projection pushdown active).
fn precompute_suffix_vars(patterns: &[Pattern]) -> Vec<HashSet<VarId>> {
    let n = patterns.len();
    let mut sets = vec![HashSet::new(); n + 1];
    for j in (0..n).rev() {
        sets[j] = sets[j + 1].clone();
        sets[j].extend(patterns[j].referenced_vars());
    }
    sets
}

/// A single VALUES pattern: its bound variables and constant rows.
#[derive(Debug, Clone)]
pub struct ValuesPattern {
    pub vars: Vec<VarId>,
    pub rows: Vec<Vec<crate::binding::Binding>>,
}

impl ValuesPattern {
    fn bound_in_every_row(&self) -> impl Iterator<Item = VarId> + '_ {
        crate::ir::pattern::values_bound_in_every_row(&self.vars, &self.rows)
    }

    pub fn new(vars: Vec<VarId>, rows: Vec<Vec<crate::binding::Binding>>) -> Self {
        Self { vars, rows }
    }
}

/// A single BIND pattern: target variable, defining expression, and the set of
/// variables the expression depends on.
///
/// `required_vars` is computed at construction time and used during operator
/// building to determine when this BIND can be applied (all dependencies bound).
#[derive(Debug, Clone)]
pub struct BindPattern {
    /// Variables that must be bound before this BIND can execute
    pub required_vars: HashSet<VarId>,
    /// The variable being bound by this expression
    pub var: VarId,
    /// The expression to evaluate
    pub expr: Expression,
}

impl BindPattern {
    /// The variables this bind reads while it is pending: what
    /// `Pattern::Bind` mentions.
    pub fn read_vars(&self) -> Vec<VarId> {
        bind_referenced_vars(self.var, &self.expr)
    }

    /// Construct a `BindPattern` only when all the expression's variables are
    /// already present in `bound_vars`. Returns `None` when the expression
    /// depends on variables not yet bound, avoiding the `expr.clone()` in
    /// that case.
    ///
    /// `required_vars` is computed once from the expression and, on success,
    /// moved directly into the resulting `BindPattern`.
    pub fn when_eligible(
        var: VarId,
        expr: &Expression,
        bound_vars: &HashSet<VarId>,
    ) -> Option<Self> {
        // EXISTS / pattern comprehensions are async subqueries resolved
        // per-row by the standalone BindOperator; the fused join block's
        // synchronous eval would silently collapse them to false/unbound.
        if crate::filter::contains_exists(expr) {
            return None;
        }
        let mut required_vars: HashSet<VarId> = expr.referenced_vars().into_iter().collect();
        if !required_vars.is_subset(bound_vars) {
            return None;
        }
        // A BIND containing BNODE(...) is solution-scoped (§17.4.2.9): pin it
        // after every pattern already collected so it never evaluates against
        // a partial join prefix (which would collapse per-solution identity).
        if expr.contains_bnode() {
            required_vars.extend(bound_vars.iter().copied());
        }
        Some(Self {
            required_vars,
            var,
            expr: expr.clone(),
        })
    }
}

/// A single FILTER pattern: expression, its required variables, and its
/// original index within the block (used for pushdown tracking).
///
/// `required_vars` is computed at construction time and used during operator
/// building to determine when this filter can be applied (all dependencies bound).
/// `original_idx` tracks which filters were consumed by bound pushdown so they
/// can be skipped during operator application.
#[derive(Debug, Clone)]
pub struct FilterPattern {
    /// Original index in the block's filter list (for pushdown tracking)
    pub original_idx: usize,
    /// Variables that must be bound before this filter can execute
    pub required_vars: HashSet<VarId>,
    /// The filter expression to evaluate
    pub expr: Expression,
    /// Whether an earlier step already runs its [`Settled::guarded_copy`]
    guarded_copy_placed: bool,
}

impl FilterPattern {
    pub fn new(original_idx: usize, expr: Expression) -> Self {
        let required_vars = expr.referenced_vars().into_iter().collect();
        Self {
            original_idx,
            required_vars,
            expr,
            guarded_copy_placed: false,
        }
    }
}

/// The members of an inner-join block that a join step leaves for later.
///
/// The step keeps every column one of them reads, and the range-semijoin fold
/// removes a probe only when none of them reads its value. Each site names
/// every field, so a new kind of block member fails to compile there until
/// the site says which of them are still to run.
struct Unplaced<'a> {
    triples: Vec<&'a TriplePattern>,
    values: &'a [ValuesPattern],
    binds: &'a [BindPattern],
    filters: &'a [FilterPattern],
}

impl Unplaced<'_> {
    fn read_vars(&self) -> impl Iterator<Item = VarId> + '_ {
        let Self {
            triples,
            values,
            binds,
            filters,
        } = self;
        triples
            .iter()
            .flat_map(|tp| tp.referenced_vars())
            .chain(values.iter().flat_map(|vp| vp.vars.iter().copied()))
            .chain(binds.iter().flat_map(BindPattern::read_vars))
            .chain(filters.iter().flat_map(|f| f.expr.referenced_vars()))
    }
}

/// Result of collecting an inner-join block from a pattern list.
///
/// Contains all the components needed to build a joined block of patterns.
pub struct InnerJoinBlock {
    /// Index past the last consumed pattern
    pub end_index: usize,
    /// VALUES patterns
    pub values: Vec<ValuesPattern>,
    /// Triple patterns
    pub triples: Vec<TriplePattern>,
    /// BIND patterns
    pub binds: Vec<BindPattern>,
    /// FILTER patterns
    pub filters: Vec<FilterPattern>,
    /// The triples a list view answers, among `triples`.
    pub list_views: crate::list_view::BlockListViews,
}

#[derive(Default, Clone)]
pub(crate) struct PropertyJoinTail {
    end_index: usize,
    pub optional_triples: Vec<TriplePattern>,
    pub binds: Vec<BindPattern>,
    pub filters: Vec<FilterPattern>,
}

#[derive(Debug, Clone)]
pub(crate) struct PropertyJoinPlanDecision {
    pub analysis: crate::planner::PropertyJoinAnalysis,
    pub width_score: f32,
    pub optional_bonus: f32,
    pub meets_width_threshold: bool,
    pub has_upstream_seed: bool,
    pub has_selective_anchor: bool,
    pub can_property_join: bool,
    pub tail_optional_triples: usize,
    pub tail_filters: usize,
    pub tail_binds: usize,
}

/// Minimum weighted star width required before choosing the property-join path.
///
/// Required triples count as 1.0 each. Adjacent same-subject OPTIONAL triples
/// count partially because they still represent future subject-correlated work,
/// but they do not shrink the required-side candidate set.
pub(crate) const PROPERTY_JOIN_MIN_WIDTH_SCORE: f32 = 3.0;
const OPTIONAL_STAR_WIDTH_WEIGHT: f32 = 0.5;

fn optional_star_width_bonus(inner_patterns: &[Pattern], subject_var: VarId) -> f32 {
    let mut triple_count = 0usize;
    for pattern in inner_patterns {
        match pattern {
            Pattern::Triple(tp) if tp.s.as_var() == Some(subject_var) && tp.p_bound() => {
                triple_count += 1;
            }
            Pattern::Filter(_) | Pattern::Bind { .. } | Pattern::Values { .. } => {}
            _ => return 0.0,
        }
    }
    OPTIONAL_STAR_WIDTH_WEIGHT * triple_count as f32
}

pub(crate) fn property_join_width_score(
    required_triples: &[TriplePattern],
    trailing_patterns: &[Pattern],
) -> (f32, f32) {
    let required_score = required_triples.len() as f32;
    let Some(subject_var) = required_triples.first().and_then(|tp| tp.s.as_var()) else {
        return (required_score, 0.0);
    };

    let mut optional_bonus = 0.0;
    for pattern in trailing_patterns {
        match pattern {
            Pattern::Optional(inner_patterns) => {
                optional_bonus += optional_star_width_bonus(inner_patterns, subject_var);
            }
            _ => break,
        }
    }

    (required_score + optional_bonus, optional_bonus)
}

pub(crate) fn collect_property_join_tail(
    patterns: &[Pattern],
    start: usize,
    required_triples: &[TriplePattern],
) -> PropertyJoinTail {
    let Some(subject_var) = required_triples.first().and_then(|tp| tp.s.as_var()) else {
        return PropertyJoinTail {
            end_index: start,
            ..PropertyJoinTail::default()
        };
    };

    let mut out = PropertyJoinTail {
        end_index: start,
        ..PropertyJoinTail::default()
    };
    let mut i = start;
    let mut combined = required_triples.to_vec();
    let mut available_required_vars: HashSet<VarId> = required_triples
        .iter()
        .flat_map(crate::ir::triple::TriplePattern::produced_vars)
        .collect();

    while let Some(Pattern::Optional(inner_patterns)) = patterns.get(i) {
        if inner_patterns.len() != 1 {
            break;
        }
        let Some(optional_triple) = inner_patterns[0].as_triple().cloned() else {
            break;
        };
        if optional_triple.s.as_var() != Some(subject_var) || !optional_triple.p_bound() {
            break;
        }

        combined.push(optional_triple.clone());
        if !analyze_property_join(&combined).eligible() {
            break;
        }

        out.optional_triples.push(optional_triple);
        i += 1;
    }

    while i < patterns.len() {
        match &patterns[i] {
            Pattern::Filter(expr) => {
                let required: HashSet<VarId> = expr.referenced_vars().into_iter().collect();
                if !required.is_subset(&available_required_vars) {
                    break;
                }
                out.filters.push(FilterPattern::new(
                    usize::MAX - out.filters.len(),
                    expr.clone(),
                ));
                i += 1;
            }
            Pattern::Bind { var, expr } => {
                let Some(bind) = BindPattern::when_eligible(*var, expr, &available_required_vars)
                else {
                    break;
                };
                available_required_vars.insert(*var);
                out.binds.push(bind);
                i += 1;
            }
            _ => break,
        }
    }

    out.end_index = i;
    out
}

pub(crate) fn analyze_property_join_plan(
    patterns: &[Pattern],
    block_end_index: usize,
    triples_for_exec: &[TriplePattern],
    object_bounds: &HashMap<VarId, ObjectBounds>,
    has_upstream_seed: bool,
) -> (PropertyJoinPlanDecision, PropertyJoinTail) {
    let analysis = analyze_property_join(triples_for_exec);
    let (width_score, optional_bonus) =
        property_join_width_score(triples_for_exec, &patterns[block_end_index..]);
    let meets_width_threshold = width_score >= PROPERTY_JOIN_MIN_WIDTH_SCORE;
    // PropertyJoinOperator eagerly builds per-subject value vectors in open().
    // Keep it for anchored stars, where the first scan can shrink the subject set;
    // route pure high-cardinality variable stars through the sequential chain so
    // subject-bound probes and outer LIMIT can stream results.
    let has_selective_anchor = analysis.has_bound_objects || !object_bounds.is_empty();
    let can_property_join =
        !has_upstream_seed && analysis.eligible() && meets_width_threshold && has_selective_anchor;
    let tail = if can_property_join {
        collect_property_join_tail(patterns, block_end_index, triples_for_exec)
    } else {
        PropertyJoinTail {
            end_index: block_end_index,
            ..PropertyJoinTail::default()
        }
    };
    let decision = PropertyJoinPlanDecision {
        analysis,
        width_score,
        optional_bonus,
        meets_width_threshold,
        has_upstream_seed,
        has_selective_anchor,
        can_property_join,
        tail_optional_triples: tail.optional_triples.len(),
        tail_filters: tail.filters.len(),
        tail_binds: tail.binds.len(),
    };
    (decision, tail)
}

/// Require a child operator, returning an error if None.
#[inline]
fn require_child(operator: Option<BoxedOperator>, pattern_name: &str) -> Result<BoxedOperator> {
    operator
        .ok_or_else(|| QueryError::InvalidQuery(format!("{pattern_name} has no input operator")))
}

/// Get an operator or create an empty seed if None.
///
/// Used for patterns that can appear at position 0 and need an initial solution.
#[inline]
fn get_or_empty_seed(operator: Option<BoxedOperator>) -> BoxedOperator {
    operator.unwrap_or_else(|| Box::new(EmptyOperator::new()))
}

/// Get bound variables from an operator's schema.
#[inline]
fn bound_vars_from_operator(operator: &Option<BoxedOperator>) -> HashSet<VarId> {
    operator
        .as_ref()
        .map(|op| op.schema().iter().copied().collect())
        .unwrap_or_default()
}

/// Apply VALUES patterns on top of an existing operator.
///
/// Each VALUES pattern wraps the current operator with a `ValuesOperator`,
/// creating an empty seed if no operator exists yet.
fn apply_values(
    operator: Option<BoxedOperator>,
    block_values: Vec<ValuesPattern>,
) -> Option<BoxedOperator> {
    let mut operator = operator;
    for vp in block_values {
        let child = get_or_empty_seed(operator.take());
        operator = Some(Box::new(ValuesOperator::new(child, vp.vars, vp.rows)));
    }
    operator
}

/// Split a block's VALUES into those that can seed a same-subject star and the
/// rest, which must stay behind the triples.
///
/// A VALUES binding the star's subject constrains every triple in it at once, so
/// seeding hands the star a bound driving set. Selective object seeds are handled
/// separately by `selective_object_values_seed`; everything left here defers.
///
/// The caller only reaches this for a star (`is_property_join`), which guarantees
/// every triple shares the first triple's subject var.
fn split_values_seeding_star(
    values: Vec<ValuesPattern>,
    triples: &[TriplePattern],
) -> (Vec<ValuesPattern>, Vec<ValuesPattern>) {
    let Some(subject) = triples.first().and_then(|tp| tp.s.as_var()) else {
        return (Vec::new(), values);
    };
    values
        .into_iter()
        .partition(|vp| vp.vars.contains(&subject))
}

/// Keep large/unknown object sets on the star's scan path. A small, fully bound
/// resource table can instead drive object probes when measured NDV predicts a
/// substantial reduction. Seed ONE table: multiplying independent VALUES first
/// would turn two selective sets into a potentially large cartesian product.
const OBJECT_VALUES_SEED_MAX_ROWS: usize = 64;
const OBJECT_VALUES_SEED_MIN_GAIN: f64 = 16.0;

fn object_values_var(values: &ValuesPattern) -> Option<VarId> {
    let [var] = values.vars.as_slice() else {
        return None;
    };
    if values.rows.is_empty() || values.rows.len() > OBJECT_VALUES_SEED_MAX_ROWS {
        return None;
    }
    values
        .rows
        .iter()
        .all(|row| {
            matches!(
                row.as_slice(),
                [crate::binding::Binding::Sid { .. }
                    | crate::binding::Binding::Iri(_)
                    | crate::binding::Binding::IriMatch { .. }]
            )
        })
        .then_some(*var)
}

/// Called only for an unseeded, pure inner-join star. Returns the VALUES and
/// triple to drive from; no pattern is replaced or deduplicated. In particular,
/// duplicate VALUES rows still multiply solutions and UNDEF tables stay joins.
fn selective_object_values_seed(
    values: &[ValuesPattern],
    triples: &[TriplePattern],
    stats: Option<&StatsView>,
) -> Option<(usize, usize)> {
    let stats = stats?;
    let subject = triples.first()?.s.as_var()?;
    // A constant object can anchor the fused PropertyJoinOperator. Leave that
    // entire family alone: this optimization repairs unanchored stars only.
    if triples.iter().any(TriplePattern::o_bound) {
        return None;
    }
    if values.iter().any(|vp| vp.vars.contains(&subject)) {
        return None; // Preserve the existing subject-seeding path.
    }
    let unbound = HashSet::new();
    // Compare against the smallest predicate scan the old plan could drive.
    let baseline = triples
        .iter()
        .map(|tp| crate::planner::estimate_triple_row_count(tp, &unbound, Some(stats)))
        .fold(f64::INFINITY, f64::min);
    let mut best = None;
    let mut best_work = baseline / OBJECT_VALUES_SEED_MIN_GAIN;
    for (vi, vp) in values.iter().enumerate() {
        let Some(var) = object_values_var(vp) else {
            continue;
        };
        for (ti, tp) in triples.iter().enumerate() {
            if tp.o.as_var() != Some(var) {
                continue;
            }
            let prop = match &tp.p {
                Ref::Sid(sid) => stats.get_property(sid),
                Ref::Iri(iri) => stats.get_property_by_iri(iri),
                Ref::Var(_) => None,
            };
            let Some(prop) = prop.filter(|p| p.ndv_values > 0) else {
                continue;
            };
            let fanout = (prop.count as f64 / prop.ndv_values as f64).max(1.0);
            // Count duplicate seed rows too, and charge one seek per row.
            let work = vp.rows.len() as f64 * (1.0 + fanout);
            if work < best_work {
                best_work = work;
                best = Some((vi, ti));
            }
        }
    }
    best
}

/// The variables a BIND or FILTER may read at one point of a join chain.
///
/// `bound` alone is not enough: a variable can be in the schema yet unbound on
/// some rows (UNDEF in a VALUES table, an OPTIONAL, a BIND whose expression
/// errored, a per-row seed). While a triple not yet joined can still bind it,
/// it is `unsettled`, and a BIND or FILTER reading it would see the wrong value.
#[derive(Clone, Debug, Default)]
struct Settled {
    bound: HashSet<VarId>,
    unsettled: HashSet<VarId>,
}

impl Settled {
    /// `bound`, with no triple left that could bind any of them again.
    fn all(bound: HashSet<VarId>) -> Self {
        Self {
            bound,
            unsettled: HashSet::new(),
        }
    }

    fn admits(&self, required: &HashSet<VarId>) -> bool {
        required.is_subset(&self.bound) && required.is_disjoint(&self.unsettled)
    }

    fn admits_var(&self, var: VarId) -> bool {
        self.bound.contains(&var) && !self.unsettled.contains(&var)
    }

    /// A copy of `filter` that can run while some of its variables are only
    /// unsettled: `!BOUND(?v) || … || filter`. A later join cannot change a
    /// variable a row already binds, so the copy drops only rows the filter
    /// itself drops. A row where one is unbound passes, and the filter decides
    /// once the triple that binds it has run.
    fn guarded_copy(&self, filter: &FilterPattern) -> Option<Expression> {
        if !filter.required_vars.is_subset(&self.bound)
            || !expression_is_duplication_safe(&filter.expr)
        {
            return None;
        }
        let mut unsettled: Vec<VarId> = filter
            .required_vars
            .intersection(&self.unsettled)
            .copied()
            .collect();
        if unsettled.is_empty() {
            return None;
        }
        unsettled.sort_unstable();
        let mut args: Vec<Expression> = unsettled
            .into_iter()
            .map(|v| Expression::not(Expression::call(Function::Bound, vec![Expression::Var(v)])))
            .collect();
        args.push(filter.expr.clone());
        Some(Expression::or(args))
    }
}

/// Partition filters into those eligible for inline evaluation and those still waiting.
///
/// Filters consumed by pushdown are silently dropped. Filters `settled` admits
/// are returned as ready expressions (first element); the rest are returned
/// as-is (second element). A waiting filter held only by unsettled variables
/// also contributes its [`Settled::guarded_copy`] to the ready ones, once.
fn partition_eligible_filters(
    filters: Vec<FilterPattern>,
    settled: &Settled,
    filter_idxs_consumed: &[usize],
) -> (Vec<Expression>, Vec<FilterPattern>) {
    let mut ready = Vec::new();
    let mut pending = Vec::new();
    for mut pf in filters {
        if filter_idxs_consumed.contains(&pf.original_idx) {
            continue;
        }
        // Filters containing EXISTS or a Cypher metadata read cannot be inlined:
        // inline evaluation is synchronous, and both require the async path on
        // FilterOperator (EXISTS via filter_batch_with_exists, metadata via the
        // policy-filtered resolver). Defer them to a real FilterOperator.
        let inlinable = !contains_exists(&pf.expr)
            && !crate::eval::metadata_resolve::contains_metadata_read(&pf.expr);
        if inlinable && settled.admits(&pf.required_vars) {
            ready.push(pf.expr);
            continue;
        }
        if inlinable && !pf.guarded_copy_placed {
            if let Some(copy) = settled.guarded_copy(&pf) {
                ready.push(copy);
                pf.guarded_copy_placed = true;
            }
        }
        pending.push(pf);
    }
    (ready, pending)
}

/// Apply the BINDs `settled` admits.
///
/// Each ready BIND is fused with any filters that become ready once the BIND's
/// variable enters `settled`.  Returns the updated operator, any BINDs whose
/// dependencies are not yet satisfied, and the remaining filters.
fn apply_eligible_binds(
    mut child: BoxedOperator,
    settled: &mut Settled,
    pending_binds: Vec<BindPattern>,
    mut pending_filters: Vec<FilterPattern>,
    filter_idxs_consumed: &[usize],
    planning: &PlanningContext,
) -> (BoxedOperator, Vec<BindPattern>, Vec<FilterPattern>) {
    let mut remaining_binds = Vec::new();

    for pending in pending_binds {
        if settled.admits(&pending.required_vars) {
            settled.bound.insert(pending.var);

            let (bind_filters, still_pending) =
                partition_eligible_filters(pending_filters, settled, filter_idxs_consumed);
            pending_filters = still_pending;

            child = Box::new(
                BindOperator::new(child, pending.var, pending.expr, bind_filters)
                    .with_planning(*planning),
            );
        } else {
            remaining_binds.push(pending);
        }
    }

    (child, remaining_binds, pending_filters)
}

/// Apply the BINDs and FILTERs `settled` admits.
///
/// Returns the updated operator and the remaining items.
fn apply_deferred_patterns(
    child: BoxedOperator,
    settled: &mut Settled,
    pending_binds: Vec<BindPattern>,
    pending_filters: Vec<FilterPattern>,
    filter_idxs_consumed: &[usize],
    planning: &PlanningContext,
) -> (BoxedOperator, Vec<BindPattern>, Vec<FilterPattern>) {
    let (mut child, remaining_binds, pending_filters) = apply_eligible_binds(
        child,
        settled,
        pending_binds,
        pending_filters,
        filter_idxs_consumed,
        planning,
    );

    let (ready, remaining_filters) =
        partition_eligible_filters(pending_filters, settled, filter_idxs_consumed);
    for expr in ready {
        child = Box::new(FilterOperator::new_with_planning(child, expr, *planning));
    }

    (child, remaining_binds, remaining_filters)
}

/// Apply all remaining BINDs and FILTERs at the end of a block. Every block
/// builder ends with this, so no BIND or FILTER it collected is dropped: one
/// that could not be inlined (EXISTS, a metadata read) or that reads a
/// variable nothing binds still applies here.
///
/// Filters are fused into each BindOperator when the BIND's variable is the
/// last dependency the filter was waiting on.  Any filters still remaining
/// after all BINDs are applied as standalone FilterOperators.
fn apply_all_remaining(
    child: BoxedOperator,
    pending_binds: Vec<BindPattern>,
    pending_filters: Vec<FilterPattern>,
    filter_idxs_consumed: &[usize],
    planning: &PlanningContext,
) -> BoxedOperator {
    let mut settled = Settled::all(child.schema().iter().copied().collect());

    let (mut child, _, remaining_filters) = apply_eligible_binds(
        child,
        &mut settled,
        pending_binds,
        pending_filters,
        filter_idxs_consumed,
        planning,
    );
    for pending in remaining_filters {
        if !filter_idxs_consumed.contains(&pending.original_idx) {
            child = Box::new(FilterOperator::new_with_planning(
                child,
                pending.expr,
                *planning,
            ));
        }
    }
    child
}

/// Build an operator for a single non-block pattern (BIND, VALUES, or Triple).
///
/// Used when `collect_inner_join_block` consumes zero patterns because the
/// current pattern is not safe to hoist. Processes one pattern and returns.
fn build_single_pattern(
    operator: Option<BoxedOperator>,
    pattern: &Pattern,
    var_counts: &HashMap<VarId, usize>,
    protected_vars: &HashSet<VarId>,
    group_by: &[VarId],
    planning: &PlanningContext,
) -> Option<BoxedOperator> {
    match pattern {
        Pattern::Bind { var, expr } => {
            let child = get_or_empty_seed(operator);
            Some(Box::new(
                BindOperator::new(child, *var, expr.clone(), vec![]).with_planning(*planning),
            ))
        }
        Pattern::Values { vars, rows } => {
            let child = get_or_empty_seed(operator);
            Some(Box::new(ValuesOperator::new(
                child,
                vars.clone(),
                rows.clone(),
            )))
        }
        Pattern::Triple(tp) => Some(build_scan_or_join(
            operator,
            tp,
            &HashMap::new(),
            Vec::new(),
            None,
            emit_mask_for_triple(tp, var_counts, protected_vars),
            group_by,
            planning,
            // No chain context here: only a force-`On` override can fire the hash join.
            &HashJoinPlanner::new(None),
        )),
        Pattern::ListView(lv) => Some(build_list_view_triple(
            operator,
            &lv.triple,
            &lv.view,
            &HashMap::new(),
            None,
            emit_mask_for_triple(&lv.triple, var_counts, protected_vars),
            group_by,
            planning,
            &HashJoinPlanner::new(None),
        )),
        _ => operator,
    }
}

/// Variables whose bindings must survive a `PropertyJoinOperator` block.
///
/// `PropertyJoinOperator` demotes any predicate whose object variable is absent
/// from this set to an **existence-only** (semijoin) constraint: it records that
/// the subject has *some* object under that predicate and drops the per-subject
/// object list entirely. That is a set operation, so it collapses a subject's N
/// objects down to a single row.
///
/// `where_dedup_safe` carries exactly the same license as the sequential chain's
/// early dedup (see [`build_where_operators_with_needed`]): it asserts that
/// nothing downstream can observe WHERE-output row multiplicity. When it is
/// false the demotion is **not** sound — the dropped rows are answer rows, and
/// every multiplicity-sensitive consumer (a plain `COUNT`, a grouped
/// `COUNT(*)`, or a non-DISTINCT projection read as a bag) silently gets the
/// subject count where it asked for the row count. So when the license is
/// absent, every variable object in the block is pinned as needed and the block
/// produces its full cartesian product.
///
/// Bound objects are unaffected: `?s a ex:Gadget` matches at most one flake per
/// subject, so existence-only carries its multiplicity exactly.
fn property_join_needed_vars(
    triples: &[TriplePattern],
    optional_triples: &[TriplePattern],
    required_where_vars: Option<&[VarId]>,
    var_counts: &HashMap<VarId, usize>,
    protected_vars: &HashSet<VarId>,
    where_dedup_safe: bool,
) -> HashSet<VarId> {
    let mut needed: HashSet<VarId> = HashSet::new();
    if let Some(rwv) = required_where_vars {
        needed.extend(rwv.iter().copied());
    }
    for (v, c) in var_counts {
        if *c > 1 || protected_vars.contains(v) {
            needed.insert(*v);
        }
    }
    if !where_dedup_safe {
        needed.extend(
            triples
                .iter()
                .chain(optional_triples)
                .filter_map(|tp| tp.o.as_var()),
        );
    }
    needed
}

/// Build an operator tree for a property-join-eligible block of triples.
///
/// Constructs a `PropertyJoinOperator` for the triples, then layers deferred
/// VALUES and any ready BINDs/FILTERs on top.
#[allow(clippy::too_many_arguments)]
fn build_property_join_block(
    triples: &[TriplePattern],
    optional_triples: &[TriplePattern],
    block_values: Vec<ValuesPattern>,
    pending_binds: Vec<BindPattern>,
    pending_filters: Vec<FilterPattern>,
    pushdown: &FilterPushdown,
    required_where_vars: Option<&[VarId]>,
    var_counts: &HashMap<VarId, usize>,
    protected_vars: &HashSet<VarId>,
    where_dedup_safe: bool,
    planning: &PlanningContext,
) -> Result<Option<BoxedOperator>> {
    let mut needed = property_join_needed_vars(
        triples,
        optional_triples,
        required_where_vars,
        var_counts,
        protected_vars,
        where_dedup_safe,
    );

    let mut available_vars: HashSet<VarId> = triples
        .iter()
        .flat_map(crate::ir::triple::TriplePattern::produced_vars)
        .collect();
    available_vars.extend(
        optional_triples
            .iter()
            .flat_map(crate::ir::triple::TriplePattern::produced_vars),
    );

    let (inline_ops, pending_binds, pending_filters) = build_inline_ops(
        pending_binds,
        pending_filters,
        Settled::all(available_vars),
        &pushdown.consumed_indices,
    );
    for op in &inline_ops {
        match op {
            InlineOperator::Filter(expr) => needed.extend(expr.referenced_vars()),
            InlineOperator::Bind { var, expr } => needed.extend(bind_referenced_vars(*var, expr)),
        }
    }

    let property_join = PropertyJoinOperator::new_with_options(
        triples,
        optional_triples,
        pushdown.object_bounds.clone(),
        Some(&needed),
        inline_ops,
        *planning,
    )?;
    let mut operator: Option<BoxedOperator> = Some(Box::new(property_join));

    if !block_values.is_empty() {
        operator = apply_values(operator, block_values);
    }

    if let Some(child) = operator.take() {
        operator = Some(apply_all_remaining(
            child,
            pending_binds,
            pending_filters,
            &pushdown.consumed_indices,
            planning,
        ));
    }

    Ok(operator)
}

/// Build an optimally-ordered sequence of inline operators.
///
/// First inlines any filters already eligible, then delegates to
/// [`inline_chain`] to iteratively inline binds and the filters they unlock.
/// The resulting sequence drops rows at the earliest possible point.
///
/// Returns (inline_operators, remaining_binds, remaining_filters) — remaining
/// items are those whose dependencies are not yet satisfied by `available_vars`.
fn build_inline_ops(
    pending_binds: Vec<BindPattern>,
    pending_filters: Vec<FilterPattern>,
    mut available: Settled,
    filter_idxs_consumed: &[usize],
) -> (Vec<InlineOperator>, Vec<BindPattern>, Vec<FilterPattern>) {
    let mut ops = Vec::new();

    let remaining_filters =
        inline_eligible_filters(&mut ops, pending_filters, &available, filter_idxs_consumed);

    let (remaining_binds, remaining_filters) = inline_chain(
        &mut ops,
        pending_binds,
        remaining_filters,
        &mut available,
        filter_idxs_consumed,
    );

    (ops, remaining_binds, remaining_filters)
}

/// Inline filters whose required variables are already available.
fn inline_eligible_filters(
    ops: &mut Vec<InlineOperator>,
    pending_filters: Vec<FilterPattern>,
    available: &Settled,
    filter_idxs_consumed: &[usize],
) -> Vec<FilterPattern> {
    let (ready, remaining) =
        partition_eligible_filters(pending_filters, available, filter_idxs_consumed);
    for expr in ready {
        ops.push(InlineOperator::Filter(PreparedBoolExpression::new(expr)));
    }
    remaining
}

/// Iteratively inline binds and the filters they unlock.
///
/// Loops until no more binds can be inlined. Each eligible bind is added,
/// then [`inline_eligible_filters`] runs to pick up any filters the new
/// variable made eligible. Returns the binds and filters that remain.
fn inline_chain(
    ops: &mut Vec<InlineOperator>,
    pending_binds: Vec<BindPattern>,
    pending_filters: Vec<FilterPattern>,
    available: &mut Settled,
    filter_idxs_consumed: &[usize],
) -> (Vec<BindPattern>, Vec<FilterPattern>) {
    let mut remaining_binds = pending_binds;
    let mut remaining_filters = pending_filters;
    let mut changed = true;
    while changed {
        changed = false;
        let mut still_pending = Vec::new();
        for bind in remaining_binds {
            // A bind whose expression reads graph flakes for a Cypher metadata
            // function must not be inlined: the inline evaluator (`apply_inline`)
            // is synchronous and so cannot run the async view-policy filter. Keep
            // it as a deferred `BindOperator`, which resolves metadata through the
            // policy-filtered async path. Cheap to defer — metadata calls are rare.
            if available.admits(&bind.required_vars)
                && !crate::eval::metadata_resolve::contains_metadata_read(&bind.expr)
            {
                available.bound.insert(bind.var);
                ops.push(InlineOperator::Bind {
                    var: bind.var,
                    expr: bind.expr,
                });
                changed = true;

                remaining_filters = inline_eligible_filters(
                    ops,
                    remaining_filters,
                    available,
                    filter_idxs_consumed,
                );
            } else {
                still_pending.push(bind);
            }
        }
        remaining_binds = still_pending;
    }

    (remaining_binds, remaining_filters)
}

/// Query-level planning metadata shared across triple-building functions.
///
/// Groups the parameters derived from the outer WHERE-planning pass that remain
/// constant across all triple blocks and inner calls. Constructing this once at
/// each logical call site and borrowing it is cheaper than threading seven
/// individual references through every helper.
pub(crate) struct TriplePlanContext<'a> {
    /// The block's list-view triples (`build_list_view_triple`).
    list_views: &'a crate::list_view::BlockListViews,
    required_where_vars: Option<&'a [VarId]>,
    var_counts: &'a HashMap<VarId, usize>,
    protected_vars: &'a HashSet<VarId>,
    group_by: &'a [VarId],
    where_dedup_safe: bool,
    planning: &'a PlanningContext,
    stats: Option<&'a StatsView>,
}

impl<'a> TriplePlanContext<'a> {
    fn hash_planner(&self, left: &Option<BoxedOperator>) -> HashJoinPlanner<'a> {
        HashJoinPlanner::new(self.stats)
            .with_row_goal(self.planning.row_goal)
            .with_left_estimate(left.as_ref().and_then(|op| op.estimated_rows()))
    }
}

/// Variables the not-yet-joined, not-folded `remaining` triples bind that are
/// not already bound in every row (see [`Settled`]).
fn unsettled_vars(
    remaining: &[TriplePattern],
    folded: &[bool],
    guaranteed: &HashSet<VarId>,
) -> HashSet<VarId> {
    remaining
        .iter()
        .zip(folded)
        .filter(|(_, folded)| !**folded)
        .flat_map(|(tp, _)| tp.produced_vars())
        .filter(|var| !guaranteed.contains(var))
        .collect()
}

/// Build an operator tree for a sequential scan/join block of triples.
///
/// Applies VALUES first (if any), then iterates triples building scan/join
/// operators, inlining eligible filters and binds into each step and applying
/// deferred BINDs/FILTERs as their dependencies become bound.
///
/// `guaranteed_upstream` holds the variables `operator` binds in every row.
/// Any other variable in its schema may be unbound on some rows, and a triple
/// of this block can still bind it, so a BIND or FILTER reading it waits for
/// that triple.
#[allow(clippy::too_many_arguments)]
fn build_sequential_join_block(
    operator: Option<BoxedOperator>,
    guaranteed_upstream: &HashSet<VarId>,
    triples: &[TriplePattern],
    block_values: Vec<ValuesPattern>,
    pending_binds: Vec<BindPattern>,
    pending_filters: Vec<FilterPattern>,
    pushdown: &FilterPushdown,
    ctx: &TriplePlanContext<'_>,
) -> Result<Option<BoxedOperator>> {
    let mut operator = operator;

    let mut guaranteed = guaranteed_upstream.clone();
    for vp in &block_values {
        guaranteed.extend(vp.bound_in_every_row());
    }
    if !block_values.is_empty() {
        operator = apply_values(operator, block_values);
    }

    let mut settled = Settled::all(bound_vars_from_operator(&operator));
    let mut pending_binds = pending_binds;
    let mut pending_filters = pending_filters;

    // Base required vars from the post-WHERE pipeline (SELECT, ORDER BY, etc.).
    // Computed once; filter/bind vars are added per-step using only remaining items.
    let base_vars: Option<HashSet<VarId>> = ctx
        .required_where_vars
        .map(|rwv| rwv.iter().copied().collect());

    // Tracks the running driving-chain cardinality across steps for the hash-join
    // cost model; `before_step` snapshots it against the live `bound` set per pattern.
    // Seed it from the incoming LEFT operator's estimate (e.g. a subquery producing
    // `WITH DISTINCT friend`) so the first probe is costed against the producer size,
    // not 1 — otherwise a large object predicate falsely trips scan-ratio-too-high.
    let mut hash_planner = ctx.hash_planner(&operator);
    let mut dead_before_step = 0usize;
    let mut folded = vec![false; triples.len()];
    for (k, tp) in triples.iter().enumerate() {
        if folded[k] {
            continue;
        }
        hash_planner.before_step(tp, &settled.bound);
        guaranteed.extend(tp.produced_vars());
        settled.unsettled = unsettled_vars(&triples[k + 1..], &folded[k + 1..], &guaranteed);
        let mut after = settled.clone();
        after.bound.extend(tp.produced_vars());
        // A list-view triple's list triples join outside its scan, so nothing
        // is evaluated inside the join: no fold, no inline FILTER or BIND.
        // Pending ones apply above it, once their variables are bound.
        let list_view = ctx.list_views.view_for(tp);

        // Later `?s <p> ?v . FILTER(range on ?v)` pairs answered as a semi-join
        // behind this step — see `RangeSemiJoinOperator`.
        let folds = match base_vars.as_ref().filter(|_| list_view.is_none()) {
            Some(base) => collect_range_semijoin_folds(
                tp,
                k,
                triples,
                &folded,
                &settled.bound,
                &after,
                base,
                &pending_binds,
                &pending_filters,
                &pushdown.consumed_indices,
                &pushdown.object_bounds,
                ctx,
                hash_planner.step_est(),
            ),
            None => Vec::new(),
        };
        for fold in &folds {
            folded[fold.triple_idx] = true;
        }
        if !folds.is_empty() {
            pending_filters.retain(|f| {
                !folds
                    .iter()
                    .any(|x| x.filter_original_idx == f.original_idx)
            });
        }

        // Build interleaved inline operators: eligible filters first, then binds
        // whose required vars are all available after this triple, interleaved
        // with the filters each bind unlocks.
        let (inline_ops, remaining_binds, remaining_filters) = if list_view.is_some() {
            (Vec::new(), pending_binds, pending_filters)
        } else {
            build_inline_ops(
                pending_binds,
                pending_filters,
                after.clone(),
                &pushdown.consumed_indices,
            )
        };
        pending_binds = remaining_binds;
        pending_filters = remaining_filters;

        // Compute live vars using only REMAINING filters and binds (after inline
        // consumption). Inline-consumed and previously deferred/fused items no
        // longer contribute to liveness.
        let live_vars = base_vars.as_ref().map(|base| {
            let unplaced = Unplaced {
                triples: triples[k + 1..]
                    .iter()
                    .zip(&folded[k + 1..])
                    .filter(|(_, folded)| !**folded)
                    .map(|(t, _)| t)
                    .collect(),
                // Applied ahead of the block's first step.
                values: &[],
                binds: &pending_binds,
                filters: &pending_filters,
            };
            let mut live: HashSet<VarId> = base.clone();
            live.extend(unplaced.read_vars());
            live.into_iter().collect::<Vec<VarId>>()
        });

        let pruned_vars: Option<HashSet<VarId>> = if ctx.where_dedup_safe {
            live_vars.as_ref().map(|live| {
                let live_set: HashSet<VarId> = live.iter().copied().collect();
                after
                    .bound
                    .iter()
                    .copied()
                    .filter(|v| !live_set.contains(v))
                    .collect()
            })
        } else {
            None
        };

        // The join must still carry the folded filters' operands for the
        // semi-join's re-check; the semi-join then trims them away.
        let join_live: Option<Vec<VarId>> = live_vars.as_ref().map(|live| {
            let mut vars = live.clone();
            for fold in &folds {
                for v in fold.condition.filter.referenced_vars() {
                    if v != fold.condition.value_var && !vars.contains(&v) {
                        vars.push(v);
                    }
                }
            }
            vars
        });

        let emit = emit_mask_for_triple(tp, ctx.var_counts, ctx.protected_vars);
        let op = match list_view {
            Some(view) => build_list_view_triple(
                operator,
                tp,
                view,
                &pushdown.object_bounds,
                join_live.as_deref(),
                emit,
                ctx.group_by,
                ctx.planning,
                &hash_planner,
            ),
            None => build_scan_or_join(
                operator,
                tp,
                &pushdown.object_bounds,
                inline_ops,
                join_live.as_deref(),
                emit,
                ctx.group_by,
                ctx.planning,
                &hash_planner,
            ),
        };
        let mut op = op;
        if let Some(estimate) = hash_planner.step_estimate() {
            op.set_step_estimate(estimate);
        }
        let op: BoxedOperator = if folds.is_empty() {
            op
        } else {
            let subject_var = folds[0].subject_var;
            let conditions = folds.into_iter().map(|f| f.condition).collect();
            Box::new(RangeSemiJoinOperator::new(
                op,
                subject_var,
                conditions,
                live_vars.as_deref(),
                *ctx.planning,
            ))
        };
        settled.bound.extend(op.schema().iter().copied());
        operator = Some(op);

        if let Some(child) = operator.take() {
            let (child, new_binds, new_filters) = apply_deferred_patterns(
                child,
                &mut settled,
                pending_binds,
                pending_filters,
                &pushdown.consumed_indices,
                ctx.planning,
            );
            pending_binds = new_binds;
            pending_filters = new_filters;
            let dead_after_step = pruned_vars.as_ref().map_or(0, HashSet::len);
            operator = if ctx.where_dedup_safe
                && early_dedup_needed(dead_before_step, dead_after_step, ctx.planning)
            {
                Some(Box::new(DistinctOperator::new(child)))
            } else {
                Some(child)
            };
            dead_before_step = dead_before_step.max(dead_after_step);
        }
    }

    if !pending_binds.is_empty() || !pending_filters.is_empty() {
        let child = require_child(operator, "Filters")?;
        operator = Some(apply_all_remaining(
            child,
            pending_binds,
            pending_filters,
            &pushdown.consumed_indices,
            ctx.planning,
        ));
    }

    Ok(operator)
}

/// Test-only convenience wrapper for WHERE planning.
///
/// Treats all WHERE-bound variables as needed and does not provide GROUP BY hints.
#[cfg(test)]
pub fn build_where_operators(
    patterns: &[Pattern],
    stats: Option<Arc<StatsView>>,
    required_where_vars: Option<&[VarId]>,
    planning: &PlanningContext,
) -> Result<BoxedOperator> {
    let mut needed: HashSet<VarId> = HashSet::new();
    let mut counts: HashMap<VarId, usize> = HashMap::new();
    collect_var_stats(patterns, &mut counts, &mut needed);
    needed.extend(counts.keys().copied());
    build_where_operators_with_needed(
        patterns,
        stats,
        &needed,
        &[],
        false,
        required_where_vars,
        planning,
    )
}

/// Build WHERE operators with explicit needed-vars and GROUP BY keys.
///
/// `needed_vars` are the variables that must survive the WHERE stage (because they
/// are used by GROUP BY, aggregates, HAVING, ORDER BY, projection, etc.).
///
/// `where_dedup_safe` asserts that downstream cannot observe WHERE-output row
/// multiplicity (a non-grouped `SELECT DISTINCT`, or a grouping phase whose
/// aggregates are all duplicate-insensitive — the caller owns that analysis;
/// see `build_operator_tree_inner`). When set, the join chain collapses
/// duplicate rows with a `DistinctOperator` at every step where projection
/// trimming dropped a dead variable, preventing duplicate multiplicity from
/// compounding through deep existential chains.
pub fn build_where_operators_with_needed(
    patterns: &[Pattern],
    stats: Option<Arc<StatsView>>,
    needed_vars: &HashSet<VarId>,
    group_by: &[VarId],
    where_dedup_safe: bool,
    required_where_vars: Option<&[VarId]>,
    planning: &PlanningContext,
) -> Result<BoxedOperator> {
    build_where_operators_seeded_with_needed(
        None,
        patterns,
        stats,
        needed_vars,
        group_by,
        where_dedup_safe,
        required_where_vars,
        planning,
    )
}

/// Collect an optimizable inner-join block consisting of:
/// - `VALUES` (SPARQL VALUES)
/// - `Triple`
/// - `BIND` (when safe - all referenced variables already bound)
/// - `FILTER`s (all filters, regardless of variable binding status)
///
/// FILTERs are collected unconditionally. Filters referencing variables not yet bound
/// in left-to-right order will be applied later when their required variables become
/// bound. This allows users to write FILTER patterns anywhere in the WHERE clause —
/// the system automatically moves each filter to execute immediately after all of its
/// required variables are bound.
///
/// A BIND is considered safe to include in the block if **all** variables referenced
/// by its expression are already bound by preceding patterns (original order). BINDs
/// with unbound inputs cannot be deferred - they must fail at their original position.
/// A constant-IRI BIND ahead of the block's first triple that seeds the block ends
/// it (`bind_seeds_block`), unless the block would plan as a property join
/// without it (`seed_defers_to_property_join`). `has_upstream_seed` says whether
/// an operator feeds the block.
///
/// `VALUES` is always safe to include because it is an inner-join constraint/seed.
pub fn collect_inner_join_block(
    patterns: &[Pattern],
    start: usize,
    has_upstream_seed: bool,
) -> InnerJoinBlock {
    collect_block(patterns, start, Some(has_upstream_seed))
}

/// `seeding` is `None` to collect a seeding BIND like any other.
fn collect_block(patterns: &[Pattern], start: usize, seeding: Option<bool>) -> InnerJoinBlock {
    let mut i = start;
    let mut values: Vec<ValuesPattern> = Vec::new();
    let mut triples: Vec<TriplePattern> = Vec::new();
    let mut binds: Vec<BindPattern> = Vec::new();
    let mut filters: Vec<FilterPattern> = Vec::new();
    let mut list_views = crate::list_view::BlockListViews::default();
    let mut bound_vars: HashSet<VarId> = HashSet::new();

    while i < patterns.len() {
        match &patterns[i] {
            // Planned as its triple; its join hides list members and adds the
            // list triples (`build_list_view_triple`).
            Pattern::ListView(lv) => {
                bound_vars.extend(lv.triple.produced_vars());
                triples.push(lv.triple.clone());
                list_views.push(lv);
                i += 1;
            }
            Pattern::Values { vars, rows } => {
                // VALUES binds its vars immediately (join seed/constraint).
                bound_vars.extend(vars.iter().copied());
                values.push(ValuesPattern::new(vars.clone(), rows.clone()));
                i += 1;
            }
            Pattern::Triple(tp) => {
                // Triples add bindings (subject/object vars) to the local bound set.
                bound_vars.extend(tp.produced_vars());
                triples.push(tp.clone());
                i += 1;
            }
            Pattern::Bind { var, expr } => {
                // What precedes it then runs ahead of the block too, so only
                // FILTERs, VALUES and constant-IRI BINDs may: an earlier literal
                // BIND has to stay a term check rather than become a probe.
                if let Some(has_upstream_seed) = seeding {
                    if triples.is_empty()
                        && binds.iter().all(|b| b.expr.is_constant_iri())
                        && bind_seeds_block(*var, expr, &patterns[i + 1..])
                        && (has_upstream_seed
                            || !seed_defers_to_property_join(patterns, start, *var))
                    {
                        break;
                    }
                }
                if let Some(bind) = BindPattern::when_eligible(*var, expr, &bound_vars) {
                    bound_vars.insert(*var);
                    binds.push(bind);
                    i += 1;
                } else {
                    // Unsafe to move this BIND: it depends on vars not yet bound.
                    break;
                }
            }
            Pattern::Filter(expr) => {
                // Collect all filters unconditionally. Filters referencing variables
                // not yet bound will be applied later when their required variables
                // become bound (after subsequent triples). This allows users to write
                // FILTER patterns anywhere in the WHERE clause — the system automatically
                // moves each filter to execute immediately after all of its required
                // variables are bound.
                filters.push(FilterPattern::new(filters.len(), expr.clone()));
                i += 1;
            }
            _ => break,
        }
    }

    InnerJoinBlock {
        end_index: i,
        values,
        triples,
        binds,
        filters,
        list_views,
    }
}

/// Does `BIND(<iri> AS ?var)`, ahead of a block's triples, have to run before them?
///
/// `reorder_patterns` places a variable-free BIND first and costs every later
/// pattern with `?var` bound. Held in the block, the BIND is only applied after
/// the first scan, which then runs with `?var` free: `BIND(<q> AS ?o) ?s <p> ?o`
/// reads every `<p>` triple. Run on its own, the BIND seeds the block and each
/// scan reading `?var` probes the constant.
///
/// IRIs only. A literal probe matches by value across numeric subtypes, unlike
/// the term comparison the held-back BIND makes.
fn bind_seeds_block(var: VarId, expr: &Expression, rest: &[Pattern]) -> bool {
    expr.is_constant_iri()
        && rest
            .iter()
            .take_while(|p| {
                matches!(
                    p,
                    Pattern::Triple(_)
                        | Pattern::ListView(_)
                        | Pattern::Values { .. }
                        | Pattern::Bind { .. }
                        | Pattern::Filter(_)
                )
            })
            .any(|p| match p {
                Pattern::Triple(tp) => tp.referenced_vars().contains(&var),
                Pattern::ListView(lv) => lv.triple.referenced_vars().contains(&var),
                _ => false,
            })
}

/// Does the block, with the BIND held back, plan as a property join that seeding
/// would take it off?
///
/// A seed gives the block an upstream operator, and a `PropertyJoinOperator` needs
/// none (`analyze_property_join_plan`). Held back, the join starts from the star's
/// bound object. Seeded, the chain starts at the triple reading `?var`, which
/// `count / ndv` prices as rare whatever the constant: `BIND(ex:Common AS ?c)
/// ?s ex:lang "fr" ; … ex:about ?c`, with `ex:Common` on half the subjects, then
/// probes `ex:lang` once per subject naming it. A seed into the star's subject
/// stays, since it pins the star to a single subject. A block with an upstream
/// operator has no property join to keep, so the caller skips this; an OPTIONAL
/// body is planned once per outer row.
fn seed_defers_to_property_join(patterns: &[Pattern], start: usize, var: VarId) -> bool {
    let held = collect_block(patterns, start, None);
    if !held.list_views.is_empty() || held.triples.iter().any(|tp| tp.s.as_var() == Some(var)) {
        return false;
    }
    let filters: Vec<Expression> = held.filters.iter().map(|f| f.expr.clone()).collect();
    let (object_bounds, _) = extract_bounds_from_filters(&held.triples, &filters);
    analyze_property_join_plan(
        patterns,
        held.end_index,
        &held.triples,
        &object_bounds,
        false,
    )
    .0
    .can_property_join
}

/// What `seed` hands the group planned on top of it. An operator that cannot see
/// its rows reports every schema variable as bound on every row.
fn seed_vars(seed: &dyn Operator) -> SeedVars {
    let schema: HashSet<VarId> = seed.schema().iter().copied().collect();
    match seed.bound_in_every_row() {
        Some(vars) => SeedVars {
            schema,
            bound_in_every_row: vars.into_iter().collect(),
        },
        None => SeedVars::all_bound(schema),
    }
}

/// Build WHERE operators with an optional initial seed operator (back-compat wrapper).
///
/// Treats all WHERE-bound vars as needed and does not provide GROUP BY hints.
pub fn build_where_operators_seeded(
    seed: Option<BoxedOperator>,
    patterns: &[Pattern],
    stats: Option<Arc<StatsView>>,
    required_where_vars: Option<&[VarId]>,
    planning: &PlanningContext,
) -> Result<BoxedOperator> {
    let mut needed: HashSet<VarId> = HashSet::new();
    let mut counts: HashMap<VarId, usize> = HashMap::new();
    collect_var_stats(patterns, &mut counts, &mut needed);
    needed.extend(counts.keys().copied());
    build_where_operators_seeded_with_needed(
        seed,
        patterns,
        stats,
        &needed,
        &[],
        false,
        required_where_vars,
        planning,
    )
}

/// Drop provably-redundant `?s rdf:type <C>` filters from a conjunctive block.
///
/// When `?s` is the subject of a concrete predicate `P` elsewhere in the block
/// and stats prove every subject of `P` is an instance of `C`
/// (`predicate_subjects_all_in_class_by_iri` — the count of `P`-flakes from
/// `C`-typed subjects equals `P`'s total flake count), the `rdf:type` triple
/// matches every row and binds nothing new (constant class object; `?s` stays
/// bound by `P`), so it is sound to remove. The stats method is itself gated to
/// trustworthy current-state coverage; this adds the current-state plan gate and
/// the structural "`?s` is otherwise bound by `P`" requirement.
///
/// Operates only on the supplied top-level conjunctive list — nested
/// GRAPH/OPTIONAL/UNION/subquery scopes are left untouched. Returns `None` when
/// nothing is elided so callers can keep borrowing the original slice.
fn elide_redundant_type_filters(
    patterns: &[Pattern],
    stats: Option<&StatsView>,
    planning: &PlanningContext,
) -> Option<Vec<Pattern>> {
    if planning.is_history() {
        return None;
    }
    let stats = stats?;
    if !stats.class_coverage_trustworthy {
        return None;
    }

    // Concrete (IRI) predicates each variable is the SUBJECT of, excluding rdf:type.
    let mut subject_preds: HashMap<VarId, Vec<Arc<str>>> = HashMap::new();
    for p in patterns {
        if let Pattern::Triple(tp) = p {
            if let (Ref::Var(s), Ref::Iri(pred)) = (&tp.s, &tp.p) {
                if !tp.p.is_rdf_type() {
                    subject_preds.entry(*s).or_default().push(pred.clone());
                }
            }
        }
    }
    if subject_preds.is_empty() {
        return None;
    }

    let mut remove = vec![false; patterns.len()];
    let mut any = false;
    for (i, p) in patterns.iter().enumerate() {
        let Pattern::Triple(tp) = p else { continue };
        if !tp.p.is_rdf_type() {
            continue;
        }
        let Ref::Var(s) = &tp.s else { continue };
        let Term::Iri(class_iri) = &tp.o else {
            continue;
        };
        let Some(preds) = subject_preds.get(s) else {
            continue;
        };
        if preds
            .iter()
            .any(|pred| stats.predicate_subjects_all_in_class_by_iri(pred, class_iri))
        {
            remove[i] = true;
            any = true;
        }
    }
    if !any {
        return None;
    }
    Some(
        patterns
            .iter()
            .zip(remove)
            .filter(|(_, drop)| !drop)
            .map(|(p, _)| p.clone())
            .collect(),
    )
}

/// The constant term a single-row VALUES cell stands for, when it is a reference.
///
/// Only reference bindings convert: a literal cell would have to reproduce the
/// datatype/language matching rules that `TriplePattern::dtc` and the scan layer
/// apply to `Term::Value`, and getting that subtly wrong changes results rather
/// than timings.
fn values_cell_as_ref_term(binding: &crate::binding::Binding) -> Option<Term> {
    match binding {
        crate::binding::Binding::Sid { sid, .. } => Some(Term::Sid(sid.clone())),
        crate::binding::Binding::IriMatch { iri, .. } => Some(Term::Iri(iri.clone())),
        _ => None,
    }
}

/// Drop a reified-edge component nobody reads: a `TermComponents` position
/// (or a `BIND(SUBJECT|PREDICATE|OBJECT(?term) AS ?v)`) whose variable no
/// other pattern, the seed, the post-WHERE pipeline or the projection reads.
/// A variable the seed binds keeps its position, which is then the equality
/// check. A `TermComponents` left with no variable and no constant subject
/// to anchor on goes too: its constants are the link scan's filters. The
/// `f:reifies*` twin of this rule is `elide_redundant_chain`.
pub(crate) fn elide_unread_term_binds(
    patterns: &[Pattern],
    needed_vars: &HashSet<VarId>,
    required_where_vars: Option<&[VarId]>,
    seed_schema: &HashSet<VarId>,
) -> Option<Vec<Pattern>> {
    fn is_term_accessor(expr: &Expression) -> bool {
        matches!(
            expr,
            Expression::Call {
                func: Function::TripleSubject | Function::TriplePredicate | Function::TripleObject,
                args,
            } if matches!(args.as_slice(), [Expression::Var(_)])
        )
    }
    if !patterns.iter().any(|p| {
        matches!(p, Pattern::Bind { expr, .. } if is_term_accessor(expr))
            || matches!(p, Pattern::TermComponents(_))
    }) {
        return None;
    }
    let mut counts: HashMap<VarId, usize> = HashMap::new();
    let mut all_vars: HashSet<VarId> = HashSet::new();
    collect_var_stats(patterns, &mut counts, &mut all_vars);
    let unread = |var: VarId| {
        counts.get(&var).copied().unwrap_or(0) <= 1
            && !needed_vars.contains(&var)
            && !required_where_vars.is_some_and(|r| r.contains(&var))
            && !seed_schema.contains(&var)
    };
    let mut changed = false;
    let kept: Vec<Pattern> = patterns
        .iter()
        .filter_map(|p| match p {
            Pattern::Bind { var, expr } if is_term_accessor(expr) && unread(*var) => {
                changed = true;
                None
            }
            Pattern::TermComponents(tc) => {
                let mut tc = tc.clone();
                for c in [&mut tc.subject, &mut tc.predicate, &mut tc.object] {
                    if c.var().is_some_and(unread) {
                        *c = crate::ir::Component::Any;
                        changed = true;
                    }
                }
                // Constant components are also the link scan's filters; the
                // pattern stays for a variable to bind or an endpoint to
                // anchor.
                let keep = tc.components().into_iter().any(|c| c.var().is_some())
                    || matches!(tc.subject, crate::ir::Component::Node(_))
                    || matches!(
                        tc.object,
                        crate::ir::Component::Node(_) | crate::ir::Component::Literal(..)
                    );
                if !keep {
                    changed = true;
                }
                keep.then_some(Pattern::TermComponents(tc))
            }
            other => Some(other.clone()),
        })
        .collect();
    changed.then_some(kept)
}

/// Drop VALUES columns that are UNDEF in every row, and a VALUES left with no
/// columns and exactly one row.
///
/// Such a column constrains nothing, yet planning reads its variable as bound:
/// the cost model prices triples on it as lookups, and BINDs and FILTERs on it
/// must be held back until a triple really binds it. Without it,
/// `VALUES ?x { UNDEF }` (a parameterized query's "any value") plans exactly
/// like the query written without the VALUES.
///
/// A column is dropped only while another pattern of the group still binds its
/// variable, so the variable stays in scope for `SELECT *` and projection. A
/// table with no column left keeps its row count, so one with several rows (a
/// multiplicity) or none (an empty result) stays as written.
///
/// Returns `None` when nothing changed, so callers keep borrowing the original
/// slice.
fn drop_undef_values_columns(patterns: &[Pattern]) -> Option<Vec<Pattern>> {
    use crate::ir::pattern::values_column_all_undef;

    let bound_elsewhere = |at: usize, var: VarId| {
        patterns.iter().enumerate().any(|(j, p)| {
            j != at
                && match p {
                    Pattern::Values { vars, rows } => vars
                        .iter()
                        .position(|v| *v == var)
                        .is_some_and(|col| !values_column_all_undef(rows, col)),
                    other => other.produced_vars().contains(&var),
                }
        })
    };

    let mut rewrites: Vec<(usize, Option<Pattern>)> = Vec::new();
    for (at, p) in patterns.iter().enumerate() {
        let Pattern::Values { vars, rows } = p else {
            continue;
        };
        let dropped: Vec<usize> = (0..vars.len())
            .filter(|&col| values_column_all_undef(rows, col) && bound_elsewhere(at, vars[col]))
            .collect();
        if dropped.is_empty() {
            continue;
        }
        if dropped.len() == vars.len() {
            if rows.len() == 1 {
                rewrites.push((at, None));
            }
            continue;
        }
        let kept = |col: &usize| !dropped.contains(col);
        rewrites.push((
            at,
            Some(Pattern::Values {
                vars: (0..vars.len()).filter(kept).map(|col| vars[col]).collect(),
                rows: rows
                    .iter()
                    .map(|row| {
                        (0..row.len())
                            .filter(kept)
                            .map(|col| row[col].clone())
                            .collect()
                    })
                    .collect(),
            }),
        ));
    }
    if rewrites.is_empty() {
        return None;
    }

    let mut out = patterns.to_vec();
    for (at, replacement) in rewrites.into_iter().rev() {
        match replacement {
            Some(values) => out[at] = values,
            None => {
                out.remove(at);
            }
        }
    }
    Some(out)
}

/// Substitute a single-row VALUES' IRI into the object position of the triples
/// it constrains, keeping the VALUES pattern itself.
///
/// `VALUES ?o { <iri> }` *is* the constant `<iri>` — one row, one binding — so a
/// sibling `?s <p> ?o` is the same pattern as `?s <p> <iri>`. Only the constant
/// form narrows anything, though: a VALUES binding a leaf object var is deferred
/// above the star (see [`split_values_seeding_star`] and
/// [`build_property_join_block`]), so `PropertyJoinOperator` drives off whatever
/// else is bound, drains that predicate's whole extent, and only then does the
/// one-row VALUES filter it. Measured on a 200k-claim ledger: 54 ms versus 0.0 ms
/// for the same query with the IRI written inline, and 240 ms versus 0.1 ms once
/// the star widens to five predicates.
///
/// The VALUES stays in the list, so the variable is still bound for projection,
/// FILTERs, and later patterns — it just no longer has to do the narrowing.
///
/// Deliberately narrow, because each relaxation reaches code with its own gates:
/// - **one row only** — a multi-row VALUES is a set, not a constant;
/// - **reference cells only** — see [`values_cell_as_ref_term`];
/// - **object position only** — a var used as subject or predicate keeps today's
///   behaviour ([`split_values_seeding_star`] already seeds the subject case, and
///   the fixed-subject scan fast paths carry their own absent-subject gates);
/// - **one inner-join region only** — substitution never crosses a compound
///   pattern such as UNION/OPTIONAL/MINUS/EXISTS/NOT EXISTS/subquery. MINUS in
///   particular changes meaning when a shared variable stops appearing before
///   it; keeping each VALUES and rewritten triple in the same contiguous
///   Triple/VALUES/BIND/FILTER region preserves that variable-domain boundary.
///
/// Returns `None` when nothing was substituted, so callers keep borrowing the
/// original slice.
fn inline_singleton_values_objects(patterns: &[Pattern]) -> Option<Vec<Pattern>> {
    // Preserve the existing subject/predicate seeding paths everywhere in this
    // list. This is intentionally more conservative than checking per region:
    // one variable keeps one planning role throughout the enclosing group.
    let mut non_object_vars: HashSet<VarId> = HashSet::new();
    for p in patterns {
        if let Pattern::Triple(tp) = p {
            if let Ref::Var(v) = &tp.s {
                non_object_vars.insert(*v);
            }
            if let Ref::Var(v) = &tp.p {
                non_object_vars.insert(*v);
            }
        }
    }

    // Coupled with the order-sensitive classification in
    // `planner::reorder_patterns` (see its `order_sensitive` match): a
    // variable-free FILTER and a `BIND(BNODE(..))` are ordered against
    // everything their predecessors produce, yet both are inner-join members
    // here. Folding is safe for them today because the rewrite REPLACES ONLY
    // triple objects and keeps every pattern — the retained one-row VALUES goes
    // on producing its variable, so no preceding-produced set shrinks. A new
    // order-sensitive classification that is also an inner-join member would
    // break that, which `fold_survives_a_variable_free_filter_in_its_region`
    // pins.
    let is_inner_join_member = |p: &Pattern| {
        matches!(
            p,
            Pattern::Triple(_) | Pattern::Values { .. } | Pattern::Bind { .. } | Pattern::Filter(_)
        )
    };

    let mut replacements: Vec<(usize, Term)> = Vec::new();
    let mut start = 0;
    while start < patterns.len() {
        if !is_inner_join_member(&patterns[start]) {
            start += 1;
            continue;
        }

        let mut end = start + 1;
        while end < patterns.len() && is_inner_join_member(&patterns[end]) {
            end += 1;
        }

        // Constants are local to this contiguous inner-join region. In
        // particular, a VALUES after MINUS cannot rewrite a triple before the
        // MINUS: doing so removes the shared variable from the anti-join's
        // order-preservation set before the VALUES has bound it.
        let mut constants: HashMap<VarId, Term> = HashMap::new();
        for p in &patterns[start..end] {
            if let Pattern::Values { vars, rows } = p {
                let [row] = rows.as_slice() else { continue };
                for (var, cell) in vars.iter().zip(row) {
                    if !non_object_vars.contains(var) {
                        if let Some(term) = values_cell_as_ref_term(cell) {
                            constants.insert(*var, term);
                        }
                    }
                }
            }
        }

        for (offset, p) in patterns[start..end].iter().enumerate() {
            let Pattern::Triple(tp) = p else { continue };
            if tp.dtc.is_some() {
                continue;
            }
            let Some(object_var) = tp.o.as_var() else {
                continue;
            };
            if let Some(term) = constants.get(&object_var) {
                replacements.push((start + offset, term.clone()));
            }
        }

        start = end;
    }

    if replacements.is_empty() {
        return None;
    }

    let mut rewritten = patterns.to_vec();
    for (idx, term) in replacements {
        let Pattern::Triple(tp) = &mut rewritten[idx] else {
            unreachable!("replacement indices only come from triple patterns")
        };
        tp.o = term;
    }
    Some(rewritten)
}

/// Build WHERE operators with an optional initial seed operator and explicit needed-vars + GROUP BY keys.
///
/// Handles all pattern types: Triple, VALUES, BIND, FILTER, OPTIONAL, UNION,
/// MINUS, EXISTS, PropertyPath, Subquery, and search patterns.
///
/// Contiguous runs of Triple/VALUES/BIND/FILTER patterns are collected into
/// inner-join blocks by [`collect_inner_join_block`], then built as either a
/// `PropertyJoinOperator` or a sequential scan/join chain. All other patterns
/// (OPTIONAL, UNION, MINUS, etc.) are processed one at a time.
///
/// Pattern reordering is applied upfront via [`reorder_patterns`] using
/// selectivity-based cost estimation.
///
/// - If `seed` is `Some`, it is used as the starting operator for the pattern list.
/// - If `seed` is `None` and the first pattern is non-triple, an `EmptyOperator` is used.
/// - `stats` provides property/class statistics for selectivity-based pattern reordering.
#[allow(clippy::too_many_arguments)]
pub fn build_where_operators_seeded_with_needed(
    seed: Option<BoxedOperator>,
    patterns: &[Pattern],
    stats: Option<Arc<StatsView>>,
    needed_vars: &HashSet<VarId>,
    group_by: &[VarId],
    where_dedup_safe: bool,
    required_where_vars: Option<&[VarId]>,
    planning: &PlanningContext,
) -> Result<BoxedOperator> {
    // `planning` is captured here and threaded into every operator that
    // builds late subplans (UNION, OPTIONAL, EXISTS, MINUS, GRAPH, SERVICE,
    // SUBQUERY, FILTER EXISTS, scan/join chain). The invariant: late
    // builders never call `PlanningContext::current()` themselves —
    // they capture the value passed here.
    if patterns.is_empty() {
        // Empty patterns = one row with empty schema
        return Ok(seed.unwrap_or_else(|| Box::new(EmptyOperator::new())));
    }

    // Edge-annotation expansion: Pattern::EdgeAnnotation is flattened into
    // the equivalent base edge plus the reifier's `rdf:reifies` link plus
    // the body. The standard scan/join machinery
    // handles the rest. The base-edge triple is always emitted, which
    // gives the annotation its visibility check for free: the base edge
    // must be currently asserted under the snapshot's normal
    // policy/visibility rules, or no row survives the join.
    // Skip the clone+rebuild entirely when the block has no edge-annotation
    // patterns (the overwhelmingly common, non-RDF-1.2 case): borrow the
    // original slice instead of allocating an expanded copy. The presence
    // check is allocation-free and exhaustive, so behavior is identical
    // whenever annotations are actually present.
    let expanded_storage: std::borrow::Cow<'_, [Pattern]> =
        if pattern_tree_has_edge_annotation(patterns) {
            std::borrow::Cow::Owned(expand_edge_annotation_patterns_for(
                patterns,
                planning.default_graph_union,
            ))
        } else {
            std::borrow::Cow::Borrowed(patterns)
        };
    let patterns: &[Pattern] = &expanded_storage;

    // Drop provably-redundant `?s rdf:type <C>` filters before planning. The
    // membership check costs a per-row index seek over the whole block but
    // removes no rows when stats prove the predicate's subjects are all `C`.
    let elided_storage = elide_redundant_type_filters(patterns, stats.as_deref(), planning);
    let patterns: &[Pattern] = elided_storage.as_deref().unwrap_or(patterns);

    let undef_dropped_storage = drop_undef_values_columns(patterns);
    let patterns: &[Pattern] = undef_dropped_storage.as_deref().unwrap_or(patterns);

    // Within each inner-join region, fold a single-row VALUES' IRI into the
    // object position it constrains, so reordering and the scan layer both see
    // a constant instead of a variable the VALUES wrapper only filters later.
    let inlined_storage = inline_singleton_values_objects(patterns);
    let patterns: &[Pattern] = inlined_storage.as_deref().unwrap_or(patterns);

    let seed_vars = seed.as_deref().map(|op| seed_vars(op)).unwrap_or_default();

    // A reified-edge position nobody reads costs a dictionary lookup per row
    // and removes none; the link lowering relates every variable position.
    let term_bind_storage = elide_unread_term_binds(
        patterns,
        needed_vars,
        required_where_vars,
        &seed_vars.schema,
    );
    let patterns: &[Pattern] = term_bind_storage.as_deref().unwrap_or(patterns);

    // Apply generalized pattern reordering upfront for all pattern lists.
    //
    // reorder_patterns determines optimal placement of all patterns
    // (triples, compound patterns like UNION/OPTIONAL/MINUS/EXISTS/Subquery)
    // using selectivity-based cost estimation. This subsumes the per-block
    // reorder_patterns_seeded calls that previously handled triple-only blocks.
    let reordered_storage =
        reorder_patterns_for_goal(patterns, stats.as_deref(), &seed_vars, planning.row_goal);
    let patterns = &reordered_storage;

    // Compute variable stats for emission pruning and join heuristics.
    let (var_counts, protected_vars) = compute_where_var_stats(patterns, needed_vars);

    // If no explicit seed, determine if we need an empty seed.
    //
    // We only need a synthetic empty seed when the first pattern *requires* an upstream
    // operator. Triples/VALUES/BIND can build their own empty seed on demand via
    // `get_or_empty_seed(...)`, and pre-inserting an EmptyOperator would incorrectly
    // block PropertyJoinOperator selection (because `operator.is_none()` would be false).
    // A list-view triple is planned as its triple, in the same block.
    let needs_empty_seed = seed.is_none()
        && !matches!(
            patterns.first(),
            Some(
                Pattern::Triple(_)
                    | Pattern::ListView(_)
                    | Pattern::Values { .. }
                    | Pattern::Bind { .. }
            )
        );

    // Start with provided seed, else start with empty operator if needed
    let mut operator: Option<BoxedOperator> = if let Some(seed) = seed {
        Some(seed)
    } else if needs_empty_seed {
        Some(Box::new(EmptyOperator::new()))
    } else {
        None
    };

    // Precompute suffix variable sets for O(1) augmentation at each pattern.
    let empty_suffix = HashSet::new();
    let suffix_vars = required_where_vars
        .map(|_| precompute_suffix_vars(patterns))
        .unwrap_or_default();
    // Helper: compute augmented required vars for position j.
    let augmented_at = |pos: usize| -> Option<Vec<VarId>> {
        augment_with_suffix(
            required_where_vars,
            suffix_vars.get(pos).unwrap_or(&empty_suffix),
        )
    };

    // Variables bound in every row of `operator`, grown as patterns are applied.
    let mut guaranteed = seed_vars.bound_in_every_row;
    let mut guaranteed_through = 0;

    let mut i = 0;
    while i < patterns.len() {
        match &patterns[i] {
            Pattern::Triple(_)
            | Pattern::ListView(_)
            | Pattern::Values { .. }
            | Pattern::Bind { .. } => {
                let start = i;
                for applied in &patterns[guaranteed_through..start] {
                    guaranteed.extend(must_bind_vars(applied, BindTargets::MayBeUnbound));
                }
                guaranteed_through = start;
                let block = collect_inner_join_block(patterns, start, operator.is_some());
                let end = block.end_index;

                // `collect_inner_join_block` may consume *zero* patterns when the
                // current pattern is not safe to hoist (e.g. BIND with unbound vars).
                // Fall back to processing one pattern to ensure `i` advances.
                if end == start {
                    operator = build_single_pattern(
                        operator.take(),
                        &patterns[start],
                        &var_counts,
                        &protected_vars,
                        group_by,
                        planning,
                    );
                    i = start + 1;
                    continue;
                }
                i = end;

                // Hot path: triples only (no BIND/FILTER).
                // Skip dependency bookkeeping entirely.
                if block.binds.is_empty() && block.filters.is_empty() {
                    let mut augmented_rwv = augmented_at(end);

                    if operator.is_none()
                        && !block.values.is_empty()
                        && is_property_join(&block.triples)
                        && !planning.multi_default_graph
                        && !planning.is_history()
                    {
                        if let Some((vi, ti)) = selective_object_values_seed(
                            &block.values,
                            &block.triples,
                            stats.as_deref(),
                        ) {
                            let mut values = block.values;
                            let seed = values.remove(vi);
                            let mut triples = block.triples;
                            let driver = triples.remove(ti);
                            // Test the other endpoints before fetching unrestrained
                            // payload columns. Stable sort preserves other ties.
                            // Property-join eligibility guarantees distinct object
                            // vars, so no other triple shares the seed var.
                            triples.sort_by_key(|tp| {
                                !values.iter().any(|vp| {
                                    object_values_var(vp).is_some_and(|v| tp.o.as_var() == Some(v))
                                })
                            });
                            triples.insert(0, driver);
                            let ctx = TriplePlanContext {
                                list_views: &block.list_views,
                                required_where_vars: augmented_rwv.as_deref(),
                                var_counts: &var_counts,
                                protected_vars: &protected_vars,
                                group_by,
                                where_dedup_safe,
                                planning,
                                stats: stats.as_deref(),
                            };
                            operator = Some(build_sequential_triple_chain(
                                apply_values(None, vec![seed]),
                                &triples,
                                &HashMap::new(),
                                &ctx,
                                values,
                            )?);
                            continue;
                        }
                    }

                    // Preserve property-join eligibility when a top-level VALUES precedes
                    // a pure star block. Wrapping VALUES first seeds the schema/operator and
                    // prevents `build_triple_operators()` from taking the property-join path.
                    //
                    // A VALUES binding the star's SUBJECT is the exception: it constrains
                    // every triple at once, so seeding it lets `build_scan_or_join()` pick a
                    // bound-driven lane — batched-subject-exists, MembershipJoin, or HashJoin
                    // — instead of draining the whole class or predicate extent and filtering
                    // afterwards. Every other VALUES still defers, including one binding only
                    // a leaf object var: seeding that costs the fusion for the whole star
                    // without constraining the driving scan.
                    //
                    // The split is per-VALUES because the hazard is. A block may legally hold
                    // both kinds, and seeding a disconnected VALUES alongside a subject-bound
                    // one would reintroduce the cartesian seed the deferral exists to prevent.
                    let (seed_values, deferred_values) = if operator.is_none()
                        && !block.values.is_empty()
                        && block.triples.len() >= 2
                        && is_property_join(&block.triples)
                    {
                        split_values_seeding_star(block.values, &block.triples)
                    } else {
                        (block.values, Vec::new())
                    };

                    // The deferred VALUES wrapper joins on its vars AFTER the triple
                    // operators run, so those vars must survive schema pruning even
                    // when the SELECT list doesn't mention them.
                    if let Some(rwv) = augmented_rwv.as_mut() {
                        for v in deferred_values.iter().flat_map(|vp| &vp.vars) {
                            if !rwv.contains(v) {
                                rwv.push(*v);
                            }
                        }
                    }
                    let augmented_ref = augmented_rwv.as_deref();

                    let ctx = TriplePlanContext {
                        list_views: &block.list_views,
                        required_where_vars: augmented_ref,
                        var_counts: &var_counts,
                        protected_vars: &protected_vars,
                        group_by,
                        where_dedup_safe,
                        planning,
                        stats: stats.as_deref(),
                    };
                    let mut built = build_triple_operators(
                        apply_values(operator.take(), seed_values),
                        &block.triples,
                        &HashMap::new(),
                        &ctx,
                    )?;
                    if !deferred_values.is_empty() {
                        built = apply_values(Some(built), deferred_values)
                            .expect("apply_values should preserve operator");
                    }
                    operator = Some(built);
                    continue;
                }

                let pending_binds = block.binds;
                let pending_filters = block.filters;

                // Push down range-safe filters into object bounds (when possible).
                let filters_for_pushdown: Vec<Expression> =
                    pending_filters.iter().map(|f| f.expr.clone()).collect();
                // A list-view triple's list triples bypass its scan, so a
                // FILTER on its object stays a FILTER rather than a bound.
                let list_view_objects: HashSet<VarId> = block
                    .triples
                    .iter()
                    .filter(|tp| block.list_views.view_for(tp).is_some())
                    .filter_map(|tp| tp.o.as_var())
                    .collect();
                let boundable: Vec<TriplePattern> = block
                    .triples
                    .iter()
                    .filter(|tp| {
                        tp.o.as_var()
                            .is_none_or(|v| !list_view_objects.contains(&v))
                    })
                    .cloned()
                    .collect();
                let (object_bounds, consumed_indices) =
                    extract_bounds_from_filters(&boundable, &filters_for_pushdown);
                let pushdown = FilterPushdown {
                    object_bounds,
                    consumed_indices,
                };

                // Prefer starting from a range-bounded triple *only when it is not
                // materially less selective than the current first triple*.
                //
                // `reorder_patterns(...)` runs before bounds extraction, so it cannot
                // account for FILTER-derived object bounds (e.g. `?year <= 1940`).
                // When such bounds exist, starting from the bounded triple can reduce
                // the join domain by orders of magnitude and prevent ORDER BY from
                // buffering a huge intermediate.
                //
                // However, naively forcing a bounded triple to the front can be
                // catastrophic when the bounded triple is still a broad predicate scan
                // and another triple is already highly selective (e.g. a bound-object
                // lookup that would bind the join domain first).
                let mut triples_for_exec: Vec<TriplePattern> = block.triples.clone();

                if !pushdown.object_bounds.is_empty() && triples_for_exec.len() >= 2 {
                    // Existing static-bounds nudge: promote bounded triple to the front only
                    // when it is not less selective than the current first triple.
                    let first_has_bounds = triples_for_exec[0]
                        .o
                        .as_var()
                        .is_some_and(|v| pushdown.object_bounds.contains_key(&v));

                    if !first_has_bounds {
                        let bound_vars: HashSet<VarId> = operator
                            .as_ref()
                            .map(|op| op.schema().iter().copied().collect())
                            .unwrap_or_default();
                        let stats_ref = stats.as_deref();
                        let first_est = crate::planner::estimate_triple_row_count(
                            &triples_for_exec[0],
                            &bound_vars,
                            stats_ref,
                        );

                        let mut best_idx: Option<usize> = None;
                        let mut best_est: f64 = f64::INFINITY;
                        for (idx, tp) in triples_for_exec.iter().enumerate().skip(1) {
                            let bounds = tp.o.as_var().and_then(|v| pushdown.object_bounds.get(&v));
                            let Some(bounds) = bounds else {
                                continue;
                            };
                            // An EQUALITY bound pins the object to one value, so
                            // the triple's effective cardinality is that value's
                            // rows — the same estimate a bound-object pattern
                            // gets — not the full property scan the bare triple
                            // estimate assumes. Without this, a handful of novelty
                            // rows on the bounded predicate nudge its scan
                            // estimate past the class anchor's and flip a point
                            // lookup (`WHERE n.id = $id`) into a full-class probe
                            // join. A range takes its tabled values' rows.
                            let est = crate::planner::estimate_bounded_triple_row_count(
                                tp,
                                bounds,
                                &bound_vars,
                                stats_ref,
                            );
                            if est < best_est {
                                best_est = est;
                                best_idx = Some(idx);
                            }
                        }

                        if let Some(i) = best_idx {
                            if best_est <= first_est {
                                triples_for_exec.swap(0, i);
                            }
                        }
                    }
                }

                // Ensure a concrete seed when only BIND/FILTER remain (no triples, no upstream).
                if block.triples.is_empty() && operator.is_none() {
                    operator = Some(Box::new(EmptyOperator::new()));
                }

                let has_upstream_seed = operator.is_some();
                let (property_join_plan, property_join_tail) = analyze_property_join_plan(
                    patterns,
                    end,
                    &triples_for_exec,
                    &pushdown.object_bounds,
                    has_upstream_seed,
                );
                let property_join_end = property_join_tail.end_index;
                let augmented_rwv = augmented_at(property_join_end);
                let augmented_ref = augmented_rwv.as_deref();

                if triples_for_exec.len() >= 2 {
                    tracing::debug!(
                        block_start = start,
                        triple_count = triples_for_exec.len(),
                        has_upstream_seed = property_join_plan.has_upstream_seed,
                        has_values = !block.values.is_empty(),
                        has_object_bounds = !pushdown.object_bounds.is_empty(),
                        has_bound_object_triples =
                            triples_for_exec.iter().any(TriplePattern::o_bound),
                        property_join_eligible = property_join_plan.analysis.eligible(),
                        property_join_enough_patterns = property_join_plan.analysis.enough_patterns,
                        property_join_subject_is_var = property_join_plan.analysis.subject_is_var,
                        property_join_same_subject = property_join_plan.analysis.same_subject,
                        property_join_predicates_bound =
                            property_join_plan.analysis.predicates_bound,
                        property_join_object_modes_supported =
                            property_join_plan.analysis.object_modes_supported,
                        property_join_object_vars_distinct =
                            property_join_plan.analysis.object_vars_distinct,
                        property_join_has_bound_objects =
                            property_join_plan.analysis.has_bound_objects,
                        property_join_predicates_distinct =
                            property_join_plan.analysis.predicates_distinct,
                        property_join_width_score = property_join_plan.width_score,
                        property_join_optional_bonus = property_join_plan.optional_bonus,
                        property_join_meets_width_threshold =
                            property_join_plan.meets_width_threshold,
                        property_join_has_selective_anchor =
                            property_join_plan.has_selective_anchor,
                        property_join_optional_triples = property_join_plan.tail_optional_triples,
                        property_join_tail_filters = property_join_plan.tail_filters,
                        property_join_tail_binds = property_join_plan.tail_binds,
                        chosen_strategy = if property_join_plan.can_property_join {
                            "property_join"
                        } else {
                            "sequential_join"
                        },
                        "planned inner join block"
                    );
                }

                if property_join_plan.can_property_join && block.list_views.is_empty() {
                    i = property_join_end;
                    let mut property_join_binds = pending_binds;
                    property_join_binds.extend(property_join_tail.binds);
                    let mut property_join_filters = pending_filters;
                    property_join_filters.extend(property_join_tail.filters);
                    operator = build_property_join_block(
                        &triples_for_exec,
                        &property_join_tail.optional_triples,
                        block.values,
                        property_join_binds,
                        property_join_filters,
                        &pushdown,
                        augmented_ref,
                        &var_counts,
                        &protected_vars,
                        where_dedup_safe,
                        planning,
                    )?;
                } else {
                    let ctx = TriplePlanContext {
                        list_views: &block.list_views,
                        required_where_vars: augmented_ref,
                        var_counts: &var_counts,
                        protected_vars: &protected_vars,
                        group_by,
                        where_dedup_safe,
                        planning,
                        stats: stats.as_deref(),
                    };
                    operator = build_sequential_join_block(
                        operator,
                        &guaranteed,
                        &triples_for_exec,
                        block.values,
                        pending_binds,
                        pending_filters,
                        &pushdown,
                        &ctx,
                    )?;
                }
            }

            Pattern::Filter(expr) => {
                // Wrap current operator with filter; FILTER EXISTS subplans
                // inherit the captured planning context.
                let child = require_child(operator, "Filter pattern")?;
                operator = Some(Box::new(FilterOperator::new_with_planning(
                    child,
                    expr.clone(),
                    *planning,
                )));
                i += 1;
            }

            Pattern::Optional(_inner_patterns) => {
                // OPTIONAL with conjunctive semantics: all inner patterns must match together
                // (SPARQL 1.1 §8.1 LeftJoin).
                //
                // Two paths:
                // 1. Fast path: single triple pattern uses PatternOptionalBuilder (direct scan)
                // 2. General path: multi-pattern uses PlanTreeOptionalBuilder (full operator tree)
                let child = require_child(operator, "OPTIONAL pattern")?;

                let augmented_rwv = augmented_at(i + 1);
                let augmented_ref = augmented_rwv.as_deref();

                if let Pattern::Optional(inner_patterns) = &patterns[i] {
                    // A row goal is the required block's: the inner side must
                    // still produce every match for the rows it is given.
                    let inner_planning = planning.with_row_goal(None);
                    // Optimization: OPTIONAL { ... binds ?v ... } FILTER(!bound(?v))
                    // behaves like NOT EXISTS { ... } when every solution of the inner
                    // block binds ?v. One that a nested OPTIONAL or a single UNION
                    // branch binds can be unbound on a match, which the filter keeps.
                    // The variables shared with the outer rows have to be bound in
                    // every solution too, as the semijoin compares all of them.
                    // Dispatch through the shared strategy helper so it picks
                    // SemijoinOperator (build-once + hash probe) when the inner shares
                    // produced key vars with the outer schema — the per-row
                    // ExistsOperator path is reserved for uncorrelated / outer-only-
                    // consumed cases the helper detects.
                    if let Some(Pattern::Filter(next_filter)) = patterns.get(i + 1) {
                        if let Some(v) = filter_not_bound_var(next_filter) {
                            let v_bound_in_outer = child.schema().contains(&v);
                            let v_appears_later = pattern_list_contains_var(&patterns[i + 2..], v);
                            let certain: HashSet<VarId> = inner_patterns
                                .iter()
                                .flat_map(|p| must_bind_vars(p, BindTargets::MayBeUnbound))
                                .collect();
                            let shared_are_certain = inner_patterns
                                .iter()
                                .flat_map(Pattern::produced_vars)
                                .all(|v| certain.contains(&v) || !child.schema().contains(&v));
                            if !v_bound_in_outer
                                && !v_appears_later
                                && certain.contains(&v)
                                && shared_are_certain
                            {
                                operator = Some(build_exists_strategy(
                                    child,
                                    &patterns[..i],
                                    inner_patterns,
                                    true,
                                    stats.clone(),
                                    inner_planning,
                                ));
                                i += 2;
                                continue;
                            }
                        }
                    }

                    if let Some(block) = crate::lookup::single_block(inner_patterns, child.schema())
                    {
                        operator = Some(Box::new(crate::r2rml::LookupOperator::new(
                            child,
                            block,
                            true,
                            inner_planning,
                            augmented_ref,
                        )));
                        i += 1;
                        continue;
                    }

                    // A block a SQL-backed source could run as one statement
                    // per outer batch; decides at open, falls back to the
                    // general path below.
                    if let Some(block) =
                        crate::r2rml::sql_lane::optional_block(inner_patterns, child.schema())
                    {
                        operator = Some(Box::new(crate::r2rml::SqlOptionalOperator::new(
                            child,
                            block,
                            inner_patterns.clone(),
                            stats.clone(),
                            inner_planning,
                            augmented_ref,
                        )));
                        i += 1;
                        continue;
                    }

                    let required_schema = Arc::from(child.schema().to_vec().into_boxed_slice());

                    let (grouped_optional_triples, grouped_end) =
                        collect_grouped_single_triple_optionals(patterns, i, &required_schema);
                    if grouped_optional_triples.len() >= 2 {
                        let builder = GroupedPatternOptionalBuilder::new(
                            required_schema.clone(),
                            grouped_optional_triples,
                            inner_planning,
                        )?;
                        operator = Some(Box::new(
                            OptionalOperator::with_builder(
                                child,
                                required_schema,
                                Box::new(builder),
                            )
                            .with_out_schema(augmented_ref),
                        ));
                        i = grouped_end;
                        continue;
                    }

                    // Fast path: single triple pattern. Its scan has a column per
                    // position, so one that names a variable twice (`?x ex:p ?x`)
                    // takes the general path, which checks that the two agree.
                    if let [Pattern::Triple(inner_triple)] = inner_patterns.as_slice() {
                        if !names_a_var_twice(inner_triple) {
                            operator = Some(Box::new(
                                OptionalOperator::new(
                                    child,
                                    required_schema,
                                    inner_triple.clone(),
                                    inner_planning,
                                )
                                .with_out_schema(augmented_ref),
                            ));
                            i += 1;
                            continue;
                        }
                    }

                    // General path: use PlanTreeOptionalBuilder for multi-pattern or
                    // non-triple single patterns (VALUES, BIND, subquery, etc.)
                    let builder = PlanTreeOptionalBuilder::new(
                        required_schema.clone(),
                        inner_patterns.clone(),
                        stats.clone(),
                        inner_planning,
                    );
                    operator = Some(Box::new(
                        OptionalOperator::with_builder(child, required_schema, Box::new(builder))
                            .with_out_schema(augmented_ref),
                    ));
                    i += 1;
                    continue;
                }

                unreachable!("match arm ensures Pattern::Optional")
            }

            Pattern::Union(branches) => {
                let child = require_child(operator, "UNION pattern")?;
                if branches.is_empty() {
                    return Err(QueryError::InvalidQuery(
                        "UNION requires at least one branch".to_string(),
                    ));
                }

                let augmented_rwv = augmented_at(i + 1);
                let augmented_ref = augmented_rwv.as_deref();

                // Correlated UNION: execute each branch per input row (seeded from child).
                operator = Some(Box::new(
                    UnionOperator::new(child, branches.clone(), stats.clone(), *planning)
                        .with_out_schema(augmented_ref),
                ));
                i += 1;
            }

            Pattern::Minus(inner_patterns) => {
                // MINUS - anti-join semantics (set difference)
                let child = require_child(operator, "MINUS pattern")?;
                operator = Some(Box::new(MinusOperator::new(
                    child,
                    inner_patterns.clone(),
                    stats.clone(),
                    *planning,
                )));
                i += 1;
            }

            Pattern::Exists(inner_patterns) | Pattern::NotExists(inner_patterns) => {
                let child = require_child(operator, "EXISTS pattern")?;
                let negated = matches!(&patterns[i], Pattern::NotExists(_));
                operator = Some(build_exists(
                    child,
                    &patterns[..i],
                    inner_patterns,
                    negated,
                    stats.clone(),
                    *planning,
                ));
                i += 1;
            }

            Pattern::TermComponents(tc) => {
                operator = Some(Box::new(
                    crate::term_components::TermComponentsOperator::new(
                        get_or_empty_seed(operator.take()),
                        tc.clone(),
                    ),
                ));
                i += 1;
            }

            Pattern::PropertyPath(pp) => {
                // Property path - transitive graph traversal
                // Pass existing operator as child for correlation
                let augmented_rwv = augmented_at(i + 1);
                let augmented_ref = augmented_rwv.as_deref();

                operator = Some(Box::new(
                    PropertyPathOperator::new(
                        operator,
                        pp.clone(),
                        crate::property_path::path_max_visited(),
                    )
                    .with_out_schema(augmented_ref),
                ));
                i += 1;
            }

            Pattern::ShortestPath(sp) => {
                // Anchored shortest-path search. Endpoints come from a preceding
                // pattern; seed an empty child if this somehow lands at pos 0
                // (constant endpoints) so the operator always has an input row.
                let child = get_or_empty_seed(operator.take());
                let augmented_rwv = augmented_at(i + 1);
                let augmented_ref = augmented_rwv.as_deref();

                operator = Some(Box::new(
                    crate::shortest_path::ShortestPathOperator::with_defaults(child, sp.clone())
                        .with_out_schema(augmented_ref),
                ));
                i += 1;
            }

            Pattern::Unwind { var, list } => {
                // UNWIND a runtime list expression — fan each input row out over
                // the list elements. Correlated: the list expr reads bound vars
                // from the child (seed an empty row if at position 0).
                let child = get_or_empty_seed(operator.take());
                let augmented_rwv = augmented_at(i + 1);
                let augmented_ref = augmented_rwv.as_deref();

                operator = Some(Box::new(
                    crate::unwind::UnwindOperator::new(child, *var, list.clone())
                        .with_planning(*planning)
                        .with_out_schema(augmented_ref),
                ));
                i += 1;
            }

            Pattern::Subquery(sq) => {
                // Subquery - execute nested query and merge results
                let child = require_child(operator, "SUBQUERY pattern")?;
                let augmented_rwv = augmented_at(i + 1);
                let augmented_ref = augmented_rwv.as_deref();

                operator = Some(Box::new(
                    SubqueryOperator::new(child, sq.clone(), stats.clone(), *planning)
                        .with_out_schema(augmented_ref),
                ));
                i += 1;
            }

            Pattern::IndexSearch(isp) => {
                // BM25 full-text search against a graph source
                // If no child operator, use EmptyOperator as seed (allows IndexSearch at position 0)
                let child = get_or_empty_seed(operator.take());
                let augmented_rwv = augmented_at(i + 1);
                let augmented_ref = augmented_rwv.as_deref();

                operator = Some(Box::new(
                    Bm25SearchOperator::new(child, isp.clone()).with_out_schema(augmented_ref),
                ));
                i += 1;
            }

            Pattern::VectorSearch(vsp) => {
                // Vector similarity search against a vector graph source
                // If no child operator, use EmptyOperator as seed (allows VectorSearch at position 0)
                let child = get_or_empty_seed(operator.take());
                let augmented_rwv = augmented_at(i + 1);
                let augmented_ref = augmented_rwv.as_deref();

                operator = Some(Box::new(
                    crate::vector::VectorSearchOperator::new(child, vsp.clone())
                        .with_out_schema(augmented_ref),
                ));
                i += 1;
            }

            Pattern::R2rml(r2rml_pattern) => {
                // R2RML scan against an Iceberg graph source
                let child = require_child(operator, "R2RML pattern")?;
                operator = Some(Box::new(
                    crate::r2rml::R2rmlScanOperator::new(child, r2rml_pattern.clone())
                        .with_scan_order(planning.scan_order),
                ));
                i += 1;
            }

            Pattern::GeoSearch(gsp) => {
                // Geographic proximity search against binary index
                let child = get_or_empty_seed(operator.take());
                let augmented_rwv = augmented_at(i + 1);
                let augmented_ref = augmented_rwv.as_deref();

                operator = Some(Box::new(
                    crate::geo_search::GeoSearchOperator::new(child, gsp.clone())
                        .with_out_schema(augmented_ref),
                ));
                i += 1;
            }

            #[cfg(not(target_arch = "wasm32"))]
            Pattern::S2Search(s2p) => {
                // S2 spatial search against spatial index sidecar
                let child = get_or_empty_seed(operator.take());
                let augmented_rwv = augmented_at(i + 1);
                let augmented_ref = augmented_rwv.as_deref();

                operator = Some(Box::new(
                    crate::s2_search::S2SearchOperator::new(child, s2p.clone())
                        .with_out_schema(augmented_ref),
                ));
                i += 1;
            }
            // Spatial search is unsupported on wasm32 (s2 stack is native-only).
            #[cfg(target_arch = "wasm32")]
            Pattern::S2Search(_) => {
                return Err(crate::error::QueryError::UnsupportedFeature(
                    "spatial (S2) search is unsupported on wasm32".into(),
                ));
            }

            Pattern::Graph {
                name,
                patterns: inner_patterns,
            } => {
                // GRAPH pattern - scope inner patterns to a named graph
                let child = require_child(operator, "GRAPH pattern")?;
                operator = Some(match name {
                    crate::ir::GraphName::Iri(iri)
                        if crate::r2rml::sql_lane::admits(name, inner_patterns) =>
                    {
                        // A block a SQL-backed source could run as one
                        // statement; decides at open, falls back to GRAPH.
                        Box::new(crate::r2rml::SqlBlockOperator::new(
                            child,
                            Arc::clone(iri),
                            inner_patterns.clone(),
                            *planning,
                        ))
                    }
                    _ => Box::new(crate::quad_block::QuadBlockOperator::new(
                        child,
                        name.clone(),
                        inner_patterns.clone(),
                        *planning,
                    )),
                });
                i += 1;
            }

            Pattern::Lookup(block) => {
                let child = get_or_empty_seed(operator.take());
                operator = Some(Box::new(crate::r2rml::LookupOperator::new(
                    child,
                    block.clone(),
                    false,
                    *planning,
                    None,
                )));
                i += 1;
            }

            Pattern::DefaultGraphSource {
                patterns: inner_patterns,
            } => {
                // Internal — synthesized by the edge-annotation expansion to
                // correlate an annotated edge's chain with a single
                // default-graph source under a default-graph union.
                let child = require_child(operator, "DEFAULT-GRAPH-SOURCE pattern")?;
                operator = Some(Box::new(
                    crate::default_graph_source::DefaultGraphSourceOperator::new(
                        child,
                        inner_patterns.clone(),
                        *planning,
                        stats.clone(),
                    ),
                ));
                i += 1;
            }

            Pattern::Service(service_pattern) => {
                // SERVICE pattern - execute patterns against another ledger
                let child = require_child(operator, "SERVICE pattern")?;
                operator = Some(Box::new(crate::service::ServiceOperator::new(
                    child,
                    service_pattern.clone(),
                    *planning,
                )));
                i += 1;
            }

            // Edge-annotation patterns are flattened by
            // `expand_edge_annotation_patterns` at the top of
            // `build_where_operators_seeded_with_needed`, so this
            // dispatch arm is unreachable from any standard entry
            // point. Keep the guard for safety in case a future
            // caller bypasses the expansion pass.
            Pattern::EdgeAnnotation { .. } => {
                return Err(QueryError::Internal(
                    "edge-annotation pattern reached the operator dispatch \
                     without being flattened by expand_edge_annotation_patterns"
                        .to_string(),
                ));
            }
        }
    }

    operator.ok_or_else(|| QueryError::InvalidQuery("No patterns produced an operator".to_string()))
}

/// Create a first-pattern scan operator.
///
/// Wraps the scan in a [`DatasetOperator`] so that multi-graph fanout and
/// provenance stamping are handled transparently. In single-graph mode the
/// `DatasetOperator` passes through to the inner scan with negligible overhead.
fn make_first_scan(
    tp: &TriplePattern,
    object_bounds: &HashMap<VarId, ObjectBounds>,
    inline_ops: Vec<InlineOperator>,
    emit: EmitMask,
    group_by: &[VarId],
    planning: &PlanningContext,
    hide_list_members: bool,
) -> BoxedOperator {
    let obj_bounds = tp.o.as_var().and_then(|v| object_bounds.get(&v).cloned());
    let index_hint = scan_index_hint_for_triple(tp, group_by, &inline_ops);
    // The first-pattern scan is the only one that carries a pruned emit mask
    // (joins/probes always emit `ALL`). Over a `>= 2`-member default union the
    // `DatasetOperator` deduplicates on the emitted row, so a pruned variable
    // column would collapse two *distinct* triples into one. Force full triple
    // identity here so the dedup keys on `(s, p, o)`.
    let emit = if planning.multi_default_graph {
        EmitMask::ALL
    } else {
        emit
    };
    let scan = if hide_list_members {
        crate::dataset_operator::DatasetOperator::scan_hiding_list_members
    } else {
        crate::dataset_operator::DatasetOperator::scan
    };
    Box::new(scan(
        tp.clone(),
        obj_bounds,
        inline_ops,
        emit,
        index_hint,
        planning.mode(),
    ))
}

/// Build a single scan or join operator for a triple pattern
///
/// This is the extracted helper that eliminates the duplication between
/// `build_where_operators_seeded` (incremental path) and `build_triple_operators`.
///
/// - If `left` is None, creates a `DatasetOperator` scan for the first pattern with inline operators
/// - If `left` is Some, creates a NestedLoopJoinOperator joining to the existing operator
/// - Applies object bounds from filters when available
///
/// The `inline_ops` are evaluated inline on the operator: baked into the scan
/// for the first pattern, or evaluated per combined row in `NestedLoopJoinOperator` for joins.
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_scan_or_join(
    left: Option<BoxedOperator>,
    tp: &TriplePattern,
    object_bounds: &HashMap<VarId, ObjectBounds>,
    inline_ops: Vec<InlineOperator>,
    downstream_vars: Option<&[VarId]>,
    emit: EmitMask,
    group_by: &[VarId],
    planning: &PlanningContext,
    hash_planner: &HashJoinPlanner,
) -> BoxedOperator {
    build_scan_or_join_with(
        left,
        tp,
        object_bounds,
        inline_ops,
        downstream_vars,
        emit,
        group_by,
        planning,
        hash_planner,
        false,
    )
}

/// A list-view triple's scan or join (see [`crate::list_view`]): the operator
/// [`build_scan_or_join`] picks, over the stored triples that are not list
/// members, followed by the list triples matching the pattern. A tee under the
/// join holds the input rows that may meet one.
#[allow(clippy::too_many_arguments)]
fn build_list_view_triple(
    left: Option<BoxedOperator>,
    tp: &TriplePattern,
    view: &Arc<crate::list_view::ListView>,
    object_bounds: &HashMap<VarId, ObjectBounds>,
    downstream_vars: Option<&[VarId]>,
    emit: EmitMask,
    group_by: &[VarId],
    planning: &PlanningContext,
    hash_planner: &HashJoinPlanner,
) -> BoxedOperator {
    use crate::list_view::{HeldRows, ListAugmentOperator, ListTeeOperator};
    let (left, held) = match left {
        Some(left) => {
            let held = HeldRows::default();
            let tee: BoxedOperator = Box::new(ListTeeOperator::new(
                left,
                tp.clone(),
                Arc::clone(view),
                held.clone(),
            ));
            (Some(tee), Some(held))
        }
        None => (None, None),
    };
    let join = build_scan_or_join_with(
        left,
        tp,
        object_bounds,
        Vec::new(),
        downstream_vars,
        emit,
        group_by,
        planning,
        hash_planner,
        true,
    );
    Box::new(ListAugmentOperator::new(
        join,
        tp.clone(),
        Arc::clone(view),
        held,
    ))
}

#[allow(clippy::too_many_arguments)]
fn build_scan_or_join_with(
    left: Option<BoxedOperator>,
    tp: &TriplePattern,
    object_bounds: &HashMap<VarId, ObjectBounds>,
    inline_ops: Vec<InlineOperator>,
    downstream_vars: Option<&[VarId]>,
    emit: EmitMask,
    group_by: &[VarId],
    planning: &PlanningContext,
    hash_planner: &HashJoinPlanner,
    hide_list_members: bool,
) -> BoxedOperator {
    match left {
        None => make_first_scan(
            tp,
            object_bounds,
            inline_ops,
            emit,
            group_by,
            planning,
            hide_list_members,
        ),
        Some(left) => {
            // Subsequent patterns: use NestedLoopJoinOperator with optional bounds pushdown
            let left_schema: Arc<[VarId]> = Arc::from(left.schema().to_vec().into_boxed_slice());

            // Extract object bounds if available for this pattern's object variable
            let bounds = tp.o.as_var().and_then(|v| object_bounds.get(&v).cloned());

            // A right triple that binds nothing new is a pure existence
            // filter (each ground row matches at most once in current-state
            // mode). The nested-loop join re-opens a scan per driving row —
            // ~ms each, ~30 s for a 21k-row `?o rdf:type :Class` membership
            // check. Evaluate it as a build-once hash membership probe when
            // the build side is bounded AND the driving side is large enough
            // to amortize it; rows that do not fully ground the pattern keep
            // exact join semantics via a per-row fallback.
            if bounds.is_none() && inline_ops.is_empty() && !hide_list_members {
                // The planner's running chain estimate — the same number the
                // hash-join gate below is costed against and EXPLAIN reports as
                // `driving-est` — with the operator's own estimate as the
                // fallback for ledgers without statistics.
                //
                // Consulting the operator first instead meant the gate rarely
                // saw the planner at all: `NestedLoopJoinOperator` reports
                // `left × 10` per hop, so once a VALUES or subquery seeds a
                // chain, every later probe was weighed against a compounding
                // heuristic rather than the statistics. Producers are not lost
                // by preferring `step_est` — `with_left_estimate` folds their
                // estimate into it. Scans and nested loops over scans report
                // `None`, and reading that as "large" built a whole-predicate
                // hash set for ~20 driving rows (BSBM Q10).
                let driving_rows = hash_planner
                    .step_est()
                    .map(|e| e.round().max(1.0) as usize)
                    .or_else(|| left.estimated_rows());
                if let Some(key_vars) =
                    membership_join_key_vars(&left_schema, tp, planning, hash_planner, driving_rows)
                {
                    // The lane honors the differential kill switch
                    // (`FLUREE_DISABLE_QUERY_FAST_PATHS`) like the other
                    // fast paths, so a harness can compare it against the
                    // generic nested-loop join. Checked here rather than in
                    // `membership_join_key_vars` so the eligibility predicate
                    // stays pure and the stamp fires only on shapes the lane
                    // would actually have taken.
                    if super::fast_paths_disabled() {
                        crate::fast_path_outcome::stamp_fast_path(
                            crate::membership_join::MEMBERSHIP_JOIN_SITE,
                            crate::fast_path_outcome::FastPathOutcome::Fallback(
                                crate::fast_path_outcome::FastPathFallback::KillSwitch,
                            ),
                        );
                    } else {
                        return Box::new(crate::membership_join::MembershipJoinOperator::new(
                            left,
                            tp.clone(),
                            key_vars,
                            *planning,
                        ));
                    }
                }
            }

            // For object→subject "path" joins, build a hash table from the small
            // (left/driving) side and probe a single contiguous scan of the large
            // predicate, instead of one probe per driving object. The planner owns
            // the shape + cost decision; we compute the annotated decision once, apply
            // `chosen`, and stash it on the chosen operator so EXPLAIN can report why.
            let decision = hash_planner.explain_object_hash_join(
                &left_schema,
                tp,
                bounds.is_some(),
                inline_ops.is_empty(),
            );

            if let Some(d) = decision {
                if d.chosen {
                    let index_hint = scan_index_hint_for_triple(tp, group_by, &[]);
                    let scan = if hide_list_members {
                        crate::dataset_operator::DatasetOperator::scan_hiding_list_members
                    } else {
                        crate::dataset_operator::DatasetOperator::scan
                    };
                    let probe: BoxedOperator = Box::new(scan(
                        tp.clone(),
                        None,
                        Vec::new(),
                        EmitMask::ALL,
                        index_hint,
                        planning.mode(),
                    ));
                    return Box::new(
                        crate::hash_join::HashJoinOperator::new(
                            left,
                            probe,
                            d.join_var
                                .expect("a chosen object→subject hash join has a join var"),
                            downstream_vars,
                            tp.clone(),
                            bounds.clone(),
                            planning.mode(),
                        )
                        .with_hash_join_decision(d),
                    );
                }
            }

            let mut join = NestedLoopJoinOperator::new(
                left,
                left_schema,
                tp.clone(),
                bounds,
                inline_ops,
                EmitMask::ALL,
                planning.mode(),
            )
            .with_out_schema(downstream_vars)
            // A shape-eligible-but-rejected hash join attaches its reason; a
            // non-candidate (subject chain, bounds, etc.) attaches nothing.
            .with_hash_join_decision(decision);
            if hide_list_members {
                join = join.hiding_list_members();
            }
            if let Some(goal) = planning.row_goal {
                // This only sizes probe windows; it never truncates input.
                join.set_row_budget(goal);
            }
            Box::new(join)
        }
    }
}

/// Max estimated build-side rows for the membership-join hash lane: the
/// one-time drain of the right triple (a single predicate slice / class
/// extension) must stay bounded — beyond this the per-row nested loop is
/// kept, since a huge build would cost more than the reopens it saves.
const MEMBERSHIP_JOIN_MAX_BUILD: f64 = 250_000.0;

/// Min estimated driving rows for the membership-join hash lane. Below this
/// the nested loop's per-row probes are cheaper than one drain of the whole
/// build side: three driving rows are three seeded probes, where the lane
/// would drain up to [`MEMBERSHIP_JOIN_MAX_BUILD`] rows to answer them.
/// Mirrors `HASH_ANNOTATION_MIN_DRIVING_ROWS` in
/// [`crate::default_graph_source`], including its treatment of an unknown
/// estimate as large — an unbounded driving stream is exactly what the
/// build-once drain protects against.
const MEMBERSHIP_JOIN_MIN_DRIVING: usize = 256;

/// Recognize the membership-join shape for `build_scan_or_join`: every
/// variable of `tp` (≥ 1) already appears in the left schema, the query is
/// current-state (in history mode a ground triple matches once per
/// `(t, op)` version, so keep/drop is not join-equivalent), the driving side
/// is at least [`MEMBERSHIP_JOIN_MIN_DRIVING`] rows (or unknown), and stats
/// bound the standalone build within [`MEMBERSHIP_JOIN_MAX_BUILD`].
/// Returns the key vars in left-schema order (load-bearing for column
/// lookup at open), or `None` to keep the nested-loop join.
fn membership_join_key_vars(
    left_schema: &[VarId],
    tp: &TriplePattern,
    planning: &PlanningContext,
    hash_planner: &HashJoinPlanner,
    driving_rows: Option<usize>,
) -> Option<Vec<VarId>> {
    if planning.is_history() {
        return None;
    }
    // A small driving side is cheaper on the nested loop's per-row probes
    // than on a one-shot drain of the whole build side. `{ ?a :knows ?b .
    // ?b :knows ?a }` with a selective first triple is the canonical case:
    // a handful of rows must not drain the entire `:knows` extension.
    if driving_rows.is_some_and(|n| n < MEMBERSHIP_JOIN_MIN_DRIVING) {
        return None;
    }
    // `(?s bound-from-left, const p, const o)` is the nested-loop join's own
    // batched-EXISTS shape (`is_batched_subject_exists_eligible`): it probes
    // PSOT for the driving subjects only — O(driving locality) — where this
    // lane would drain the whole class/predicate extension. Leave that
    // subset to the NLJ; membership handles the shapes it can't (a
    // bound-VAR object or predicate).
    if tp.s.as_var().is_some_and(|v| left_schema.contains(&v))
        && tp.p.is_sid()
        && !matches!(&tp.o, Term::Var(_))
        && tp.dtc.is_none()
    {
        return None;
    }
    let mut tp_vars: Vec<VarId> = Vec::new();
    for v in [tp.s.as_var(), tp.p.as_var(), tp.o.as_var()]
        .into_iter()
        .flatten()
    {
        if !left_schema.contains(&v) {
            return None;
        }
        if !tp_vars.contains(&v) {
            tp_vars.push(v);
        }
    }
    if tp_vars.is_empty() {
        return None;
    }
    let stats = hash_planner.stats()?;
    let inner_est = crate::planner::estimate_triple_row_count(tp, &HashSet::new(), Some(stats));
    (inner_est <= MEMBERSHIP_JOIN_MAX_BUILD).then(|| {
        left_schema
            .iter()
            .copied()
            .filter(|v| tp_vars.contains(v))
            .collect()
    })
}

#[inline]
fn emit_mask_for_triple(
    tp: &TriplePattern,
    var_counts: &HashMap<VarId, usize>,
    protected_vars: &HashSet<VarId>,
) -> EmitMask {
    let emit_var = |v: VarId| {
        let count = var_counts.get(&v).copied().unwrap_or(0);
        count > 1 || protected_vars.contains(&v)
    };

    let emit_s = match &tp.s {
        Ref::Var(v) => emit_var(*v),
        _ => true,
    };
    let emit_p = match &tp.p {
        Ref::Var(v) => emit_var(*v),
        _ => true,
    };
    let emit_o = match &tp.o {
        Term::Var(v) => emit_var(*v),
        _ => true,
    };

    EmitMask {
        s: emit_s,
        p: emit_p,
        o: emit_o,
    }
}

#[inline]
fn scan_index_hint_for_triple(
    tp: &TriplePattern,
    group_by: &[VarId],
    inline_ops: &[InlineOperator],
) -> Option<IndexType> {
    if let Some(hint) = crate::binary_scan::preferred_index_hint_for_prefix_filters(tp, inline_ops)
    {
        return Some(hint);
    }
    if group_by.len() != 1 {
        return None;
    }
    let gb = group_by[0];

    // Hint only on patterns of the form: ?s <p> ?o (fixed predicate, both s/o vars).
    // This preserves semantics while allowing a physical order aligned with GROUP BY.
    if !tp.p_bound() {
        return None;
    }
    let Ref::Var(sv) = tp.s else {
        return None;
    };
    let Term::Var(ov) = tp.o else {
        return None;
    };

    if gb == ov {
        Some(IndexType::Post)
    } else if gb == sv {
        Some(IndexType::Psot)
    } else {
        None
    }
}

fn build_sequential_triple_chain(
    existing: Option<BoxedOperator>,
    triples: &[TriplePattern],
    object_bounds: &HashMap<VarId, ObjectBounds>,
    ctx: &TriplePlanContext<'_>,
    mut pending_values: Vec<ValuesPattern>,
) -> Result<BoxedOperator> {
    let mut operator = existing;
    let rwv_set: Option<HashSet<VarId>> =
        ctx.required_where_vars.map(|v| v.iter().copied().collect());

    // Drives the hash-join cost model; snapshots cardinality against `seen_vars`
    // (the chain bound so far) before each pattern — see build_sequential_join_block.
    // Both seed from the incoming LEFT operator: `seen_vars` from its bound schema
    // (so the first probe is correctly costed as object-bound, not a full scan)
    // and the driving estimate from its row estimate (e.g. a `WITH DISTINCT
    // friend` subquery's ~producer size) — otherwise the first probe is weighed
    // against 1 and a large object predicate falsely trips scan-ratio-too-high.
    let mut seen_vars: HashSet<VarId> = bound_vars_from_operator(&operator);
    let mut hash_planner = ctx.hash_planner(&operator);
    let mut dead_before_step = 0usize;
    for (k, pattern) in triples.iter().enumerate() {
        hash_planner.before_step(pattern, &seen_vars);
        seen_vars.extend(pattern.produced_vars());
        let live_vars = rwv_set.as_ref().map(|base| {
            let unplaced = Unplaced {
                triples: triples[k + 1..].iter().collect(),
                values: &pending_values,
                binds: &[],
                filters: &[],
            };
            let mut live: HashSet<VarId> = base.clone();
            live.extend(unplaced.read_vars());
            live.into_iter().collect::<Vec<VarId>>()
        });

        let emit = emit_mask_for_triple(pattern, ctx.var_counts, ctx.protected_vars);
        operator = Some(match ctx.list_views.view_for(pattern) {
            Some(view) => build_list_view_triple(
                operator,
                pattern,
                view,
                object_bounds,
                live_vars.as_deref(),
                emit,
                ctx.group_by,
                ctx.planning,
                &hash_planner,
            ),
            None => build_scan_or_join(
                operator,
                pattern,
                object_bounds,
                Vec::new(),
                live_vars.as_deref(),
                emit,
                ctx.group_by,
                ctx.planning,
                &hash_planner,
            ),
        });
        if let (Some(op), Some(estimate)) = (operator.as_mut(), hash_planner.step_estimate()) {
            op.set_step_estimate(estimate);
        }

        // Retain the real VALUES join, including duplicates and wildcard cells.
        // Only move it past required triples, once ALL its variables are bound;
        // disconnected/correlated-column tables remain deferred to the end.
        if !pending_values.is_empty() {
            let (ready, pending) = pending_values
                .into_iter()
                .partition(|vp| vp.vars.iter().all(|v| seen_vars.contains(v)));
            operator = apply_values(operator, ready);
            pending_values = pending;
        }

        // Early dedup (sound because downstream is multiplicity-insensitive —
        // see `where_dedup_safe`) where this step trimmed a variable that was
        // still live before it — see `early_dedup_needed`.
        if ctx.where_dedup_safe {
            if let Some(live) = live_vars.as_ref() {
                let live_set: HashSet<VarId> = live.iter().copied().collect();
                let dead = seen_vars
                    .iter()
                    .copied()
                    .filter(|v| !live_set.contains(v))
                    .count();
                if early_dedup_needed(dead_before_step, dead, ctx.planning) {
                    if let Some(op) = operator.take() {
                        operator = Some(Box::new(DistinctOperator::new(op)));
                    }
                }
                dead_before_step = dead_before_step.max(dead);
            }
        }
    }

    Ok(apply_values(operator, pending_values).unwrap())
}

/// Whether a join step that leaves `dead_after` variables trimmed (`dead_before`
/// of them by earlier steps) needs a `DistinctOperator` behind it.
///
/// Dead variables only accumulate, so `dead_after > dead_before` means this
/// step dropped a variable that still distinguished rows — the only way a
/// current-state step can introduce duplicates, since a step that keeps every
/// variable it produces extends distinct input rows to distinct output rows
/// (each fact is unique in the index). Re-deduplicating behind every later
/// step re-hashed the whole intermediate for nothing (BSBM Q5's `rdfs:label`
/// probe over its already-deduplicated candidates).
///
/// History mode keeps the cumulative rule: a ground step there can match once
/// per `(t, op)` version, which `Binding` equality ignores.
fn early_dedup_needed(dead_before: usize, dead_after: usize, planning: &PlanningContext) -> bool {
    if planning.is_history() {
        dead_after > 0
    } else {
        dead_after > dead_before
    }
}

/// A later `?s <p> ?v . FILTER(range on ?v)` pair folded into a
/// [`RangeSemiJoinOperator`] behind the step that binds `?s`.
struct RangeSemiJoinFold {
    triple_idx: usize,
    filter_original_idx: usize,
    subject_var: VarId,
    condition: RangeSemiJoinCondition,
}

/// Below this many estimated driving rows the per-row probes stay cheaper
/// than one walk of the predicate's range (as `MEMBERSHIP_JOIN_MIN_DRIVING`).
const RANGE_SEMIJOIN_MIN_DRIVING: f64 = 256.0;

/// Find the probes after step `k` that can be answered as a range semi-join
/// behind it: `?s <p> ?v` where `?s` is bound by this step, `?v` is new and
/// used by exactly one pending FILTER that is a range over `?v` with bounds
/// computable from variables bound after this step, and nothing else reads
/// `?v` (so the semi-join's keep/drop equals probe+filter+early-dedup under
/// `where_dedup_safe`). Every fold shares one subject variable.
#[allow(clippy::too_many_arguments)]
fn collect_range_semijoin_folds(
    step_tp: &TriplePattern,
    k: usize,
    triples: &[TriplePattern],
    folded: &[bool],
    bound_before: &HashSet<VarId>,
    after: &Settled,
    base_vars: &HashSet<VarId>,
    pending_binds: &[BindPattern],
    pending_filters: &[FilterPattern],
    pushdown_consumed: &[usize],
    pushdown_bounds: &HashMap<VarId, ObjectBounds>,
    ctx: &TriplePlanContext<'_>,
    driving_est: Option<f64>,
) -> Vec<RangeSemiJoinFold> {
    if !ctx.where_dedup_safe || ctx.planning.is_history() {
        return Vec::new();
    }
    if super::fast_paths_disabled() {
        crate::fast_path_outcome::stamp_fast_path(
            crate::range_semijoin::RANGE_SEMIJOIN_SITE,
            crate::fast_path_outcome::FastPathOutcome::Fallback(
                crate::fast_path_outcome::FastPathFallback::KillSwitch,
            ),
        );
        return Vec::new();
    }
    let produced: HashSet<VarId> = step_tp.produced_vars().into_iter().collect();
    if produced.is_empty() {
        return Vec::new();
    }
    if let (Some(est), Some(stats)) = (driving_est, ctx.stats) {
        let step_out_est =
            est * crate::planner::estimate_triple_row_count(step_tp, bound_before, Some(stats));
        if step_out_est < RANGE_SEMIJOIN_MIN_DRIVING {
            return Vec::new();
        }
    }
    let mut folds: Vec<RangeSemiJoinFold> = Vec::new();
    let mut subject: Option<VarId> = None;
    for (j, tj) in triples.iter().enumerate().skip(k + 1) {
        if folded[j] || tj.dtc.is_some() || !tj.p_bound() || ctx.list_views.view_for(tj).is_some() {
            continue;
        }
        let (Ref::Var(s), Term::Var(v)) = (&tj.s, &tj.o) else {
            continue;
        };
        if !produced.contains(s)
            || subject.is_some_and(|chosen| chosen != *s)
            || after.bound.contains(v)
            || base_vars.contains(v)
        {
            continue;
        }
        let others = Unplaced {
            triples: triples
                .iter()
                .enumerate()
                .filter(|(i, _)| *i != j)
                .map(|(_, t)| t)
                .collect(),
            // Applied ahead of the block's first step.
            values: &[],
            binds: pending_binds,
            // Exactly one may read it, counted below.
            filters: &[],
        };
        let read_elsewhere = others.read_vars().any(|read| read == *v);
        // Consumed constant filters are enforced by the scan/join we would
        // remove. Keep that probe unless its bounds are carried by the fold.
        if read_elsewhere || pushdown_bounds.contains_key(v) {
            continue;
        }
        let mut readers = pending_filters.iter().filter(|f| {
            !pushdown_consumed.contains(&f.original_idx) && f.expr.referenced_vars().contains(v)
        });
        let (Some(filter), None) = (readers.next(), readers.next()) else {
            continue;
        };
        if !filter
            .expr
            .referenced_vars()
            .iter()
            .all(|x| x == v || after.admits_var(*x))
        {
            continue;
        }
        let Some((lower, upper)) = extract_correlated_range(&filter.expr, *v) else {
            continue;
        };
        subject = Some(*s);
        folds.push(RangeSemiJoinFold {
            triple_idx: j,
            filter_original_idx: filter.original_idx,
            subject_var: *s,
            condition: RangeSemiJoinCondition {
                predicate: tj.p.clone(),
                value_var: *v,
                lower,
                upper,
                filter: filter.expr.clone(),
            },
        });
    }
    folds
}

type CorrelatedBound = Option<(Expression, bool)>;

/// `expr` as a range over `v` — an AND of comparisons each between `v` and an
/// expression not mentioning `v` — oriented as `v op bound`, at most one bound
/// per side. Anything else (OR, NOT, a conjunct not about `v`, a chained
/// comparison) is not a range and returns `None`.
fn extract_correlated_range(
    expr: &Expression,
    v: VarId,
) -> Option<(CorrelatedBound, CorrelatedBound)> {
    let Expression::Call { func, args } = expr else {
        return None;
    };
    match func {
        Function::And => {
            let mut lower: CorrelatedBound = None;
            let mut upper: CorrelatedBound = None;
            for arg in args {
                let (lo, hi) = extract_correlated_range(arg, v)?;
                if let Some(lo) = lo {
                    if lower.replace(lo).is_some() {
                        return None;
                    }
                }
                if let Some(hi) = hi {
                    if upper.replace(hi).is_some() {
                        return None;
                    }
                }
            }
            (lower.is_some() || upper.is_some()).then_some((lower, upper))
        }
        Function::Lt | Function::Le | Function::Gt | Function::Ge | Function::Eq => {
            if args.len() != 2 {
                return None;
            }
            let (var_on_left, other) = match (&args[0], &args[1]) {
                (Expression::Var(a), other) if *a == v => (true, other),
                (other, Expression::Var(b)) if *b == v => (false, other),
                _ => return None,
            };
            if other.referenced_vars().contains(&v) {
                return None;
            }
            let op = match (func, var_on_left) {
                (Function::Lt, true) | (Function::Gt, false) => CompareOp::Lt,
                (Function::Le, true) | (Function::Ge, false) => CompareOp::Le,
                (Function::Gt, true) | (Function::Lt, false) => CompareOp::Gt,
                (Function::Ge, true) | (Function::Le, false) => CompareOp::Ge,
                _ => CompareOp::Eq,
            };
            let inclusive = matches!(op, CompareOp::Le | CompareOp::Ge | CompareOp::Eq);
            let bound = (other.clone(), inclusive);
            Some(match op {
                CompareOp::Lt | CompareOp::Le => (None, Some(bound)),
                CompareOp::Gt | CompareOp::Ge => (Some(bound), None),
                _ => (Some(bound.clone()), Some(bound)),
            })
        }
        _ => None,
    }
}

/// Build operators for a sequence of triple patterns
///
/// Uses property join optimization when applicable.
/// When `object_bounds` is provided, range constraints are pushed down to the scan operator
/// for the first pattern, enabling index-level filtering.
pub fn build_triple_operators(
    existing: Option<BoxedOperator>,
    triples: &[TriplePattern],
    object_bounds: &HashMap<VarId, ObjectBounds>,
    ctx: &TriplePlanContext<'_>,
) -> Result<BoxedOperator> {
    if triples.is_empty() {
        return existing
            .ok_or_else(|| QueryError::InvalidQuery("No triple patterns to process".to_string()));
    }

    let triples_for_exec: Vec<TriplePattern> = triples.to_vec();

    // Check for anchored property join optimization
    //
    // PropertyJoinOperator scans each predicate independently and applies per-predicate
    // object bounds during its scan phase, then intersects subjects. This is far cheaper
    // than falling back to NestedLoopJoin when a bound object or object bounds shrink
    // the subject domain. Pure variable-object stars stay on the sequential chain so
    // LIMIT can stop before every predicate has been fully drained.
    let property_join_analysis = analyze_property_join(&triples_for_exec);
    let has_property_join_anchor =
        property_join_analysis.has_bound_objects || !object_bounds.is_empty();
    if existing.is_none()
        && triples_for_exec.len() >= 2
        && property_join_analysis.eligible()
        && has_property_join_anchor
        && ctx.list_views.is_empty()
    {
        // Use PropertyJoinOperator for multi-property patterns.
        //
        // If an object var is not needed downstream (not in required_where_vars and not
        // otherwise protected), treat that predicate as existence-only (semijoin) to avoid
        // cartesian-product blowups — but only while `where_dedup_safe` licenses it. See
        // `property_join_needed_vars`.
        let needed = property_join_needed_vars(
            &triples_for_exec,
            &[],
            ctx.required_where_vars,
            ctx.var_counts,
            ctx.protected_vars,
            ctx.where_dedup_safe,
        );

        let pj = PropertyJoinOperator::new_with_needed_vars(
            &triples_for_exec,
            object_bounds.clone(),
            Some(&needed),
            *ctx.planning,
        )?;
        return Ok(Box::new(pj));
    }

    // A list-view triple's rows are not its stored rows (`crate::list_view`),
    // so the cyclic join, which reads stored rows, takes no block holding
    // one. Over a default graph of several graphs (or of none) its union
    // site says why it stood down where the block's triples are otherwise
    // its shape; the kill switch, where it is on, is the reason given. A
    // WHERE that opens with a list-view triple is planned on an empty seed,
    // so `existing` is not asked here: a block holding one is never the
    // lane's, whatever precedes it.
    if object_bounds.is_empty()
        && !ctx.list_views.is_empty()
        && matches!(
            ctx.planning.index_scope_kind,
            crate::index_scope::ScopeKind::Union | crate::index_scope::ScopeKind::Empty
        )
        && analyze_cyclic_bgp(&triples_for_exec, ctx.stats).is_some()
    {
        use crate::fast_path_outcome::{stamp_fast_path, FastPathFallback, FastPathOutcome};
        let reason = if super::fast_paths_disabled() {
            FastPathFallback::KillSwitch
        } else {
            FastPathFallback::ListView
        };
        stamp_fast_path(
            crate::cyclic_bgp::CYCLIC_BGP_UNION_SITE,
            FastPathOutcome::Fallback(reason),
        );
    }
    if existing.is_none() && object_bounds.is_empty() && ctx.list_views.is_empty() {
        if let Some(cyclic_plan) = analyze_cyclic_bgp(&triples_for_exec, ctx.stats) {
            let fallback = build_sequential_triple_chain(
                None,
                &triples_for_exec,
                object_bounds,
                ctx,
                Vec::new(),
            )?;
            return Ok(Box::new(CyclicBgpOperator::new(
                cyclic_plan,
                ctx.required_where_vars,
                fallback,
            )));
        }
    }

    build_sequential_triple_chain(existing, &triples_for_exec, object_bounds, ctx, Vec::new())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ir::triple::{Ref, Term};
    use crate::ir::{Expression, Pattern};
    use fluree_db_core::{FlakeValue, PropertyStatData, Sid, StatsView};
    use std::collections::HashSet;
    use std::sync::Arc;

    // Back-compat helpers for tests: most unit tests don't care about post-WHERE
    // needed-vars pruning, so default to "no extra needed vars".
    fn build_where_operators(
        patterns: &[Pattern],
        stats: Option<Arc<StatsView>>,
    ) -> Result<BoxedOperator> {
        // Preserve historical test behavior: treat ALL vars in the pattern list
        // as "needed", so WHERE planning does not prune schema outputs.
        let mut needed: HashSet<VarId> = HashSet::new();
        let mut counts: HashMap<VarId, usize> = HashMap::new();
        collect_var_stats(patterns, &mut counts, &mut needed);
        needed.extend(counts.keys().copied());
        super::build_where_operators_with_needed(
            patterns,
            stats,
            &needed,
            &[],
            false,
            None,
            &crate::temporal_mode::PlanningContext::current(),
        )
    }

    fn build_triple_operators(
        existing: Option<BoxedOperator>,
        triples: &[TriplePattern],
        object_bounds: &HashMap<VarId, ObjectBounds>,
    ) -> Result<BoxedOperator> {
        // Preserve historical test behavior: keep all triple vars.
        let needed: HashSet<VarId> = triples
            .iter()
            .flat_map(crate::ir::triple::TriplePattern::produced_vars)
            .collect();
        let (counts, protected) = compute_where_var_stats(
            &triples
                .iter()
                .cloned()
                .map(Pattern::Triple)
                .collect::<Vec<_>>(),
            &needed,
        );
        let ctx = super::TriplePlanContext {
            list_views: &crate::list_view::BlockListViews::default(),
            required_where_vars: None,
            var_counts: &counts,
            protected_vars: &protected,
            group_by: &[],
            where_dedup_safe: false,
            planning: &crate::temporal_mode::PlanningContext::current(),
            stats: None,
        };
        super::build_triple_operators(existing, triples, object_bounds, &ctx)
    }

    fn make_pattern(s_var: VarId, p_name: &str, o_var: VarId) -> TriplePattern {
        TriplePattern::new(
            Ref::Var(s_var),
            Ref::Sid(Sid::new(100, p_name)),
            Term::Var(o_var),
        )
    }

    // --- redundant rdf:type elision ---------------------------------------

    const EX: &str = "http://example.org/";
    const EX_P: &str = "http://example.org/p";
    const EX_C: &str = "http://example.org/C";

    /// A view built the way the planner builds it — through
    /// `from_db_stats_with_namespaces` over a snapshot that registers `EX` —
    /// where `total` flakes of `ex:p` exist and `covered` of them have an
    /// `ex:C` subject. Going through the real builder is what makes these tests
    /// exercise the IRI -> SID resolution the coverage check depends on.
    fn coverage_stats(total: u64, covered: u64, trust: bool) -> StatsView {
        use fluree_db_core::{
            ClassPropertyUsage, ClassStatEntry, IndexStats, LedgerSnapshot, PropertyStatEntry,
        };
        let ref_tag = fluree_db_core::ValueTypeTag::JSON_LD_ID.as_u8();
        let mut snapshot = LedgerSnapshot::genesis("coverage:main");
        snapshot
            .insert_namespace_code(100, EX.to_string())
            .expect("register ex namespace");
        let stats = Arc::new(IndexStats {
            properties: Some(vec![PropertyStatEntry {
                sid: (100, "p".to_string()),
                count: total,
                ndv_values: 0,
                ndv_subjects: 0,
                last_modified_t: 1,
                datatypes: vec![(ref_tag, total)],
                observed_datatypes: vec![ref_tag],
                historical_datatypes: vec![],
            }]),
            classes: Some(vec![ClassStatEntry {
                class_sid: Sid::new(100, "C"),
                count: covered,
                properties: vec![ClassPropertyUsage {
                    property_sid: Sid::new(100, "p"),
                    datatypes: vec![(ref_tag, covered)],
                    langs: vec![],
                    ref_classes: vec![],
                }],
            }]),
            ..Default::default()
        });
        let mut v = StatsView::from_db_stats_with_namespaces(&stats, &snapshot);
        v.class_coverage_trustworthy = trust;
        v
    }

    /// `?0 P ?1 . ?0 rdf:type <C>` — `?0` is the subject of `P` and bound by it.
    fn pred_then_type(pred: &str, class: &str) -> Vec<Pattern> {
        vec![
            Pattern::Triple(TriplePattern::new(
                Ref::Var(VarId(0)),
                Ref::Iri(Arc::from(pred)),
                Term::Var(VarId(1)),
            )),
            Pattern::Triple(TriplePattern::new(
                Ref::Var(VarId(0)),
                Ref::Iri(Arc::from(fluree_vocab::rdf::TYPE)),
                Term::Iri(Arc::from(class)),
            )),
        ]
    }

    #[test]
    fn elides_redundant_type_when_predicate_subjects_all_in_class() {
        let stats = coverage_stats(10, 10, true);
        let patterns = pred_then_type(EX_P, EX_C);
        let out =
            elide_redundant_type_filters(&patterns, Some(&stats), &PlanningContext::current())
                .expect("redundant rdf:type should be elided");
        assert_eq!(out.len(), 1, "the rdf:type triple should be dropped");
        assert!(
            matches!(&out[0], Pattern::Triple(tp) if !tp.p.is_rdf_type()),
            "the surviving triple is the binding predicate, not rdf:type"
        );
    }

    #[test]
    fn keeps_selective_type_filter() {
        // Predicate has 10 flakes but only 5 from class C -> not covering -> keep.
        let stats = coverage_stats(10, 5, true);
        let patterns = pred_then_type(EX_P, EX_C);
        assert!(
            elide_redundant_type_filters(&patterns, Some(&stats), &PlanningContext::current())
                .is_none()
        );
    }

    #[test]
    fn no_elision_when_coverage_untrustworthy() {
        let stats = coverage_stats(10, 10, false);
        let patterns = pred_then_type(EX_P, EX_C);
        assert!(
            elide_redundant_type_filters(&patterns, Some(&stats), &PlanningContext::current())
                .is_none()
        );
    }

    #[test]
    fn no_elision_in_history_mode() {
        let stats = coverage_stats(10, 10, true);
        let patterns = pred_then_type(EX_P, EX_C);
        assert!(
            elide_redundant_type_filters(&patterns, Some(&stats), &PlanningContext::history())
                .is_none()
        );
    }

    #[test]
    fn no_elision_when_type_is_sole_binder() {
        // `?0 rdf:type <C>` with no other predicate on ?0: the type triple is the
        // only thing binding ?0, so dropping it would change semantics.
        let stats = coverage_stats(10, 10, true);
        let patterns = vec![Pattern::Triple(TriplePattern::new(
            Ref::Var(VarId(0)),
            Ref::Iri(Arc::from(fluree_vocab::rdf::TYPE)),
            Term::Iri(Arc::from(EX_C)),
        ))];
        assert!(
            elide_redundant_type_filters(&patterns, Some(&stats), &PlanningContext::current())
                .is_none()
        );
    }

    #[test]
    fn cyclic_square_uses_cyclic_bgp_operator() {
        // 4-cycle square:
        // ?x1 p1 ?x2 . ?x1 p2 ?x3 . ?x4 p3 ?x2 . ?x4 p4 ?x3
        let triples = vec![
            make_pattern(VarId(0), "p1", VarId(1)),
            make_pattern(VarId(0), "p2", VarId(2)),
            make_pattern(VarId(3), "p3", VarId(1)),
            make_pattern(VarId(3), "p4", VarId(2)),
        ];

        let op = build_triple_operators(None, &triples, &HashMap::new()).unwrap();
        let plan = op.describe();
        assert_eq!(plan.op, "CyclicBgpOperator");
        assert_eq!(
            plan.details.get("strategy").and_then(|v| v.as_str()),
            Some("cyclic_bgp_join")
        );
        assert_eq!(
            plan.details.get("shape").and_then(|v| v.as_str()),
            Some("square")
        );
        assert!(
            plan.children
                .iter()
                .any(|child| child.rel == crate::plan_node::PlanEdgeRel::Fallback),
            "cyclic operator should expose the sequential fallback in EXPLAIN"
        );
    }

    #[test]
    fn acyclic_chain_stays_on_sequential_join() {
        let triples = vec![
            make_pattern(VarId(0), "p1", VarId(1)),
            make_pattern(VarId(1), "p2", VarId(2)),
            make_pattern(VarId(2), "p3", VarId(3)),
        ];

        let op = build_triple_operators(None, &triples, &HashMap::new()).unwrap();
        assert_ne!(op.describe().op, "CyclicBgpOperator");
    }

    /// Each kind of block member a step leaves for later keeps the columns it
    /// reads alive: a bind's target as well as its expression's variables.
    #[test]
    fn unplaced_block_members_read_every_variable_they_mention() {
        let triple = make_pattern(VarId(0), "p", VarId(1));
        let values = [ValuesPattern::new(vec![VarId(2)], Vec::new())];
        let binds = [BindPattern::when_eligible(
            VarId(3),
            &Expression::add(
                Expression::Var(VarId(4)),
                Expression::Const(FlakeValue::Long(1)),
            ),
            &HashSet::from([VarId(4)]),
        )
        .expect("its input is bound")];
        let filters = [FilterPattern::new(
            0,
            Expression::gt(
                Expression::Var(VarId(5)),
                Expression::Const(FlakeValue::Long(1)),
            ),
        )];
        let unplaced = Unplaced {
            triples: vec![&triple],
            values: &values,
            binds: &binds,
            filters: &filters,
        };

        assert_eq!(
            unplaced.read_vars().collect::<HashSet<_>>(),
            (0..=5).map(VarId).collect::<HashSet<_>>()
        );
    }

    /// The path a shortest-path pattern binds is a mention like its endpoints,
    /// so a pattern reading the path joins on it.
    #[test]
    fn the_join_variable_count_includes_a_shortest_paths_path() {
        use crate::ir::{PathDirection, ShortestPathMode, ShortestPathPattern};

        let (start, end, path) = (VarId(0), VarId(1), VarId(2));
        let patterns = vec![
            Pattern::ShortestPath(ShortestPathPattern {
                start: Ref::Var(start),
                end: Ref::Var(end),
                predicate: None,
                direction: PathDirection::Outgoing,
                mode: ShortestPathMode::Single,
                path_var: path,
                min_hops: None,
                max_hops: None,
                needs_relationships: false,
                node_filter: None,
            }),
            Pattern::Filter(Expression::Var(path)),
        ];

        let mut counts = HashMap::new();
        let mut vars = HashSet::new();
        collect_var_stats(&patterns, &mut counts, &mut vars);

        assert_eq!(counts, HashMap::from([(start, 1), (end, 1), (path, 2)]));
        assert_eq!(vars, HashSet::from([start, end, path]));
    }

    #[test]
    fn test_build_where_operators_single_triple() {
        let patterns = vec![Pattern::Triple(make_pattern(VarId(0), "name", VarId(1)))];

        let result = build_where_operators(&patterns, None);
        assert!(result.is_ok());

        let op = result.unwrap();
        assert_eq!(op.schema(), &[VarId(0), VarId(1)]);
    }

    #[test]
    fn test_build_where_operators_with_filter() {
        let patterns = vec![
            Pattern::Triple(make_pattern(VarId(0), "age", VarId(1))),
            Pattern::Filter(Expression::gt(
                Expression::Var(VarId(1)),
                Expression::Const(FlakeValue::Long(18)),
            )),
        ];

        let result = build_where_operators(&patterns, None);
        assert!(result.is_ok());
    }

    /// Regression: top-level VALUES must not force VALUES to become the first plan node.
    ///
    /// Previously, we eagerly inserted an EmptyOperator seed whenever the first pattern
    /// was non-triple. With VALUES at position 0, that made `operator.is_none()` false
    /// and prevented the triple block from choosing its best plan shape.
    #[test]
    fn test_values_does_not_block_property_join_schema_order() {
        use crate::binding::Binding;

        // VALUES ?queryVec { 0 } .
        // ?article :date ?date .
        // ?article :vec ?vec .
        // ?article :title ?title .
        // ?article :status ?status .
        //
        // We assert schema order to distinguish the plan shape:
        // - Bad (VALUES first): schema starts with ?queryVec
        // - Good (triple block first, then VALUES wrap): schema starts with ?article
        let patterns = vec![
            Pattern::Values {
                vars: vec![VarId(9)],
                rows: vec![vec![Binding::lit(FlakeValue::Long(0), Sid::new(2, "long"))]],
            },
            Pattern::Triple(make_pattern(VarId(0), "date", VarId(1))),
            Pattern::Triple(make_pattern(VarId(0), "vec", VarId(2))),
            Pattern::Triple(make_pattern(VarId(0), "title", VarId(3))),
            Pattern::Triple(make_pattern(VarId(0), "status", VarId(4))),
        ];

        let op = build_where_operators(&patterns, None).unwrap();
        let schema = op.schema();
        assert!(
            !schema.is_empty(),
            "schema should be non-empty for VALUES + triples"
        );
        assert_eq!(
            schema[0],
            VarId(0),
            "expected plan to start from subject var (?article), not VALUES var"
        );
        assert!(
            schema.contains(&VarId(9)),
            "expected VALUES var (?queryVec) to appear in schema"
        );
    }

    /// Operator names of a linear plan, root first.
    fn plan_ops(node: &crate::plan_node::PlanNode) -> Vec<&str> {
        let mut ops = vec![node.op.as_str()];
        for edge in &node.children {
            ops.extend(plan_ops(&edge.node));
        }
        ops
    }

    fn object_seed_fixture() -> (Vec<ValuesPattern>, Vec<TriplePattern>, StatsView) {
        use crate::binding::Binding;
        let values = [VarId(1), VarId(2)]
            .into_iter()
            .map(|v| {
                ValuesPattern::new(
                    vec![v],
                    vec![vec![Binding::iri("ex:a")], vec![Binding::iri("ex:b")]],
                )
            })
            .collect();
        // Payload deliberately first: the object seed must reorder the driver.
        let triples = vec![
            make_pattern(VarId(0), "payload", VarId(3)),
            make_pattern(VarId(0), "left", VarId(1)),
            make_pattern(VarId(0), "right", VarId(2)),
        ];
        let mut stats = StatsView::default();
        for p in ["payload", "left", "right"] {
            stats.properties.insert(
                Sid::new(100, p),
                PropertyStatData {
                    count: 100_000,
                    ndv_values: 100_000,
                    ndv_subjects: 100_000,
                },
            );
        }
        (values, triples, stats)
    }

    #[test]
    fn object_values_seed_uses_selectivity_and_keeps_existing_anchors() {
        let (values, triples, mut stats) = object_seed_fixture();
        assert_eq!(
            selective_object_values_seed(&values, &triples, Some(&stats)),
            Some((0, 1))
        );
        // The first endpoint is a hub: seed from the second instead.
        stats
            .properties
            .get_mut(&Sid::new(100, "left"))
            .unwrap()
            .ndv_values = 1;
        assert_eq!(
            selective_object_values_seed(&values, &triples, Some(&stats)),
            Some((1, 2))
        );
        stats
            .properties
            .get_mut(&Sid::new(100, "right"))
            .unwrap()
            .ndv_values = 1;
        assert!(selective_object_values_seed(&values, &triples, Some(&stats)).is_none());
        let (values, mut triples, stats) = object_seed_fixture();
        triples[0].o = Term::Iri(Arc::from("ex:unique-payload"));
        assert!(selective_object_values_seed(&values, &triples, Some(&stats)).is_none());
        // Even a broad constant anchor keeps its fused-star eligibility.
        let mut broad_anchor_stats = stats.clone();
        broad_anchor_stats
            .properties
            .get_mut(&Sid::new(100, "payload"))
            .unwrap()
            .ndv_values = 1;
        assert!(
            selective_object_values_seed(&values, &triples, Some(&broad_anchor_stats)).is_none()
        );
        assert!(selective_object_values_seed(&values, &triples, None).is_none());
    }

    #[test]
    fn object_values_seed_declines_unknown_broad_and_non_resource_sets() {
        use crate::binding::Binding;
        let (mut values, triples, mut stats) = object_seed_fixture();
        values.truncate(1);
        for rows in [
            vec![],
            vec![vec![Binding::Unbound]],
            vec![vec![Binding::iri("ex:a")], vec![Binding::Unbound]],
            vec![vec![Binding::lit(
                FlakeValue::Long(1),
                Sid::new(2, "integer"),
            )]],
            vec![vec![Binding::iri("ex:a")]; OBJECT_VALUES_SEED_MAX_ROWS + 1],
        ] {
            let candidate = [ValuesPattern::new(vec![VarId(1)], rows)];
            assert!(selective_object_values_seed(&candidate, &triples, Some(&stats)).is_none());
        }
        // Multi-column correlation, disconnected sets, and subject seeds retain
        // their existing plans even when another object table could seed.
        values[0].vars = vec![VarId(1), VarId(2)];
        assert!(selective_object_values_seed(&values, &triples, Some(&stats)).is_none());
        values[0].vars = vec![VarId(9)];
        assert!(selective_object_values_seed(&values, &triples, Some(&stats)).is_none());
        let (mut values, _, _) = object_seed_fixture();
        values.push(ValuesPattern::new(
            vec![VarId(0)],
            vec![vec![Binding::iri("ex:s")]],
        ));
        assert!(selective_object_values_seed(&values, &triples, Some(&stats)).is_none());
        values.pop();
        for p in stats.properties.values_mut() {
            p.ndv_values = 0;
        }
        assert!(selective_object_values_seed(&values, &triples, Some(&stats)).is_none());
    }

    /// A WHERE that opens on a list-view triple, like the Graph Store `GET`'s
    /// `?s ?p ?o` over a ledger holding lists, is planned from that triple's
    /// own scan, with no empty seed joined under it.
    #[test]
    fn a_where_opening_on_a_list_view_triple_plans_its_scan_first() {
        let view = crate::list_view::ListView::of_predicates([Sid::new(100, "items")]);
        let triple =
            TriplePattern::new(Ref::Var(VarId(0)), Ref::Var(VarId(1)), Term::Var(VarId(2)));
        let patterns = vec![Pattern::ListView(crate::list_view::ListViewPattern {
            triple,
            view,
        })];
        let op = build_where_operators(&patterns, None).unwrap();
        let plan = op.describe();
        assert_eq!(
            plan_ops(&plan),
            vec!["ListAugmentOperator", "DatasetOperator"],
            "the list-view triple must open the plan with its scan"
        );
    }

    #[test]
    fn object_values_seed_plan_probes_before_payload_and_preserves_duplicates() {
        let (mut values, triples, stats) = object_seed_fixture();
        let duplicate = values[0].rows[0].clone();
        values[0].rows.push(duplicate);
        assert_eq!(
            selective_object_values_seed(&values, &triples, Some(&stats)),
            Some((1, 2))
        );
        let mut patterns: Vec<_> = values
            .into_iter()
            .map(|vp| Pattern::Values {
                vars: vp.vars,
                rows: vp.rows,
            })
            .collect();
        patterns.extend(triples.into_iter().map(Pattern::Triple));
        let op = build_where_operators(&patterns, Some(Arc::new(stats))).unwrap();
        let plan = op.describe();
        assert_eq!(
            plan_ops(&plan),
            vec![
                "NestedLoopJoinOperator", // payload AFTER the second VALUES join
                "ValuesOperator",
                "NestedLoopJoinOperator",
                "NestedLoopJoinOperator",
                "ValuesOperator", // one seed, never a cartesian product of tables
                "EmptyOperator",
            ]
        );
    }

    #[test]
    fn object_values_seed_admission_boundaries() {
        use crate::binding::Binding;
        let (mut values, triples, mut stats) = object_seed_fixture();
        values.truncate(1);
        for (rows, admitted) in [(64, true), (65, false)] {
            let candidate = [ValuesPattern::new(
                vec![VarId(1)],
                vec![vec![Binding::iri("ex:a")]; rows],
            )];
            assert_eq!(
                selective_object_values_seed(&candidate, &triples, Some(&stats)).is_some(),
                admitted,
                "{rows} rows"
            );
        }
        // Baseline 100_000 / 16 = 6_250; two rows charge 2 × (1 + count/ndv).
        let left = stats.properties.get_mut(&Sid::new(100, "left")).unwrap();
        left.ndv_values = 100;
        for (count, admitted) in [(312_300, true), (312_400, false)] {
            stats
                .properties
                .get_mut(&Sid::new(100, "left"))
                .unwrap()
                .count = count;
            assert_eq!(
                selective_object_values_seed(&values, &triples, Some(&stats)).is_some(),
                admitted,
                "count {count}"
            );
        }
    }

    /// Predicates of a linear plan's join steps, from the seed upwards.
    fn plan_join_predicates(node: &crate::plan_node::PlanNode) -> Vec<String> {
        let mut preds = node
            .children
            .iter()
            .flat_map(|edge| plan_join_predicates(&edge.node))
            .collect::<Vec<_>>();
        if let Some(right) = node.details.get("right").and_then(|v| v.as_str()) {
            let pred = ["payload", "left", "right"]
                .into_iter()
                .find(|p| right.contains(p))
                .unwrap_or(right);
            preds.push(pred.to_string());
        }
        preds
    }

    fn object_seed_plan(
        patterns: &[Pattern],
        stats: StatsView,
        planning: &PlanningContext,
    ) -> Vec<String> {
        let mut needed = HashSet::new();
        let mut counts = HashMap::new();
        collect_var_stats(patterns, &mut counts, &mut needed);
        needed.extend(counts.keys().copied());
        let op = super::build_where_operators_with_needed(
            patterns,
            Some(Arc::new(stats)),
            &needed,
            &[],
            false,
            None,
            planning,
        )
        .unwrap();
        plan_join_predicates(&op.describe())
    }

    /// The payload-last sort relies on the seed var appearing in no other triple.
    #[test]
    fn object_values_seed_excludes_repeated_object_vars() {
        let (_, mut triples, _) = object_seed_fixture();
        assert!(crate::planner::is_property_join(&triples));
        triples[2].o = Term::Var(VarId(1));
        assert!(!crate::planner::is_property_join(&triples));
    }

    #[test]
    fn object_values_seed_declined_for_history() {
        let (values, triples, stats) = object_seed_fixture();
        let mut patterns: Vec<_> = values
            .into_iter()
            .map(|vp| Pattern::Values {
                vars: vp.vars,
                rows: vp.rows,
            })
            .collect();
        patterns.extend(triples.into_iter().map(Pattern::Triple));
        let seeded = ["left", "right", "payload"];
        assert_eq!(
            object_seed_plan(&patterns, stats.clone(), &PlanningContext::current()),
            seeded
        );
        assert_ne!(
            object_seed_plan(&patterns, stats, &PlanningContext::history()),
            seeded
        );
    }

    /// Regression (#51): a VALUES sharing a variable with the star must seed it.
    ///
    /// Deferring it left `?s` unbound when the star was planned, so the driver
    /// race picked the bound-object `rdf:type` triple and drained the entire
    /// class extent, only for the deferred VALUES to discard all but one row —
    /// O(|:Thing|) work for an O(1) lookup. Seeding puts the bound subject at
    /// the base of the plan, where the join lanes can probe for it directly.
    #[test]
    fn test_connected_values_seeds_type_anchored_star() {
        use crate::binding::Binding;

        // VALUES ?s { <ex:thing1> } . ?s a <ex:Thing> ; <ex:name> ?n
        let patterns = vec![
            Pattern::Values {
                vars: vec![VarId(0)],
                rows: vec![vec![Binding::iri("ex:thing1")]],
            },
            Pattern::Triple(TriplePattern::new(
                Ref::Var(VarId(0)),
                Ref::Iri(Arc::from(fluree_vocab::rdf::TYPE)),
                Term::Iri(Arc::from("ex:Thing")),
            )),
            Pattern::Triple(make_pattern(VarId(0), "name", VarId(1))),
        ];

        let op = build_where_operators(&patterns, None).unwrap();
        let plan = op.describe();
        let ops = plan_ops(&plan);

        assert_ne!(
            ops.first(),
            Some(&"ValuesOperator"),
            "a subject-bound VALUES must seed the star, not filter it afterwards: {ops:?}"
        );
        assert!(
            !ops.contains(&"PropertyJoinOperator"),
            "the star must not fuse into a driver scan of the class extent: {ops:?}"
        );
        assert!(
            ops.contains(&"ValuesOperator"),
            "the VALUES must still be applied somewhere in the plan: {ops:?}"
        );
    }

    /// A VALUES binding only a leaf OBJECT var must not seed.
    ///
    /// It constrains one predicate of the star, not the driving scan, so seeding
    /// it buys nothing and costs the fusion — a wide star becomes one join per
    /// predicate. The #51 evidence (the arity sweep) only covers the
    /// subject-connected shape, so this shape keeps the pre-#51 plan.
    #[test]
    fn test_object_var_values_keeps_property_join() {
        use crate::binding::Binding;

        // VALUES ?n { "x" } . ?s a <ex:Thing> ; <ex:name> ?n
        let patterns = vec![
            Pattern::Values {
                vars: vec![VarId(1)],
                rows: vec![vec![Binding::lit(
                    FlakeValue::String("x".into()),
                    Sid::new(1, "string"),
                )]],
            },
            Pattern::Triple(TriplePattern::new(
                Ref::Var(VarId(0)),
                Ref::Iri(Arc::from(fluree_vocab::rdf::TYPE)),
                Term::Iri(Arc::from("ex:Thing")),
            )),
            Pattern::Triple(make_pattern(VarId(0), "name", VarId(1))),
        ];

        let op = build_where_operators(&patterns, None).unwrap();
        let plan = op.describe();
        let ops = plan_ops(&plan);

        assert_eq!(
            ops.first(),
            Some(&"ValuesOperator"),
            "an object-var VALUES must stay above the star: {ops:?}"
        );
        assert!(
            ops.contains(&"PropertyJoinOperator"),
            "the star must keep its fusion when nothing binds its subject: {ops:?}"
        );
    }

    /// A block may hold both kinds of VALUES; only the subject-binding one seeds.
    ///
    /// The gate is per-VALUES because the hazard is. Seeding the whole slice
    /// because one member happens to be connected would put the disconnected
    /// VALUES at the base of the plan — the cartesian seed the deferral exists
    /// to prevent.
    #[test]
    fn test_mixed_values_seeds_only_the_subject_binding_one() {
        use crate::binding::Binding;

        // VALUES ?s { <ex:thing1> } VALUES ?q { 0 } . ?s a <ex:Thing> ; <ex:name> ?n
        let patterns = vec![
            Pattern::Values {
                vars: vec![VarId(0)],
                rows: vec![vec![Binding::iri("ex:thing1")]],
            },
            Pattern::Values {
                vars: vec![VarId(9)],
                rows: vec![vec![Binding::lit(FlakeValue::Long(0), Sid::new(2, "long"))]],
            },
            Pattern::Triple(TriplePattern::new(
                Ref::Var(VarId(0)),
                Ref::Iri(Arc::from(fluree_vocab::rdf::TYPE)),
                Term::Iri(Arc::from("ex:Thing")),
            )),
            Pattern::Triple(make_pattern(VarId(0), "name", VarId(1))),
        ];

        let op = build_where_operators(&patterns, None).unwrap();
        let plan = op.describe();
        let ops = plan_ops(&plan);

        assert_eq!(
            ops.first(),
            Some(&"ValuesOperator"),
            "the disconnected VALUES must stay above the star: {ops:?}"
        );
        assert_eq!(
            ops.iter().rev().nth(1),
            Some(&"ValuesOperator"),
            "the subject-bound VALUES must seed from the base of the plan: {ops:?}"
        );
        assert!(
            !ops.contains(&"PropertyJoinOperator"),
            "the seeded star must not drain the class extent: {ops:?}"
        );
    }

    /// #1690: a VALUES over a variable a preceding OPTIONAL introduces must
    /// build ABOVE that OPTIONAL.
    ///
    /// Seeded below it, the VALUES binds `?b` before the left join runs; the
    /// left join then matches an already-bound `?b` and — dropping nothing —
    /// lets every driving row out carrying the seeded value, so rows whose
    /// OPTIONAL bound `?b` to something else are reported with a value the data
    /// never had. `plan_ops` is root-first, so "above" is the smaller index.
    #[test]
    fn values_after_optional_builds_above_the_optional() {
        use crate::binding::Binding;

        // ?ev <ex:entity1> ?a . OPTIONAL { ?ev <ex:entity2> ?b } . VALUES ?b { <ex:B> }
        let (ev, a, b) = (VarId(0), VarId(1), VarId(2));
        let patterns = vec![
            Pattern::Triple(make_pattern(ev, "entity1", a)),
            Pattern::Optional(vec![Pattern::Triple(make_pattern(ev, "entity2", b))]),
            Pattern::Values {
                vars: vec![b],
                rows: vec![vec![Binding::iri("ex:B")]],
            },
        ];

        let op = build_where_operators(&patterns, None).unwrap();
        let plan = op.describe();
        let ops = plan_ops(&plan);

        let values_at = ops
            .iter()
            .position(|o| *o == "ValuesOperator")
            .unwrap_or_else(|| panic!("the VALUES must be applied somewhere: {ops:?}"));
        let optional_at = ops
            .iter()
            .position(|o| o.contains("Optional"))
            .unwrap_or_else(|| panic!("the OPTIONAL must survive planning: {ops:?}"));
        assert!(
            values_at < optional_at,
            "ValuesOperator must sit ABOVE the OPTIONAL, not be seeded below it: {ops:?}"
        );
    }

    // --- single-row VALUES object inlining --------------------------------

    fn object_terms(patterns: &[Pattern]) -> Vec<Term> {
        patterns
            .iter()
            .filter_map(|p| match p {
                Pattern::Triple(tp) => Some(tp.o.clone()),
                _ => None,
            })
            .collect()
    }

    /// A one-row IRI VALUES becomes a constant object, and the VALUES stays.
    #[test]
    fn singleton_iri_values_inlines_into_object_position() {
        use crate::binding::Binding;

        // VALUES ?sub { <ex:sub42> } . ?claim <relSubject> ?sub . ?claim <dimension> ?dim
        let patterns = vec![
            Pattern::Values {
                vars: vec![VarId(1)],
                rows: vec![vec![Binding::sid(Sid::new(13, "sub42"))]],
            },
            Pattern::Triple(make_pattern(VarId(0), "relSubject", VarId(1))),
            Pattern::Triple(make_pattern(VarId(0), "dimension", VarId(2))),
        ];

        let rewritten = inline_singleton_values_objects(&patterns).expect("should inline");
        assert_eq!(
            object_terms(&rewritten),
            vec![Term::Sid(Sid::new(13, "sub42")), Term::Var(VarId(2))],
            "only the VALUES-bound object becomes a constant"
        );
        assert!(
            matches!(rewritten[0], Pattern::Values { .. }),
            "the VALUES must stay so the variable is still bound downstream"
        );
    }

    /// A var used as a subject keeps its variable form everywhere, so the
    /// existing subject-seeding path (`split_values_seeding_star`) still fires.
    #[test]
    fn singleton_values_skips_var_used_as_subject() {
        use crate::binding::Binding;

        // VALUES ?s { <ex:thing1> } . ?s <name> ?n . ?other <friend> ?s
        let patterns = vec![
            Pattern::Values {
                vars: vec![VarId(0)],
                rows: vec![vec![Binding::sid(Sid::new(13, "thing1"))]],
            },
            Pattern::Triple(make_pattern(VarId(0), "name", VarId(1))),
            Pattern::Triple(make_pattern(VarId(2), "friend", VarId(0))),
        ];

        assert!(inline_singleton_values_objects(&patterns).is_none());
    }

    /// Multi-row VALUES is a set, not a constant.
    #[test]
    fn multi_row_values_is_not_inlined() {
        use crate::binding::Binding;

        let patterns = vec![
            Pattern::Values {
                vars: vec![VarId(1)],
                rows: vec![
                    vec![Binding::sid(Sid::new(13, "a"))],
                    vec![Binding::sid(Sid::new(13, "b"))],
                ],
            },
            Pattern::Triple(make_pattern(VarId(0), "relSubject", VarId(1))),
        ];

        assert!(inline_singleton_values_objects(&patterns).is_none());
    }

    /// Literal cells keep the datatype/language matching rules of the scan
    /// layer instead of being folded into a bare constant term.
    #[test]
    fn literal_and_undef_values_cells_are_not_inlined() {
        use crate::binding::Binding;

        let literal = vec![
            Pattern::Values {
                vars: vec![VarId(1)],
                rows: vec![vec![Binding::lit(
                    FlakeValue::String("x".into()),
                    Sid::new(1, "string"),
                )]],
            },
            Pattern::Triple(make_pattern(VarId(0), "name", VarId(1))),
        ];
        assert!(inline_singleton_values_objects(&literal).is_none());

        let undef = vec![
            Pattern::Values {
                vars: vec![VarId(1)],
                rows: vec![vec![Binding::Unbound]],
            },
            Pattern::Triple(make_pattern(VarId(0), "name", VarId(1))),
        ];
        assert!(inline_singleton_values_objects(&undef).is_none());
    }

    /// A VALUES written AFTER an order-sensitive pattern must not fold.
    ///
    /// `reorder_patterns` places MINUS/EXISTS/NOT EXISTS on the set of vars
    /// their predecessors PRODUCE. Folding shrinks a triple's produced set, so
    /// a trailing VALUES would let the anti-join float ahead of the VALUES that
    /// binds the shared variable and degenerate into a disjoint-domain no-op.
    #[test]
    fn values_after_an_order_sensitive_pattern_is_not_folded() {
        use crate::binding::Binding;

        let values = || Pattern::Values {
            vars: vec![VarId(1)],
            rows: vec![vec![Binding::sid(Sid::new(13, "brian"))]],
        };
        let inner = || vec![Pattern::Triple(make_pattern(VarId(3), "friend", VarId(1)))];

        for blocker in [
            Pattern::Minus(inner()),
            Pattern::Exists(inner()),
            Pattern::NotExists(inner()),
        ] {
            let patterns = vec![
                Pattern::Triple(make_pattern(VarId(0), "friend", VarId(1))),
                blocker.clone(),
                values(),
            ];
            assert!(
                inline_singleton_values_objects(&patterns).is_none(),
                "a VALUES behind {blocker:?} must not fold"
            );
        }
    }

    /// A compound-pattern boundary limits substitution; it does not disable
    /// independent regions that follow it.
    #[test]
    fn values_after_minus_only_folds_triples_in_its_own_region() {
        use crate::binding::Binding;

        let patterns = vec![
            Pattern::Triple(make_pattern(VarId(0), "friend", VarId(1))),
            Pattern::Minus(vec![Pattern::Triple(make_pattern(
                VarId(3),
                "blocked",
                VarId(1),
            ))]),
            Pattern::Values {
                vars: vec![VarId(1)],
                rows: vec![vec![Binding::sid(Sid::new(13, "brian"))]],
            },
            Pattern::Triple(make_pattern(VarId(4), "author", VarId(1))),
        ];

        let rewritten = inline_singleton_values_objects(&patterns).expect("later region folds");
        assert_eq!(
            object_terms(&rewritten),
            vec![Term::Var(VarId(1)), Term::Sid(Sid::new(13, "brian"))],
            "the pre-MINUS triple keeps the shared var; only the post-MINUS triple folds"
        );
    }

    /// The same shapes DO fold when the VALUES comes first: its own
    /// `produced_vars` keeps the variable in the anti-join's ordering set.
    #[test]
    fn values_before_an_order_sensitive_pattern_still_folds() {
        use crate::binding::Binding;

        let patterns = vec![
            Pattern::Values {
                vars: vec![VarId(1)],
                rows: vec![vec![Binding::sid(Sid::new(13, "brian"))]],
            },
            Pattern::Triple(make_pattern(VarId(0), "friend", VarId(1))),
            Pattern::Minus(vec![Pattern::Triple(make_pattern(
                VarId(3),
                "friend",
                VarId(1),
            ))]),
        ];

        let rewritten = inline_singleton_values_objects(&patterns).expect("should fold");
        assert_eq!(
            object_terms(&rewritten),
            vec![Term::Sid(Sid::new(13, "brian"))],
            "the required triple folds"
        );
        let Pattern::Minus(inner) = &rewritten[2] else {
            panic!("MINUS must survive the rewrite");
        };
        assert_eq!(
            object_terms(inner),
            vec![Term::Var(VarId(1))],
            "the MINUS group keeps sharing the variable"
        );
    }

    /// A variable-free FILTER sits in the fold's region while
    /// `planner::reorder_patterns` treats it as order-sensitive, ordering it
    /// against everything produced before it. The fold must keep firing (it is
    /// a row-independent predicate, so nothing about it depends on the object
    /// term) AND must leave the VALUES pattern in place — the retained VALUES
    /// is the whole reason the coupling is benign, because it goes on producing
    /// the variable that the ordering set is built from.
    ///
    /// If a future order-sensitive classification is added that IS an
    /// inner-join member, this pin is the one that should be revisited: see the
    /// comment on `is_inner_join_member`.
    #[test]
    fn fold_survives_a_variable_free_filter_in_its_region() {
        use crate::binding::Binding;
        use crate::ir::Expression;
        use fluree_db_core::FlakeValue;

        // `FILTER(true)` references no variable, so `reorder_patterns` marks it
        // order-sensitive and pins it against its predecessors' produced vars.
        let variable_free_filter = Pattern::Filter(Expression::Const(FlakeValue::Boolean(true)));
        assert!(
            variable_free_filter.referenced_vars().is_empty(),
            "the pinned coupling only applies to a FILTER with no variables"
        );

        let patterns = vec![
            Pattern::Values {
                vars: vec![VarId(1)],
                rows: vec![vec![Binding::sid(Sid::new(13, "brian"))]],
            },
            variable_free_filter,
            Pattern::Triple(make_pattern(VarId(0), "friend", VarId(1))),
        ];

        let rewritten = inline_singleton_values_objects(&patterns)
            .expect("a variable-free FILTER must not block the fold");
        assert_eq!(
            object_terms(&rewritten),
            vec![Term::Sid(Sid::new(13, "brian"))],
            "the triple still folds across the filter"
        );
        assert_eq!(
            rewritten.len(),
            patterns.len(),
            "the rewrite replaces triple objects only; it never drops a pattern"
        );
        assert!(
            matches!(&rewritten[0], Pattern::Values { vars, rows }
                if vars == &[VarId(1)] && rows.len() == 1),
            "the VALUES must survive: it keeps producing the variable that the \
             order-sensitive FILTER is ordered against"
        );
        assert!(
            matches!(&rewritten[1], Pattern::Filter(_)),
            "the FILTER must survive in place"
        );
    }

    /// Nested groups are left alone: MINUS changes meaning when a shared
    /// variable stops appearing in it.
    #[test]
    fn singleton_values_does_not_reach_into_nested_groups() {
        use crate::binding::Binding;

        let patterns = vec![
            Pattern::Values {
                vars: vec![VarId(1)],
                rows: vec![vec![Binding::sid(Sid::new(13, "sub42"))]],
            },
            Pattern::Triple(make_pattern(VarId(0), "relSubject", VarId(1))),
            Pattern::Minus(vec![Pattern::Triple(make_pattern(
                VarId(3),
                "blocked",
                VarId(1),
            ))]),
        ];

        let rewritten = inline_singleton_values_objects(&patterns).expect("should inline");
        let Pattern::Minus(inner) = &rewritten[2] else {
            panic!("MINUS must survive the rewrite");
        };
        assert_eq!(
            object_terms(inner),
            vec![Term::Var(VarId(1))],
            "the MINUS group must keep sharing the variable"
        );
    }

    /// Neither VALUES binds the star's subject, so both defer.
    ///
    /// `{ VALUES ?a {..} VALUES ?b {..} ?s :p ?a . ?s :q ?r }` — legal SPARQL
    /// where `?a` is a leaf object var and `?b` shares nothing. Keying the gate
    /// on "any shared var" seeded both, putting the disconnected `?b` at the
    /// base of the plan.
    #[test]
    fn test_values_sharing_only_object_vars_all_defer() {
        use crate::binding::Binding;

        let patterns = vec![
            Pattern::Values {
                vars: vec![VarId(1)],
                rows: vec![vec![Binding::iri("ex:a1")]],
            },
            Pattern::Values {
                vars: vec![VarId(9)],
                rows: vec![vec![Binding::iri("ex:b1")]],
            },
            Pattern::Triple(make_pattern(VarId(0), "p", VarId(1))),
            Pattern::Triple(make_pattern(VarId(0), "q", VarId(2))),
        ];

        let op = build_where_operators(&patterns, None).unwrap();
        let plan = op.describe();
        let ops = plan_ops(&plan);

        assert_ne!(
            ops.iter().rev().nth(1),
            Some(&"ValuesOperator"),
            "no VALUES binds the subject, so none may seed the plan's base: {ops:?}"
        );
        assert_eq!(
            ops.last(),
            Some(&"DatasetOperator"),
            "the star should still drive its own scan: {ops:?}"
        );
    }

    /// Companion to `test_connected_values_seeds_type_anchored_star`: the
    /// disjointness gate must not disturb a VALUES the star cannot consume.
    ///
    /// Same vector-search shape as
    /// `test_values_does_not_block_property_join_schema_order`, asserted on the
    /// operator tree rather than on schema order: seeding `?queryVec` here would
    /// only cross-product the star, so the VALUES stays at the root.
    #[test]
    fn test_disconnected_values_stays_deferred_above_star() {
        use crate::binding::Binding;

        // VALUES ?queryVec { 0 } . ?article :date ?date ; :vec ?vec ; :title ?title
        let patterns = vec![
            Pattern::Values {
                vars: vec![VarId(9)],
                rows: vec![vec![Binding::lit(FlakeValue::Long(0), Sid::new(2, "long"))]],
            },
            Pattern::Triple(make_pattern(VarId(0), "date", VarId(1))),
            Pattern::Triple(make_pattern(VarId(0), "vec", VarId(2))),
            Pattern::Triple(make_pattern(VarId(0), "title", VarId(3))),
        ];

        let op = build_where_operators(&patterns, None).unwrap();
        let plan = op.describe();
        let ops = plan_ops(&plan);

        assert_eq!(
            ops.first(),
            Some(&"ValuesOperator"),
            "disconnected VALUES must stay above the star, not seed it: {ops:?}"
        );
        assert_eq!(
            ops.last(),
            Some(&"DatasetOperator"),
            "the star should still drive its own scan: {ops:?}"
        );
    }

    #[test]
    fn test_collects_and_reorders_triples_across_safe_filter_boundary_with_stats() {
        // Roughly matches the user's SPARQL shape:
        //   ?score :hasScore ?scoreV .
        //   FILTER(?scoreV > 0.4)
        //   ?score :refersInstance ?concept .
        //   ?concept :notation "LVL1" .
        //
        // The key expectation: we can treat (Triple + FILTER + Triple + Triple) as a single block
        // and reorder the triples (with stats) to start from the most selective predicate ("notation").
        let score = VarId(0);
        let score_v = VarId(1);
        let concept = VarId(2);

        let patterns = vec![
            Pattern::Triple(make_pattern(score, "hasScore", score_v)),
            Pattern::Filter(Expression::gt(
                Expression::Var(score_v),
                Expression::Const(FlakeValue::Double(0.4)),
            )),
            Pattern::Triple(TriplePattern::new(
                Ref::Var(score),
                Ref::Sid(Sid::new(100, "refersInstance")),
                Term::Var(concept),
            )),
            Pattern::Triple(TriplePattern::new(
                Ref::Var(concept),
                Ref::Sid(Sid::new(100, "notation")),
                Term::Value(FlakeValue::String("LVL1".to_string())),
            )),
        ];

        let block = collect_inner_join_block(&patterns, 0, false);
        assert_eq!(
            block.end_index,
            patterns.len(),
            "block should consume all patterns"
        );
        assert_eq!(block.values.len(), 0, "expected 0 VALUES in the block");
        assert_eq!(block.binds.len(), 0, "expected 0 BINDs in the block");
        assert_eq!(block.triples.len(), 3, "expected 3 triples in the block");
        assert_eq!(block.filters.len(), 1, "expected 1 filter in the block");

        // Stats: make "notation" look far more selective than the score predicates.
        let mut stats = StatsView::default();
        stats.properties.insert(
            Sid::new(100, "notation"),
            PropertyStatData {
                count: 1_000_000,
                ndv_values: 1_000_000, // selectivity ~ 1
                ndv_subjects: 1_000_000,
            },
        );
        stats.properties.insert(
            Sid::new(100, "hasScore"),
            PropertyStatData {
                count: 1_000_000_000, // very unselective property scan
                ndv_values: 900_000_000,
                ndv_subjects: 900_000_000,
            },
        );
        stats.properties.insert(
            Sid::new(100, "refersInstance"),
            PropertyStatData {
                count: 800_000_000, // unselective property scan
                ndv_values: 700_000_000,
                ndv_subjects: 700_000_000,
            },
        );

        let as_patterns: Vec<Pattern> = block.triples.into_iter().map(Pattern::Triple).collect();
        let ordered = crate::planner::reorder_patterns(&as_patterns, Some(&stats), &HashSet::new());
        let first_triple = ordered[0]
            .as_triple()
            .expect("first reordered pattern should be a triple");
        let first_pred = first_triple.p.as_sid().expect("predicate should be Sid");
        assert_eq!(
            &*first_pred.name, "notation",
            "expected optimizer to start from the most selective triple"
        );
    }

    #[test]
    fn test_collect_block_includes_values_and_marks_filter_safe() {
        use crate::binding::Binding;

        // VALUES ?x { 1 } . FILTER(?x = 1) . ?s :p ?x
        let patterns = vec![
            Pattern::Values {
                vars: vec![VarId(0)],
                rows: vec![vec![Binding::lit(FlakeValue::Long(1), Sid::new(2, "long"))]],
            },
            Pattern::Filter(Expression::eq(
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::Long(1)),
            )),
            Pattern::Triple(TriplePattern::new(
                Ref::Var(VarId(1)),
                Ref::Sid(Sid::new(100, "p")),
                Term::Var(VarId(0)),
            )),
        ];

        let block = collect_inner_join_block(&patterns, 0, false);
        assert_eq!(block.end_index, patterns.len());
        assert_eq!(block.values.len(), 1, "VALUES should be included in block");
        assert_eq!(block.binds.len(), 0, "expected 0 BINDs in the block");
        assert_eq!(block.triples.len(), 1);
        assert_eq!(
            block.filters.len(),
            1,
            "FILTER referencing VALUES var should be safe"
        );
    }

    #[test]
    fn test_collect_block_includes_safe_bind() {
        // ?s :age ?age . BIND(?age + 1 AS ?age2) . FILTER(?age2 > 0)
        //
        // BIND is "safe" here because ?age is bound by the preceding triple in original order.
        let patterns = vec![
            Pattern::Triple(make_pattern(VarId(0), "age", VarId(1))),
            Pattern::Bind {
                var: VarId(2),
                expr: Expression::add(
                    Expression::Var(VarId(1)),
                    Expression::Const(FlakeValue::Long(1)),
                ),
            },
            Pattern::Filter(Expression::gt(
                Expression::Var(VarId(2)),
                Expression::Const(FlakeValue::Long(0)),
            )),
        ];

        let block = collect_inner_join_block(&patterns, 0, false);
        assert_eq!(block.end_index, patterns.len());
        assert_eq!(block.values.len(), 0);
        assert_eq!(block.triples.len(), 1);
        assert_eq!(
            block.binds.len(),
            1,
            "expected BIND to be included in inner-join block"
        );
        assert_eq!(block.filters.len(), 1);
    }

    #[test]
    fn test_build_where_operators_filter_before_triple_allowed() {
        // FILTER at position 0 is now allowed with empty seed support
        let patterns = vec![
            Pattern::Filter(Expression::eq(
                Expression::Const(FlakeValue::Long(1)),
                Expression::Const(FlakeValue::Long(1)),
            )),
            Pattern::Triple(make_pattern(VarId(0), "name", VarId(1))),
        ];

        let result = build_where_operators(&patterns, None);
        // Now succeeds - empty seed provides initial solution
        assert!(result.is_ok());
    }

    #[test]
    fn test_values_pattern_builds() {
        use crate::binding::Binding;

        // VALUES at position 0 should work
        // xsd:long is namespace code 2
        let patterns = vec![Pattern::Values {
            vars: vec![VarId(0)],
            rows: vec![vec![Binding::lit(
                FlakeValue::Long(42),
                Sid::new(2, "long"),
            )]],
        }];
        let result = build_where_operators(&patterns, None);
        assert!(result.is_ok());

        let op = result.unwrap();
        // Schema should include the VALUES var
        assert_eq!(op.schema(), &[VarId(0)]);
    }

    #[test]
    fn test_bind_pattern_builds() {
        // BIND at position 0 should work
        let patterns = vec![Pattern::Bind {
            var: VarId(0),
            expr: Expression::Const(FlakeValue::Long(42)),
        }];
        let result = build_where_operators(&patterns, None);
        assert!(result.is_ok());

        let op = result.unwrap();
        // Schema should include the BIND var
        assert_eq!(op.schema(), &[VarId(0)]);
    }

    #[test]
    fn test_union_pattern_builds() {
        // UNION at position 0 should work
        let patterns = vec![Pattern::Union(vec![
            vec![Pattern::Triple(make_pattern(VarId(0), "name", VarId(1)))],
            vec![Pattern::Triple(make_pattern(VarId(0), "email", VarId(2)))],
        ])];
        let result = build_where_operators(&patterns, None);
        assert!(result.is_ok());

        let op = result.unwrap();
        // Unified schema should have all vars: ?0, ?1, ?2
        assert_eq!(op.schema().len(), 3);
    }

    #[test]
    fn test_values_then_triple_pattern() {
        use crate::binding::Binding;

        // VALUES followed by triple pattern
        // xsd:long is namespace code 2
        let patterns = vec![
            Pattern::Values {
                vars: vec![VarId(0)],
                rows: vec![
                    vec![Binding::lit(FlakeValue::Long(1), Sid::new(2, "long"))],
                    vec![Binding::lit(FlakeValue::Long(2), Sid::new(2, "long"))],
                ],
            },
            Pattern::Triple(make_pattern(VarId(0), "name", VarId(1))),
        ];
        let result = build_where_operators(&patterns, None);
        assert!(result.is_ok());

        let op = result.unwrap();
        // Schema should have both vars
        assert_eq!(op.schema(), &[VarId(0), VarId(1)]);
    }

    #[test]
    fn test_empty_operator_schema() {
        use crate::seed::EmptyOperator;

        let op = EmptyOperator::new();
        // EmptyOperator has empty schema
        assert_eq!(op.schema().len(), 0);
        assert_eq!(op.estimated_rows(), Some(1));
    }

    /// Regression: PropertyJoinOperator must be used even when object bounds are
    /// non-empty (bounds are applied per-predicate inside the property-join scan).
    /// Previously, `build_triple_operators` fell back to NestedLoopJoin whenever
    /// `object_bounds` was non-empty, causing 1000x+ slowdowns on vector queries
    /// with FILTER clauses.
    #[test]
    fn test_property_join_used_with_object_bounds() {
        use fluree_db_core::ObjectBounds;

        let tp1 = make_pattern(VarId(0), "date", VarId(1));
        let tp2 = make_pattern(VarId(0), "vec", VarId(2));
        let triples = vec![tp1, tp2];

        // Non-empty bounds on one of the object variables
        let mut bounds = HashMap::new();
        bounds.insert(
            VarId(1),
            ObjectBounds {
                lower: Some((FlakeValue::String("2026-01-01".to_string()), true)),
                upper: None,
                term_predicate: None,
                term_subject: None,
                term_object: None,
                temporal_string_ordering: true,
                string_datatype: None,
            },
        );

        let op = build_triple_operators(None, &triples, &bounds).unwrap();

        // PropertyJoinOperator schema is [subject, obj1, obj2] in declaration order.
        // If NestedLoopJoin were used instead, all three vars would still appear but
        // the operator would be a chain rather than a single PropertyJoinOperator.
        assert_eq!(
            op.schema(),
            &[VarId(0), VarId(1), VarId(2)],
            "PropertyJoinOperator should be used (schema = [subject, obj1, obj2])"
        );
    }

    /// `?0 rdf:type <C> . ?0 <tag> ?1` — a bound-object-anchored star whose
    /// object var nothing downstream reads. This is the shape from #1700.
    fn anchored_star() -> Vec<Pattern> {
        vec![
            Pattern::Triple(TriplePattern::new(
                Ref::Var(VarId(0)),
                Ref::Iri(Arc::from(fluree_vocab::rdf::TYPE)),
                Term::Iri(Arc::from("http://ex/C")),
            )),
            Pattern::Triple(TriplePattern::new(
                Ref::Var(VarId(0)),
                Ref::Iri(Arc::from("http://ex/tag")),
                Term::Var(VarId(1)),
            )),
        ]
    }

    fn plan_anchored_star(where_dedup_safe: bool) -> BoxedOperator {
        // Only the subject survives the WHERE stage — exactly what
        // `COUNT(*)` / `SELECT ?s` / `SELECT DISTINCT ?s` all request.
        let needed: HashSet<VarId> = [VarId(0)].into_iter().collect();
        super::build_where_operators_with_needed(
            &anchored_star(),
            None,
            &needed,
            &[],
            where_dedup_safe,
            Some(&[VarId(0)]),
            &crate::temporal_mode::PlanningContext::current(),
        )
        .expect("plan anchored star")
    }

    /// Regression (#1700): demoting a variable-object predicate to an
    /// existence-only semijoin drops a subject's extra objects, so the WHERE
    /// stage emits one row per subject instead of one row per solution. That is
    /// a set operation and it is licensed only by `where_dedup_safe`. Without
    /// the license the object var must stay in the schema so the block produces
    /// its full cartesian product.
    #[test]
    fn test_property_join_keeps_object_var_when_multiplicity_is_observable() {
        let op = plan_anchored_star(false);
        assert!(
            op.schema().contains(&VarId(1)),
            "object var must survive when downstream can observe row \
             multiplicity — pruning it collapses N objects to one row and \
             turns COUNT(*) into a distinct-subject count; schema was {:?}",
            op.schema()
        );
    }

    /// The other direction: the fix must narrow the pruning, not disable it. A
    /// dedup-safe consumer (`SELECT DISTINCT ?s`, `COUNT(DISTINCT ?s)`) cannot
    /// observe the multiplicity, so the existence-only demotion must still fire
    /// and keep the object column out of the schema.
    #[test]
    fn test_property_join_still_prunes_object_var_when_dedup_safe() {
        let op = plan_anchored_star(true);
        assert_eq!(
            op.schema(),
            &[VarId(0)],
            "a dedup-safe consumer must still get the pruned, existence-only \
             plan — otherwise the fix is a blanket disable"
        );
    }

    /// Verify that `build_where_operators` uses PropertyJoinOperator for a multi-property
    /// pattern with a FILTER that produces object bounds.
    #[test]
    fn test_where_operators_property_join_with_filter_bounds() {
        // Pattern: ?s :date ?date . ?s :vec ?vec . FILTER(?date >= "2026-01-01")
        // This should use PropertyJoinOperator (with bounds on ?date pushed into its
        // per-predicate scan) rather than falling back to NestedLoopJoin.
        let patterns = vec![
            Pattern::Triple(make_pattern(VarId(0), "date", VarId(1))),
            Pattern::Triple(make_pattern(VarId(0), "vec", VarId(2))),
            Pattern::Filter(Expression::ge(
                Expression::Var(VarId(1)),
                Expression::Const(FlakeValue::String("2026-01-01".to_string())),
            )),
        ];

        let result = build_where_operators(&patterns, None);
        assert!(result.is_ok(), "should build successfully");

        let op = result.unwrap();
        // All three variables should be in the schema
        let schema = op.schema();
        assert!(schema.contains(&VarId(0)), "subject var present");
        assert!(schema.contains(&VarId(1)), "date var present");
        assert!(schema.contains(&VarId(2)), "vec var present");
    }

    #[test]
    fn test_build_scan_or_join_first_pattern() {
        let tp = make_pattern(VarId(0), "name", VarId(1));
        let bounds = HashMap::new();

        let op: BoxedOperator = build_scan_or_join(
            None,
            &tp,
            &bounds,
            Vec::new(),
            None,
            EmitMask::ALL,
            &[],
            &crate::temporal_mode::PlanningContext::current(),
            &HashJoinPlanner::new(None),
        );

        assert_eq!(op.schema(), &[VarId(0), VarId(1)]);
    }

    #[test]
    fn test_build_scan_or_join_with_left() {
        let tp1 = make_pattern(VarId(0), "name", VarId(1));
        let tp2 = make_pattern(VarId(0), "age", VarId(2));
        let bounds = HashMap::new();

        let first: BoxedOperator = build_scan_or_join(
            None,
            &tp1,
            &bounds,
            Vec::new(),
            None,
            EmitMask::ALL,
            &[],
            &crate::temporal_mode::PlanningContext::current(),
            &HashJoinPlanner::new(None),
        );
        let second = build_scan_or_join(
            Some(first),
            &tp2,
            &bounds,
            Vec::new(),
            None,
            EmitMask::ALL,
            &[],
            &crate::temporal_mode::PlanningContext::current(),
            &HashJoinPlanner::new(None),
        );

        // Schema should include all vars from both patterns
        assert_eq!(second.schema().len(), 3);
        assert!(second.schema().contains(&VarId(0)));
        assert!(second.schema().contains(&VarId(1)));
        assert!(second.schema().contains(&VarId(2)));
    }

    // ========================================================================
    // Filter optimization tests - Phase 1: dependency-based filter injection
    // ========================================================================

    #[test]
    fn test_filter_before_triple_collected_in_block() {
        // FILTER(?x > 0) . ?s :p ?x
        // Filter references ?x which is bound by the subsequent triple.
        // The filter should be collected and applied after ?x is bound.
        let patterns = vec![
            Pattern::Filter(Expression::gt(
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::Long(0)),
            )),
            Pattern::Triple(make_pattern(VarId(1), "value", VarId(0))),
        ];

        let block = collect_inner_join_block(&patterns, 0, false);
        assert_eq!(block.end_index, 2, "should consume both filter and triple");
        assert_eq!(block.filters.len(), 1, "should include the filter");
        assert_eq!(block.triples.len(), 1, "should include the triple");
    }

    #[test]
    fn test_filter_referencing_later_pattern_vars() {
        // ?s :age ?age . FILTER(?age > 18 AND ?name != "") . ?s :name ?name
        // Filter references both ?age (already bound) and ?name (bound later).
        // All patterns should be collected in the same block.
        let age = VarId(0);
        let name = VarId(1);
        let s = VarId(2);

        let patterns = vec![
            Pattern::Triple(make_pattern(s, "age", age)),
            Pattern::Filter(Expression::and(vec![
                Expression::gt(
                    Expression::Var(age),
                    Expression::Const(FlakeValue::Long(18)),
                ),
                Expression::ne(
                    Expression::Var(name),
                    Expression::Const(FlakeValue::String(String::new())),
                ),
            ])),
            Pattern::Triple(make_pattern(s, "name", name)),
        ];

        let block = collect_inner_join_block(&patterns, 0, false);
        assert_eq!(
            block.end_index,
            patterns.len(),
            "should consume all patterns"
        );
        assert_eq!(block.triples.len(), 2, "should include both triples");
        assert_eq!(block.filters.len(), 1, "should include the filter");
    }

    #[test]
    fn test_filter_only_patterns_are_collected() {
        // Multiple filters before any triple - all should be collected
        let patterns = vec![
            Pattern::Filter(Expression::gt(
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::Long(0)),
            )),
            Pattern::Filter(Expression::lt(
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::Long(100)),
            )),
            Pattern::Triple(make_pattern(VarId(1), "value", VarId(0))),
        ];

        let block = collect_inner_join_block(&patterns, 0, false);
        assert_eq!(block.end_index, 3, "should consume all patterns");
        assert_eq!(block.filters.len(), 2, "should include both filters");
        assert_eq!(block.triples.len(), 1, "should include the triple");
    }

    #[test]
    fn test_build_operators_filter_before_triple_is_valid() {
        // FILTER(?x > 18) before the triple that binds ?x should now succeed
        let patterns = vec![
            Pattern::Filter(Expression::gt(
                Expression::Var(VarId(0)),
                Expression::Const(FlakeValue::Long(18)),
            )),
            Pattern::Triple(make_pattern(VarId(1), "age", VarId(0))),
        ];

        let result = build_where_operators(&patterns, None);
        assert!(
            result.is_ok(),
            "Filter before its bound variable should be allowed: {:?}",
            result.err()
        );
    }

    #[test]
    fn test_filter_with_multiple_unbound_vars_collected() {
        // FILTER(?x > ?y) where both vars are bound by later triples
        let x = VarId(0);
        let y = VarId(1);
        let s = VarId(2);

        let patterns = vec![
            Pattern::Filter(Expression::gt(Expression::Var(x), Expression::Var(y))),
            Pattern::Triple(make_pattern(s, "valueX", x)),
            Pattern::Triple(make_pattern(s, "valueY", y)),
        ];

        let block = collect_inner_join_block(&patterns, 0, false);
        assert_eq!(
            block.end_index,
            patterns.len(),
            "should consume all patterns"
        );
        assert_eq!(block.filters.len(), 1);
        assert_eq!(block.triples.len(), 2);

        // Verify the operator tree builds successfully
        let result = build_where_operators(&patterns, None);
        assert!(
            result.is_ok(),
            "Should build successfully: {:?}",
            result.err()
        );
    }

    // =========================================================================
    // Generalized reordering integration tests
    // =========================================================================

    #[test]
    fn test_build_operators_with_union_builds_successfully() {
        // Triple followed by UNION should build successfully
        let patterns = vec![
            Pattern::Triple(make_pattern(VarId(0), "name", VarId(1))),
            Pattern::Union(vec![
                vec![Pattern::Triple(make_pattern(VarId(0), "type", VarId(2)))],
                vec![Pattern::Triple(make_pattern(VarId(0), "class", VarId(3)))],
            ]),
        ];

        let result = build_where_operators(&patterns, None);
        assert!(result.is_ok(), "Should build: {:?}", result.err());

        let op = result.unwrap();
        assert!(op.schema().contains(&VarId(0)));
    }

    #[test]
    fn test_build_operators_optional_after_triples() {
        // OPTIONAL should work after triple patterns
        let patterns = vec![
            Pattern::Triple(make_pattern(VarId(0), "name", VarId(1))),
            Pattern::Triple(make_pattern(VarId(0), "age", VarId(2))),
            Pattern::Optional(vec![Pattern::Triple(make_pattern(
                VarId(0),
                "email",
                VarId(3),
            ))]),
        ];

        let result = build_where_operators(&patterns, None);
        assert!(result.is_ok(), "Should build: {:?}", result.err());

        let op = result.unwrap();
        let schema = op.schema();
        assert!(schema.contains(&VarId(0)), "subject var present");
        assert!(schema.contains(&VarId(1)), "name var present");
        assert!(schema.contains(&VarId(2)), "age var present");
        assert!(
            schema.contains(&VarId(3)),
            "email var from OPTIONAL present"
        );
    }

    #[test]
    fn test_property_join_width_score_counts_same_subject_optionals_partially() {
        let s = VarId(0);
        let required = vec![
            make_pattern(s, "name", VarId(1)),
            make_pattern(s, "amount", VarId(2)),
            make_pattern(s, "stage", VarId(3)),
        ];
        let trailing = vec![
            Pattern::Optional(vec![Pattern::Triple(make_pattern(
                s,
                "probability",
                VarId(4),
            ))]),
            Pattern::Optional(vec![Pattern::Triple(make_pattern(s, "closedAt", VarId(5)))]),
        ];

        let (score, optional_bonus) = property_join_width_score(&required, &trailing);
        assert_eq!(optional_bonus, 1.0);
        assert_eq!(score, 4.0);
        assert!(score > PROPERTY_JOIN_MIN_WIDTH_SCORE);
    }

    #[test]
    fn test_property_join_plan_rejects_unanchored_exact_width_threshold() {
        let s = VarId(0);
        let triples = vec![
            make_pattern(s, "type", VarId(1)),
            make_pattern(s, "text", VarId(2)),
            make_pattern(s, "vector", VarId(3)),
        ];
        let patterns: Vec<Pattern> = triples.iter().cloned().map(Pattern::Triple).collect();

        let (decision, _tail) =
            analyze_property_join_plan(&patterns, patterns.len(), &triples, &HashMap::new(), false);

        assert_eq!(decision.width_score, PROPERTY_JOIN_MIN_WIDTH_SCORE);
        assert!(decision.meets_width_threshold);
        assert!(!decision.has_selective_anchor);
        assert!(!decision.can_property_join);
    }

    #[test]
    fn test_property_join_plan_accepts_anchored_exact_width_threshold() {
        let s = VarId(0);
        let triples = vec![
            TriplePattern::new(
                Ref::Var(s),
                Ref::Sid(Sid::new(100, "type")),
                Term::Sid(Sid::new(100, "Product")),
            ),
            make_pattern(s, "text", VarId(2)),
            make_pattern(s, "vector", VarId(3)),
        ];
        let patterns: Vec<Pattern> = triples.iter().cloned().map(Pattern::Triple).collect();

        let (decision, _tail) =
            analyze_property_join_plan(&patterns, patterns.len(), &triples, &HashMap::new(), false);

        assert_eq!(decision.width_score, PROPERTY_JOIN_MIN_WIDTH_SCORE);
        assert!(decision.meets_width_threshold);
        assert!(decision.has_selective_anchor);
        assert!(decision.can_property_join);
    }

    #[test]
    fn test_property_join_width_score_ignores_non_star_optional_shapes() {
        let s = VarId(0);
        let required = vec![
            make_pattern(s, "name", VarId(1)),
            make_pattern(s, "amount", VarId(2)),
        ];
        let trailing = vec![Pattern::Optional(vec![Pattern::Triple(
            TriplePattern::new(
                Ref::Var(VarId(9)),
                Ref::Sid(Sid::new(100, "other")),
                Term::Var(VarId(10)),
            ),
        )])];

        let (score, optional_bonus) = property_join_width_score(&required, &trailing);
        assert_eq!(optional_bonus, 0.0);
        assert_eq!(score, 2.0);
        assert!(score <= PROPERTY_JOIN_MIN_WIDTH_SCORE);
    }

    #[test]
    fn test_collect_property_join_tail_fuses_simple_optionals_and_required_filter() {
        let s = VarId(0);
        let required = vec![
            make_pattern(s, "name", VarId(1)),
            make_pattern(s, "amount", VarId(2)),
            make_pattern(s, "stage", VarId(3)),
        ];
        let patterns = vec![
            Pattern::Optional(vec![Pattern::Triple(make_pattern(
                s,
                "probability",
                VarId(4),
            ))]),
            Pattern::Optional(vec![Pattern::Triple(make_pattern(s, "closedAt", VarId(5)))]),
            Pattern::Filter(Expression::not(Expression::Call {
                func: crate::ir::Function::StrStarts,
                args: vec![
                    Expression::Call {
                        func: crate::ir::Function::Str,
                        args: vec![Expression::Var(VarId(3))],
                    },
                    Expression::Const(FlakeValue::String("Closed".to_string())),
                ],
            })),
        ];

        let tail = collect_property_join_tail(&patterns, 0, &required);
        assert_eq!(tail.end_index, patterns.len());
        assert_eq!(tail.optional_triples.len(), 2);
        assert_eq!(tail.filters.len(), 1);
    }

    #[test]
    fn test_fast_path_triple_only_unchanged() {
        // Triple-only patterns should work identically to before
        // (reorder_patterns handles all pattern types uniformly)
        let patterns = vec![
            Pattern::Triple(make_pattern(VarId(0), "name", VarId(1))),
            Pattern::Triple(make_pattern(VarId(0), "age", VarId(2))),
            Pattern::Filter(Expression::gt(
                Expression::Var(VarId(2)),
                Expression::Const(FlakeValue::Long(18)),
            )),
        ];

        let result = build_where_operators(&patterns, None);
        assert!(result.is_ok(), "Should build: {:?}", result.err());

        let op = result.unwrap();
        assert!(op.schema().contains(&VarId(0)));
        assert!(op.schema().contains(&VarId(1)));
        assert!(op.schema().contains(&VarId(2)));
    }

    #[test]
    fn test_property_join_still_works_with_compound_patterns_elsewhere() {
        // When compound patterns exist but triples still qualify for property join,
        // the fast path should detect property join within the triple block.
        let patterns = vec![
            Pattern::Triple(make_pattern(VarId(0), "date", VarId(1))),
            Pattern::Triple(make_pattern(VarId(0), "vec", VarId(2))),
            Pattern::Optional(vec![Pattern::Triple(make_pattern(
                VarId(0),
                "email",
                VarId(3),
            ))]),
        ];

        let result = build_where_operators(&patterns, None);
        assert!(result.is_ok(), "Should build: {:?}", result.err());

        let op = result.unwrap();
        let schema = op.schema();
        assert!(schema.contains(&VarId(0)));
        assert!(schema.contains(&VarId(1)));
        assert!(schema.contains(&VarId(2)));
    }

    #[test]
    fn test_build_operators_minus_after_triple() {
        // MINUS after a triple should work
        let patterns = vec![
            Pattern::Triple(make_pattern(VarId(0), "name", VarId(1))),
            Pattern::Minus(vec![Pattern::Triple(make_pattern(
                VarId(0),
                "deleted",
                VarId(2),
            ))]),
        ];

        let result = build_where_operators(&patterns, None);
        assert!(result.is_ok(), "Should build: {:?}", result.err());
    }

    #[test]
    fn test_build_operators_exists_after_triple() {
        // EXISTS after a triple should work
        let patterns = vec![
            Pattern::Triple(make_pattern(VarId(0), "name", VarId(1))),
            Pattern::Exists(vec![Pattern::Triple(make_pattern(
                VarId(0),
                "verified",
                VarId(2),
            ))]),
        ];

        let result = build_where_operators(&patterns, None);
        assert!(result.is_ok(), "Should build: {:?}", result.err());
    }

    #[test]
    fn test_build_operators_complex_mix() {
        // Complex mix: Triple, UNION, Triple, MINUS, OPTIONAL
        let patterns = vec![
            Pattern::Triple(make_pattern(VarId(0), "name", VarId(1))),
            Pattern::Union(vec![
                vec![Pattern::Triple(make_pattern(VarId(0), "type", VarId(2)))],
                vec![Pattern::Triple(make_pattern(VarId(0), "class", VarId(3)))],
            ]),
            Pattern::Triple(make_pattern(VarId(0), "age", VarId(4))),
            Pattern::Minus(vec![Pattern::Triple(make_pattern(
                VarId(0),
                "deleted",
                VarId(5),
            ))]),
            Pattern::Optional(vec![Pattern::Triple(make_pattern(
                VarId(0),
                "email",
                VarId(6),
            ))]),
        ];

        let result = build_where_operators(&patterns, None);
        assert!(
            result.is_ok(),
            "Complex mix should build: {:?}",
            result.err()
        );

        let op = result.unwrap();
        let schema = op.schema();
        assert!(schema.contains(&VarId(0)));
        assert!(schema.contains(&VarId(1)));
    }

    #[test]
    fn test_bind_with_post_filter_builds_successfully() {
        // ?s :age ?x . BIND(?x + 10 AS ?y) . FILTER(?y > 25)
        // The filter depends on ?y which is the BIND output.
        // It should be fused into the BindOperator.
        let patterns = vec![
            Pattern::Triple(make_pattern(VarId(0), "age", VarId(1))),
            Pattern::Bind {
                var: VarId(2),
                expr: Expression::add(
                    Expression::Var(VarId(1)),
                    Expression::Const(FlakeValue::Long(10)),
                ),
            },
            Pattern::Filter(Expression::gt(
                Expression::Var(VarId(2)),
                Expression::Const(FlakeValue::Long(25)),
            )),
        ];

        let result = build_where_operators(&patterns, None);
        assert!(
            result.is_ok(),
            "BIND + post-BIND FILTER should build: {:?}",
            result.err()
        );

        let op = result.unwrap();
        let schema = op.schema();
        assert!(schema.contains(&VarId(0)), "subject var present");
        assert!(schema.contains(&VarId(1)), "?x var present");
        assert!(schema.contains(&VarId(2)), "?y (BIND output) var present");
    }

    // ========================================================================
    // Inline operator tests — verify that build_inline_ops produces the right
    // sequence of InlineOperator values for representative scenarios.
    // ========================================================================

    /// Helper: build a BindPattern from a var and expression.
    fn make_bind(var: VarId, expr: Expression) -> BindPattern {
        let required_vars = expr.referenced_vars().into_iter().collect();
        BindPattern {
            required_vars,
            var,
            expr,
        }
    }

    #[test]
    fn test_inline_filter_on_single_triple() {
        // ?s :age ?age . FILTER(?age > 18)
        // The filter's required var (?age) is bound by the triple,
        // so it should be inlined.
        let age = VarId(1);
        let filter_expr = Expression::gt(
            Expression::Var(age),
            Expression::Const(FlakeValue::Long(18)),
        );
        let available: HashSet<VarId> = [VarId(0), age].into();

        let (ops, remaining_binds, remaining_filters) = build_inline_ops(
            Vec::new(),
            vec![FilterPattern::new(0, filter_expr.clone())],
            Settled::all(available),
            &[],
        );

        assert_eq!(ops.len(), 1, "filter should be inlined");
        assert!(
            matches!(&ops[0], InlineOperator::Filter(_)),
            "should be a Filter"
        );
        assert!(remaining_binds.is_empty());
        assert!(remaining_filters.is_empty());
    }

    #[test]
    fn filter_on_an_unsettled_var_runs_a_guarded_copy_once() {
        // BIND(… AS ?t) . ?t :val ?v . FILTER(?t > 18): the triple can still
        // bind ?t where the BIND errored, so the filter waits for it, and a
        // `!BOUND(?t) || filter` copy prunes the rows that do bind ?t now.
        let t = VarId(1);
        let filter_expr =
            Expression::gt(Expression::Var(t), Expression::Const(FlakeValue::Long(18)));
        let guarded = Expression::or(vec![
            Expression::not(Expression::call(Function::Bound, vec![Expression::Var(t)])),
            filter_expr.clone(),
        ]);
        let settled = Settled {
            bound: [VarId(0), t].into(),
            unsettled: [t].into(),
        };

        let (ready, pending) = partition_eligible_filters(
            vec![FilterPattern::new(0, filter_expr.clone())],
            &settled,
            &[],
        );
        assert_eq!(format!("{ready:?}"), format!("{:?}", [&guarded]));
        assert_eq!(pending.len(), 1, "the filter itself still waits");

        let (ready, pending) = partition_eligible_filters(pending, &settled, &[]);
        assert!(ready.is_empty(), "the copy is placed once: {ready:?}");

        let (ready, pending) =
            partition_eligible_filters(pending, &Settled::all(settled.bound.clone()), &[]);
        assert_eq!(format!("{ready:?}"), format!("{:?}", [&filter_expr]));
        assert!(pending.is_empty());
    }

    #[test]
    fn filter_that_differs_per_evaluation_gets_no_guarded_copy() {
        let t = VarId(1);
        let filter_expr = Expression::lt(
            Expression::call(Function::Rand, Vec::new()),
            Expression::Var(t),
        );
        let settled = Settled {
            bound: [t].into(),
            unsettled: [t].into(),
        };
        let (ready, pending) =
            partition_eligible_filters(vec![FilterPattern::new(0, filter_expr)], &settled, &[]);
        assert!(ready.is_empty(), "{ready:?}");
        assert_eq!(pending.len(), 1);
    }

    #[test]
    fn test_inline_bind_on_single_triple() {
        // ?s :age ?age . BIND(?age + 1 AS ?age2)
        // The bind's required var (?age) is bound by the triple,
        // so it should be inlined.
        let age = VarId(1);
        let age2 = VarId(2);
        let bind_expr =
            Expression::add(Expression::Var(age), Expression::Const(FlakeValue::Long(1)));
        let available: HashSet<VarId> = [VarId(0), age].into();

        let (ops, remaining_binds, remaining_filters) = build_inline_ops(
            vec![make_bind(age2, bind_expr)],
            Vec::new(),
            Settled::all(available),
            &[],
        );

        assert_eq!(ops.len(), 1, "bind should be inlined");
        assert!(
            matches!(&ops[0], InlineOperator::Bind { var, .. } if *var == age2),
            "should be a Bind targeting ?age2"
        );
        assert!(remaining_binds.is_empty());
        assert!(remaining_filters.is_empty());
    }

    #[test]
    fn test_inline_bind_unlocks_filter() {
        // ?s :age ?age . BIND(?age + 10 AS ?y) . FILTER(?y > 25)
        // The bind is eligible (depends on ?age), and the filter depends on ?y
        // which isn't available until the bind executes. Both should be inlined,
        // with the filter after the bind.
        let age = VarId(1);
        let y = VarId(2);
        let bind_expr = Expression::add(
            Expression::Var(age),
            Expression::Const(FlakeValue::Long(10)),
        );
        let filter_expr =
            Expression::gt(Expression::Var(y), Expression::Const(FlakeValue::Long(25)));
        let available: HashSet<VarId> = [VarId(0), age].into();

        let (ops, remaining_binds, remaining_filters) = build_inline_ops(
            vec![make_bind(y, bind_expr)],
            vec![FilterPattern::new(0, filter_expr)],
            Settled::all(available),
            &[],
        );

        assert_eq!(ops.len(), 2, "bind + unlocked filter should be inlined");
        assert!(
            matches!(&ops[0], InlineOperator::Bind { var, .. } if *var == y),
            "bind should come first"
        );
        assert!(
            matches!(&ops[1], InlineOperator::Filter(_)),
            "filter should follow the bind that unlocked it"
        );
        assert!(remaining_binds.is_empty());
        assert!(remaining_filters.is_empty());
    }

    #[test]
    fn test_inline_chained_binds() {
        // ?s :age ?age . BIND(?age + 1 AS ?a) . BIND(?a * 2 AS ?b)
        // ?b depends on ?a which depends on ?age. Both should be inlined
        // in dependency order.
        let age = VarId(1);
        let a = VarId(2);
        let b = VarId(3);
        let bind_a = make_bind(
            a,
            Expression::add(Expression::Var(age), Expression::Const(FlakeValue::Long(1))),
        );
        let bind_b = make_bind(
            b,
            Expression::mul(Expression::Var(a), Expression::Const(FlakeValue::Long(2))),
        );
        let available: HashSet<VarId> = [VarId(0), age].into();

        let (ops, remaining_binds, remaining_filters) = build_inline_ops(
            vec![bind_a, bind_b],
            Vec::new(),
            Settled::all(available),
            &[],
        );

        assert_eq!(ops.len(), 2, "both binds should be inlined");
        assert!(
            matches!(&ops[0], InlineOperator::Bind { var, .. } if *var == a),
            "?a should be first (no dependencies beyond ?age)"
        );
        assert!(
            matches!(&ops[1], InlineOperator::Bind { var, .. } if *var == b),
            "?b should be second (depends on ?a)"
        );
        assert!(remaining_binds.is_empty());
        assert!(remaining_filters.is_empty());
    }

    #[test]
    fn test_non_inlinable_bind_remains() {
        // ?s :age ?age . BIND(?name AS ?alias)
        // ?name is not in the available vars, so the bind can't be inlined.
        let name = VarId(3);
        let alias = VarId(4);
        let bind_expr = Expression::Var(name);
        let available: HashSet<VarId> = [VarId(0), VarId(1)].into();

        let (ops, remaining_binds, remaining_filters) = build_inline_ops(
            vec![make_bind(alias, bind_expr)],
            Vec::new(),
            Settled::all(available),
            &[],
        );

        assert!(ops.is_empty(), "nothing should be inlined");
        assert_eq!(remaining_binds.len(), 1, "bind should remain");
        assert!(remaining_filters.is_empty());
    }

    #[test]
    fn test_inline_filter_into_join() {
        // ?s :name ?name . ?s :age ?age . FILTER(?age > 18)
        // After the second triple, ?age is available, so the filter
        // should be inlined into the join operator.
        let s = VarId(0);
        let name = VarId(1);
        let age = VarId(2);

        let patterns = vec![
            Pattern::Triple(make_pattern(s, "name", name)),
            Pattern::Triple(make_pattern(s, "age", age)),
            Pattern::Filter(Expression::gt(
                Expression::Var(age),
                Expression::Const(FlakeValue::Long(18)),
            )),
        ];

        let op = build_where_operators(&patterns, None).unwrap();

        // The filter should be inlined into the join, not wrapped as a
        // separate FilterOperator. If it were a wrapper, the outermost
        // operator's schema would still contain the same vars, but the
        // schema should include ?s, ?name, ?age with no extra wrapper layer.
        let schema = op.schema();
        assert_eq!(schema.len(), 3);
        assert!(schema.contains(&s));
        assert!(schema.contains(&name));
        assert!(schema.contains(&age));
    }

    #[test]
    fn test_inline_bind_into_join() {
        // ?s :name ?name . ?s :age ?age . BIND(?age + 10 AS ?y)
        // After the second triple, ?age is available, so the bind should be
        // inlined into the join. The schema should include ?y without a
        // separate BindOperator wrapper.
        let s = VarId(0);
        let name = VarId(1);
        let age = VarId(2);
        let y = VarId(3);

        let patterns = vec![
            Pattern::Triple(make_pattern(s, "name", name)),
            Pattern::Triple(make_pattern(s, "age", age)),
            Pattern::Bind {
                var: y,
                expr: Expression::add(
                    Expression::Var(age),
                    Expression::Const(FlakeValue::Long(10)),
                ),
            },
        ];

        let op = build_where_operators(&patterns, None).unwrap();

        // ?y should appear in the schema — it was inlined into the join,
        // extending the join's output schema rather than requiring a
        // BindOperator wrapper.
        let schema = op.schema();
        assert_eq!(schema.len(), 4, "schema should have s, name, age, y");
        assert!(schema.contains(&s));
        assert!(schema.contains(&name));
        assert!(schema.contains(&age));
        assert!(schema.contains(&y));
    }

    #[test]
    fn test_inline_bind_into_scan_extends_schema() {
        // ?s :age ?age . BIND(?age + 10 AS ?y)
        // Single triple + bind: the bind should be inlined into the scan,
        // and the scan's schema should include ?y.
        let s = VarId(0);
        let age = VarId(1);
        let y = VarId(2);

        let patterns = vec![
            Pattern::Triple(make_pattern(s, "age", age)),
            Pattern::Bind {
                var: y,
                expr: Expression::add(
                    Expression::Var(age),
                    Expression::Const(FlakeValue::Long(10)),
                ),
            },
        ];

        let op = build_where_operators(&patterns, None).unwrap();

        // If the bind were a separate BindOperator, the top-level operator
        // would be a BindOperator wrapping a scan operator. But since it's
        // inlined, the scan operator itself has the extended schema.
        let schema = op.schema();
        assert_eq!(schema.len(), 3, "schema should have s, age, y");
        assert!(schema.contains(&s));
        assert!(schema.contains(&age));
        assert!(schema.contains(&y));
    }

    #[test]
    fn test_scan_index_hint_prefers_opst_for_prefix_filter() {
        let tp = TriplePattern::new(
            Ref::Var(VarId(0)),
            Ref::Sid(fluree_db_core::Sid::new(100, "name")),
            Term::Var(VarId(1)),
        );
        let filter = InlineOperator::Filter(PreparedBoolExpression::new(Expression::call(
            crate::ir::Function::StrStarts,
            vec![
                Expression::Var(VarId(1)),
                Expression::Const(FlakeValue::String("Ali".to_string())),
            ],
        )));

        let hint = scan_index_hint_for_triple(&tp, &[VarId(1)], &[filter]);
        assert_eq!(hint, Some(IndexType::Opst));
    }

    #[test]
    fn test_scan_index_hint_prefers_opst_for_str_wrapper_with_string_dtc() {
        let tp = TriplePattern {
            s: Ref::Var(VarId(0)),
            p: Ref::Sid(fluree_db_core::Sid::new(100, "name")),
            o: Term::Var(VarId(1)),
            dtc: Some(fluree_db_core::DatatypeConstraint::Explicit(
                fluree_db_core::Sid::new(
                    fluree_vocab::namespaces::XSD,
                    fluree_vocab::xsd_names::STRING,
                ),
            )),
        };
        let filter = InlineOperator::Filter(PreparedBoolExpression::new(Expression::call(
            crate::ir::Function::Regex,
            vec![
                Expression::call(crate::ir::Function::Str, vec![Expression::Var(VarId(1))]),
                Expression::Const(FlakeValue::String("^Ali".to_string())),
            ],
        )));

        let hint = scan_index_hint_for_triple(&tp, &[], &[filter]);
        assert_eq!(hint, Some(IndexType::Opst));
    }

    #[test]
    fn test_scan_index_hint_rejects_str_wrapper_without_string_dtc() {
        let tp = TriplePattern::new(
            Ref::Var(VarId(0)),
            Ref::Sid(fluree_db_core::Sid::new(100, "name")),
            Term::Var(VarId(1)),
        );
        let filter = InlineOperator::Filter(PreparedBoolExpression::new(Expression::call(
            crate::ir::Function::Regex,
            vec![
                Expression::call(crate::ir::Function::Str, vec![Expression::Var(VarId(1))]),
                Expression::Const(FlakeValue::String("^Ali".to_string())),
            ],
        )));

        let hint = scan_index_hint_for_triple(&tp, &[], &[filter]);
        assert_eq!(hint, None);
    }

    // ---------------------------------------------------------------------
    // Edge-annotation expansion — `f:reifiesObject` dtc propagation
    // ---------------------------------------------------------------------

    fn find_term_components(chain: &[Pattern]) -> &crate::ir::TermComponentsPattern {
        chain
            .iter()
            .find_map(|p| match p {
                Pattern::TermComponents(tc) => Some(tc),
                _ => None,
            })
            .expect("the link's term components must be present in chain")
    }

    fn unwrap_default_graph_source(p: &Pattern) -> &[Pattern] {
        match p {
            Pattern::DefaultGraphSource { patterns } => patterns,
            other => panic!("expected Pattern::DefaultGraphSource, got {other:?}"),
        }
    }

    #[test]
    fn expand_edge_annotation_keeps_explicit_dtc_on_the_term_object() {
        let xsd_string = fluree_db_core::DatatypeConstraint::Explicit(Sid::new(2, "string"));
        let edge = TriplePattern {
            s: Ref::Var(VarId(0)),
            p: Ref::Sid(Sid::new(100, "name")),
            o: Term::Value(FlakeValue::String("Alice".to_string())),
            dtc: Some(xsd_string.clone()),
        };
        let patterns = vec![Pattern::EdgeAnnotation {
            edge,
            annotation: Ref::Var(VarId(1)),
            body: Vec::new(),
            term: VarId(3),
        }];
        let expanded = expand_edge_annotation_patterns(&patterns);
        assert_eq!(
            expanded.len(),
            1,
            "expansion produces one DefaultGraphSource wrapper"
        );
        let chain = unwrap_default_graph_source(&expanded[0]);
        assert_eq!(
            find_term_components(chain).object,
            crate::ir::Component::Literal(FlakeValue::String("Alice".to_string()), xsd_string)
        );
    }

    #[test]
    fn expand_edge_annotation_keeps_the_lang_tag_on_the_term_object() {
        // Per-language disambiguation: a language-tagged literal on the base
        // edge must constrain the link's term by the same tag, or
        // same-lexical strings in different languages would cross-match.
        let lang_fr = fluree_db_core::DatatypeConstraint::LangTag(std::sync::Arc::from("fr"));
        let edge = TriplePattern {
            s: Ref::Var(VarId(0)),
            p: Ref::Sid(Sid::new(100, "label")),
            o: Term::Value(FlakeValue::String("chat".to_string())),
            dtc: Some(lang_fr.clone()),
        };
        let patterns = vec![Pattern::EdgeAnnotation {
            edge,
            annotation: Ref::Var(VarId(1)),
            body: Vec::new(),
            term: VarId(3),
        }];
        let expanded = expand_edge_annotation_patterns(&patterns);
        let chain = unwrap_default_graph_source(&expanded[0]);
        assert_eq!(
            find_term_components(chain).object,
            crate::ir::Component::Literal(FlakeValue::String("chat".to_string()), lang_fr)
        );
    }

    #[test]
    fn expand_edge_annotation_variable_object_stays_a_variable() {
        // Ref-object edge: the term's object joins the edge's variable.
        let edge = TriplePattern {
            s: Ref::Var(VarId(0)),
            p: Ref::Sid(Sid::new(100, "worksFor")),
            o: Term::Var(VarId(2)),
            dtc: None,
        };
        let patterns = vec![Pattern::EdgeAnnotation {
            edge,
            annotation: Ref::Var(VarId(1)),
            body: Vec::new(),
            term: VarId(3),
        }];
        let expanded = expand_edge_annotation_patterns(&patterns);
        let chain = unwrap_default_graph_source(&expanded[0]);
        assert_eq!(
            find_term_components(chain).object,
            crate::ir::Component::Var(VarId(2))
        );
    }

    // ---------------------------------------------------------------------
    // Edge-annotation expansion — sinking a body FILTER into the wrapper
    //
    // `collect_inner_join_block` stops at the `DefaultGraphSource` wrapper, so
    // a FILTER left outside it is in a block with no triples and
    // `extract_bounds_from_filters` can never see the body's object variable.
    // These pin *where the filter lands*, which is what decides whether the
    // threshold reaches the scan at all.
    // ---------------------------------------------------------------------

    /// `?s <knows> ?o {| <conf> ?c |}` — `?c` is `VarId(3)`, the reifier
    /// `VarId(1)`, `?s` `VarId(0)`, `?o` `VarId(2)`.
    fn annotated_hop(s: u16, ann: u16, o: u16, body_var: u16) -> Pattern {
        Pattern::EdgeAnnotation {
            edge: TriplePattern {
                s: Ref::Var(VarId(s)),
                p: Ref::Sid(Sid::new(100, "knows")),
                o: Term::Var(VarId(o)),
                dtc: None,
            },
            annotation: Ref::Var(VarId(ann)),
            body: vec![Pattern::Triple(TriplePattern::new(
                Ref::Var(VarId(ann)),
                Ref::Sid(Sid::new(100, "confidence")),
                Term::Var(VarId(body_var)),
            ))],
            term: VarId(100 + ann),
        }
    }

    fn gt(var: u16, v: f64) -> Pattern {
        Pattern::Filter(Expression::call(
            crate::ir::Function::Gt,
            vec![
                Expression::Var(VarId(var)),
                Expression::Const(FlakeValue::Double(v)),
            ],
        ))
    }

    /// FILTERs other than the link's own `sameTerm(PREDICATE(?t), <p>)`.
    fn filter_count(patterns: &[Pattern]) -> usize {
        let link_filter = |e: &Expression| {
            matches!(e, Expression::Call { func: crate::ir::Function::SameTerm, args }
            if matches!(args.first(), Some(Expression::Call {
                func: crate::ir::Function::TripleSubject
                    | crate::ir::Function::TriplePredicate
                    | crate::ir::Function::TripleObject,
                ..
            })))
        };
        patterns
            .iter()
            .filter(|p| matches!(p, Pattern::Filter(e) if !link_filter(e)))
            .count()
    }

    /// The annotated edge only checks that its triple is asserted: the term's
    /// components bind every position, and as a joined triple the planner
    /// drove from it.
    #[test]
    fn annotated_edge_is_an_existence_check() {
        let expanded = expand_edge_annotation_patterns(&[annotated_hop(0, 1, 2, 3)]);
        let chain = unwrap_default_graph_source(&expanded[0]);
        let knows = |p: &Pattern| matches!(p, Pattern::Triple(tp) if matches!(&tp.p, Ref::Sid(sid) if &*sid.name == "knows"));
        assert!(!chain.iter().any(knows), "no joined edge: {chain:?}");
        assert!(
            chain
                .iter()
                .any(|p| matches!(p, Pattern::Exists(inner) if matches!(inner.as_slice(), [e] if knows(e)))),
            "the edge is an EXISTS: {chain:?}"
        );
    }

    #[test]
    fn sink_copies_annotation_body_filter_inside_the_wrapper() {
        let patterns = vec![annotated_hop(0, 1, 2, 3), gt(3, 0.97)];
        let expanded = expand_edge_annotation_patterns(&patterns);
        let chain = unwrap_default_graph_source(&expanded[0]);
        // body triple + link + its predicate filter + term components +
        // the base edge + the sunk FILTER
        assert_eq!(chain.len(), 6);
        assert_eq!(filter_count(chain), 1);
        assert!(
            matches!(chain[5], Pattern::Filter(_)),
            "the FILTER sinks to the end of the chain, where the body is: {chain:?}"
        );
        // Copied, not relocated: the original keeps feeding
        // `extract_bounds_from_filters` for anything else in its block.
        assert_eq!(expanded.len(), 2);
        assert_eq!(
            filter_count(&expanded),
            1,
            "the original FILTER is retained"
        );
    }

    #[test]
    fn sink_keeps_the_original_so_a_sibling_triple_keeps_its_bounds() {
        // The mixed shape: an annotated hop and a plain triple reading the
        // same variable. Before the copy, sinking removed the FILTER from the
        // outer block and the plain scan silently lost the `ObjectBounds` it
        // had before this pass existed — a pushdown traded, not added.
        let sibling = Pattern::Triple(TriplePattern::new(
            Ref::Var(VarId(7)),
            Ref::Sid(Sid::new(100, "confidence")),
            Term::Var(VarId(3)),
        ));
        let patterns = vec![annotated_hop(0, 1, 2, 3), sibling, gt(3, 0.7)];
        let expanded = expand_edge_annotation_patterns(&patterns);
        assert_eq!(
            filter_count(unwrap_default_graph_source(&expanded[0])),
            1,
            "the wrapper still gets its copy"
        );
        assert_eq!(
            filter_count(&expanded),
            1,
            "and the sibling's block keeps the original: {expanded:?}"
        );
    }

    #[test]
    fn sink_moves_rather_than_copies_a_nondeterministic_filter() {
        // `FILTER(?c > RAND())` evaluated twice keeps a different set of rows
        // than the same filter evaluated once, so this one is relocated the
        // way the pass originally worked rather than duplicated.
        let rand_filter = Pattern::Filter(Expression::call(
            crate::ir::Function::Gt,
            vec![
                Expression::Var(VarId(3)),
                Expression::call(crate::ir::Function::Rand, vec![]),
            ],
        ));
        let patterns = vec![annotated_hop(0, 1, 2, 3), rand_filter];
        let expanded = expand_edge_annotation_patterns(&patterns);
        assert_eq!(
            filter_count(unwrap_default_graph_source(&expanded[0])),
            1,
            "it still sinks — moving is sound, only duplicating is not"
        );
        assert_eq!(
            filter_count(&expanded),
            0,
            "and it is NOT left outside as well: {expanded:?}"
        );
    }

    #[test]
    fn sink_declines_a_filter_on_a_variable_the_wrapper_does_not_bind() {
        // `?x` (VarId 9) is bound by a sibling triple, not by the chain.
        let outside = Pattern::Triple(TriplePattern::new(
            Ref::Var(VarId(0)),
            Ref::Sid(Sid::new(100, "age")),
            Term::Var(VarId(9)),
        ));
        let patterns = vec![annotated_hop(0, 1, 2, 3), outside, gt(9, 30.0)];
        let expanded = expand_edge_annotation_patterns(&patterns);
        assert_eq!(filter_count(&expanded), 1, "FILTER stays outside");
        assert_eq!(filter_count(unwrap_default_graph_source(&expanded[0])), 0);
    }

    #[test]
    fn sink_declines_a_filter_carrying_exists() {
        // EXISTS resolves against the execution context, and inside the
        // wrapper that context is one default-graph source at a time.
        let exists = Pattern::Filter(Expression::Exists {
            patterns: vec![Pattern::Triple(TriplePattern::new(
                Ref::Var(VarId(3)),
                Ref::Sid(Sid::new(100, "seen")),
                Term::Var(VarId(8)),
            ))],
            negated: false,
        });
        let patterns = vec![annotated_hop(0, 1, 2, 3), exists];
        let expanded = expand_edge_annotation_patterns(&patterns);
        assert_eq!(filter_count(&expanded), 1, "EXISTS filter stays outside");
        assert_eq!(filter_count(unwrap_default_graph_source(&expanded[0])), 0);
    }

    #[test]
    fn sink_declines_a_filter_that_looks_facts_up() {
        // `fulltext()` scores against the active graph's arena, with no
        // embedded pattern to give it away.
        let scored = Pattern::Filter(Expression::call(
            crate::ir::Function::Gt,
            vec![
                Expression::call(
                    crate::ir::Function::Fulltext,
                    vec![
                        Expression::Var(VarId(3)),
                        Expression::Const(FlakeValue::String("rust".into())),
                    ],
                ),
                Expression::Const(FlakeValue::Double(0.0)),
            ],
        ));
        let patterns = vec![annotated_hop(0, 1, 2, 3), scored];
        let expanded = expand_edge_annotation_patterns(&patterns);
        assert_eq!(filter_count(&expanded), 1, "fulltext filter stays outside");
        assert_eq!(filter_count(unwrap_default_graph_source(&expanded[0])), 0);
    }

    #[test]
    fn sink_routes_each_hops_filter_to_its_own_chain() {
        // The 2-hop confidence traversal: each threshold must reach the scan
        // of the hop it constrains, not be applied once at the top.
        let patterns = vec![
            annotated_hop(0, 1, 2, 3),
            gt(3, 0.5),
            annotated_hop(2, 4, 5, 6),
            gt(6, 0.5),
        ];
        let expanded = expand_edge_annotation_patterns(&patterns);
        let wrappers: Vec<&Pattern> = expanded
            .iter()
            .filter(|p| matches!(p, Pattern::DefaultGraphSource { .. }))
            .collect();
        assert_eq!(wrappers.len(), 2, "two wrappers");
        assert_eq!(filter_count(unwrap_default_graph_source(wrappers[0])), 1);
        assert_eq!(filter_count(unwrap_default_graph_source(wrappers[1])), 1);
        // Each hop's threshold is copied into its own chain; both originals
        // stay put, so neither hop's sibling loses a bound.
        assert_eq!(filter_count(&expanded), 2);
    }

    #[test]
    fn sink_leaves_an_unannotated_pattern_list_untouched() {
        let patterns = vec![
            Pattern::Triple(TriplePattern::new(
                Ref::Var(VarId(0)),
                Ref::Sid(Sid::new(100, "age")),
                Term::Var(VarId(1)),
            )),
            gt(1, 30.0),
        ];
        let expanded = expand_edge_annotation_patterns(&patterns);
        // `Pattern` has no `PartialEq`; compare the shape that matters.
        assert_eq!(expanded.len(), 2);
        assert!(matches!(expanded[0], Pattern::Triple(_)));
        assert!(matches!(expanded[1], Pattern::Filter(_)));
    }

    // ========================================================================
    // EXISTS / NOT EXISTS strategy decision
    //
    // These pin the dispatch decision independent of operator construction —
    // a regression to per-row ExistsOperator for the root-level absence shape
    // would silently slow real workloads (see the OPTIONAL+!bound rewrite at
    // `Pattern::Optional` dispatch) without changing query results.
    // ========================================================================

    /// Outer triple binds `?f`; inner triple `?f <parent> ?p` shares `?f` via
    /// a produced var and introduces fresh `?p`. This is the root-level
    /// absence shape (`["not-exists", {"@id":"?f","storage:parent":"?p"}]`
    /// after `{"@id":"?f","@type":"storage:File"}`) — must pick Semijoin so
    /// the inner is built once instead of rebuilt per outer row.
    #[test]
    fn choose_exists_strategy_semijoin_for_root_level_absence_shape() {
        let f = VarId(0);
        let p = VarId(1);
        let outer_schema = [f];
        let inner = [Pattern::Triple(make_pattern(f, "parent", p))];

        let strategy = choose_exists_strategy(&outer_schema, &inner);

        assert_eq!(
            strategy,
            ExistsStrategy::Semijoin { key_vars: vec![f] },
            "expected Semijoin for shared-produced-var inner, got {strategy:?}"
        );
    }

    /// Inner references no outer var: fully uncorrelated → per-row Exists
    /// is correct (and Semijoin would have an empty key set).
    #[test]
    fn choose_exists_strategy_exists_when_uncorrelated() {
        let outer_schema = [VarId(0)];
        let inner = [Pattern::Triple(make_pattern(VarId(10), "p", VarId(11)))];

        let strategy = choose_exists_strategy(&outer_schema, &inner);

        assert_eq!(
            strategy,
            ExistsStrategy::Exists {
                reason: ExistsFallbackReason::Uncorrelated,
            }
        );
    }

    /// Inner references an outer-only var via FILTER (not via a producing
    /// pattern): the inner cannot run standalone, so the strategy must fall
    /// back to per-row Exists even though there is a shared produced var.
    #[test]
    fn choose_exists_strategy_exists_when_outer_only_consumed() {
        let f = VarId(0);
        let p = VarId(1);
        let q = VarId(2); // outer-only — consumed by inner FILTER, not produced

        let outer_schema = [f, q];
        let filter_eq = Expression::call(
            crate::ir::Function::Eq,
            vec![Expression::Var(p), Expression::Var(q)],
        );
        let inner = [
            Pattern::Triple(make_pattern(f, "parent", p)),
            Pattern::Filter(filter_eq),
        ];

        let strategy = choose_exists_strategy(&outer_schema, &inner);

        assert_eq!(
            strategy,
            ExistsStrategy::Exists {
                reason: ExistsFallbackReason::OuterOnlyConsumed,
            },
            "outer-only consumed must dominate over the shared produced var, got {strategy:?}"
        );
    }

    /// Empty outer schema (NotExists at root with no preceding sources) →
    /// no key vars → per-row Exists.
    #[test]
    fn choose_exists_strategy_exists_when_outer_schema_empty() {
        let outer_schema: [VarId; 0] = [];
        let inner = [Pattern::Triple(make_pattern(VarId(0), "p", VarId(1)))];

        let strategy = choose_exists_strategy(&outer_schema, &inner);

        assert_eq!(
            strategy,
            ExistsStrategy::Exists {
                reason: ExistsFallbackReason::Uncorrelated,
            }
        );
    }

    /// Key var order tracks the outer schema order (column layout), not the
    /// order the inner happens to produce them. This is load-bearing for
    /// `SemijoinOperator`'s column lookup at open time.
    #[test]
    fn choose_exists_strategy_semijoin_key_vars_follow_outer_schema_order() {
        let a = VarId(0);
        let b = VarId(1);
        let outer_schema = [a, b];
        // Inner triple is (?b <p> ?a) — produces both ?b and ?a, but in the
        // opposite order from the outer schema.
        let inner = [Pattern::Triple(make_pattern(b, "p", a))];

        let strategy = choose_exists_strategy(&outer_schema, &inner);

        assert_eq!(
            strategy,
            ExistsStrategy::Semijoin {
                key_vars: vec![a, b],
            },
        );
    }

    /// A correlated `GRAPH ?g` directly inside the EXISTS body must fall
    /// back to per-row seeding (#1443) — the baseline shape the recursion
    /// tests below extend.
    #[test]
    fn choose_exists_strategy_graph_var_correlated_bare() {
        let g = VarId(1);
        let outer_schema = [VarId(0), g];
        let inner = [Pattern::Graph {
            name: crate::ir::GraphName::Var(g),
            patterns: vec![Pattern::Triple(make_pattern(VarId(10), "q", VarId(11)))],
        }];

        let strategy = choose_exists_strategy(&outer_schema, &inner);

        assert_eq!(
            strategy,
            ExistsStrategy::Exists {
                reason: ExistsFallbackReason::GraphVarCorrelated,
            },
        );
    }

    /// PR-1454 review (bplatz): `produced_vars` walks SERVICE bodies
    /// transparently, so `EXISTS { SERVICE <…> { GRAPH ?g { … } } }` with
    /// an outer-bound `?g` used to select Semijoin — re-opening the #1443
    /// `Binding::Iri` vs `Sid`/`EncodedSid` hash mismatch.
    #[test]
    fn choose_exists_strategy_graph_var_correlated_inside_service() {
        let g = VarId(1);
        let outer_schema = [VarId(0), g];
        let inner = [Pattern::Service(crate::ir::ServicePattern {
            silent: false,
            endpoint: crate::ir::ServiceEndpoint::Iri(Arc::from("fluree:ledger:x:main")),
            patterns: vec![Pattern::Graph {
                name: crate::ir::GraphName::Var(g),
                patterns: vec![Pattern::Triple(make_pattern(VarId(10), "q", VarId(11)))],
            }],
            source_body: None,
            source_prologue: None,
        })];

        let strategy = choose_exists_strategy(&outer_schema, &inner);

        assert_eq!(
            strategy,
            ExistsStrategy::Exists {
                reason: ExistsFallbackReason::GraphVarCorrelated,
            },
        );
    }

    /// PR-1454 review (bplatz): annotation containers embed pattern bodies
    /// the walker must recurse into.
    #[test]
    fn choose_exists_strategy_graph_var_correlated_inside_edge_annotation() {
        let g = VarId(1);
        let outer_schema = [VarId(0), g];
        let inner = [Pattern::EdgeAnnotation {
            edge: make_pattern(VarId(10), "p", VarId(11)),
            annotation: Ref::Var(VarId(12)),
            body: vec![Pattern::Graph {
                name: crate::ir::GraphName::Var(g),
                patterns: vec![Pattern::Triple(make_pattern(VarId(13), "q", VarId(14)))],
            }],
            term: VarId(15),
        }];

        let strategy = choose_exists_strategy(&outer_schema, &inner);

        assert_eq!(
            strategy,
            ExistsStrategy::Exists {
                reason: ExistsFallbackReason::GraphVarCorrelated,
            },
        );
    }

    /// PR-1454 review (local): expression-embedded EXISTS —
    /// `FILTER(EXISTS { GRAPH ?g { … } } && …)` — hides the correlated
    /// GRAPH one level down inside an `Expression`, which the
    /// pattern-level walker never saw.
    #[test]
    fn choose_exists_strategy_graph_var_correlated_inside_filter_expression() {
        let g = VarId(1);
        let outer_schema = [VarId(0), g];
        let inner = [
            // Produces ?g so the semijoin key set is non-empty (the shape
            // that used to mis-select Semijoin).
            Pattern::Triple(make_pattern(VarId(10), "p", g)),
            Pattern::Filter(Expression::Exists {
                patterns: vec![Pattern::Graph {
                    name: crate::ir::GraphName::Var(g),
                    patterns: vec![Pattern::Triple(make_pattern(VarId(11), "q", VarId(12)))],
                }],
                negated: false,
            }),
        ];

        let strategy = choose_exists_strategy(&outer_schema, &inner);

        assert_eq!(
            strategy,
            ExistsStrategy::Exists {
                reason: ExistsFallbackReason::GraphVarCorrelated,
            },
        );
    }

    /// Negative control: a SERVICE-wrapped `GRAPH ?h` whose graph variable
    /// is NOT outer-bound keeps the Semijoin fast path.
    #[test]
    fn choose_exists_strategy_service_graph_var_uncorrelated_keeps_semijoin() {
        let a = VarId(0);
        let outer_schema = [a];
        let inner = [Pattern::Service(crate::ir::ServicePattern {
            silent: false,
            endpoint: crate::ir::ServiceEndpoint::Iri(Arc::from("fluree:ledger:x:main")),
            patterns: vec![
                Pattern::Triple(make_pattern(a, "p", VarId(10))),
                Pattern::Graph {
                    name: crate::ir::GraphName::Var(VarId(20)),
                    patterns: vec![Pattern::Triple(make_pattern(VarId(21), "q", VarId(22)))],
                },
            ],
            source_body: None,
            source_prologue: None,
        })];

        let strategy = choose_exists_strategy(&outer_schema, &inner);

        assert_eq!(strategy, ExistsStrategy::Semijoin { key_vars: vec![a] },);
    }

    // --- membership-join lane admission ------------------------------------

    /// Stats for a `:knows`-style predicate whose extension is inside the
    /// membership build ceiling.
    fn knows_stats(count: u64) -> StatsView {
        let mut v = StatsView::default();
        v.properties.insert(
            Sid::new(100, "knows"),
            PropertyStatData {
                count,
                ndv_values: count,
                ndv_subjects: count,
            },
        );
        v
    }

    /// `?a :knows ?b . ?b :knows ?a` — the mutual-relationship shape. Both
    /// vars of the second triple come from the left, so it is a pure
    /// existence filter and the lane is shape-eligible.
    fn mutual_knows_right_triple() -> (Vec<VarId>, TriplePattern) {
        let (a, b) = (VarId(0), VarId(1));
        (vec![a, b], make_pattern(b, "knows", a))
    }

    #[test]
    fn membership_lane_declines_small_driving_side() {
        let stats = knows_stats(100_000);
        let planner = HashJoinPlanner::new(Some(&stats));
        let (left_schema, tp) = mutual_knows_right_triple();
        assert!(
            membership_join_key_vars(
                &left_schema,
                &tp,
                &PlanningContext::current(),
                &planner,
                Some(3),
            )
            .is_none(),
            "3 driving rows must stay on the nested loop rather than drain the \
             whole :knows extension"
        );
    }

    #[test]
    fn membership_lane_admits_large_driving_side() {
        let stats = knows_stats(100_000);
        let planner = HashJoinPlanner::new(Some(&stats));
        let (left_schema, tp) = mutual_knows_right_triple();
        let key_vars = membership_join_key_vars(
            &left_schema,
            &tp,
            &PlanningContext::current(),
            &planner,
            Some(MEMBERSHIP_JOIN_MIN_DRIVING),
        )
        .expect("a large driving side amortizes the one-shot build");
        assert_eq!(
            key_vars, left_schema,
            "key vars are returned in left-schema order"
        );
    }

    /// An unknown driving estimate is treated as large — an unbounded stream
    /// is exactly what the build-once drain protects against (matches
    /// `HASH_ANNOTATION_MIN_DRIVING_ROWS`'s handling of `None`).
    #[test]
    fn membership_lane_admits_unknown_driving_side() {
        let stats = knows_stats(100_000);
        let planner = HashJoinPlanner::new(Some(&stats));
        let (left_schema, tp) = mutual_knows_right_triple();
        assert!(membership_join_key_vars(
            &left_schema,
            &tp,
            &PlanningContext::current(),
            &planner,
            None,
        )
        .is_some());
    }

    /// BSBM Q10 at 1M: `?offer product <P> . ?offer vendor ?v . ?offer publisher ?v`.
    /// The scan and the nested loop above it report no row estimate of their own,
    /// so the gate used to read the driving side as unbounded and drain the whole
    /// `dc:publisher` extension to answer ~20 offers. The planner's running
    /// chain estimate (≈20 here) must stand in, keeping the nested loop.
    fn bsbm_q10_prefix(product_ndv: u64) -> BoxedOperator {
        let mut stats = StatsView::default();
        for (name, count, ndv_values) in [
            ("product", 55_700, product_ndv),
            ("vendor", 55_700, 29),
            ("publisher", 83_550, 29),
        ] {
            stats.properties.insert(
                Sid::new(100, name),
                PropertyStatData {
                    count,
                    ndv_values,
                    ndv_subjects: count,
                },
            );
        }
        let (offer, vendor) = (VarId(0), VarId(1));
        let product = TriplePattern::new(
            Ref::Var(offer),
            Ref::Sid(Sid::new(100, "product")),
            Term::Sid(Sid::new(101, "Product749")),
        );
        let vendor_tp = make_pattern(offer, "vendor", vendor);
        let publisher_tp = make_pattern(offer, "publisher", vendor);

        let bounds = HashMap::new();
        let planning = PlanningContext::current();
        let mut planner = HashJoinPlanner::new(Some(&stats)).with_left_estimate(None);
        let mut bound: HashSet<VarId> = HashSet::new();
        let mut op: Option<BoxedOperator> = None;
        for tp in [&product, &vendor_tp, &publisher_tp] {
            planner.before_step(tp, &bound);
            let next = build_scan_or_join(
                op.take(),
                tp,
                &bounds,
                Vec::new(),
                None,
                EmitMask::ALL,
                &[],
                &planning,
                &planner,
            );
            bound.extend(next.schema().iter().copied());
            op = Some(next);
        }
        op.unwrap()
    }

    #[test]
    fn membership_lane_reads_planner_estimate_when_operator_has_none() {
        // 55_700 offers / 2_785 products = 20 driving rows: below the floor.
        let op = bsbm_q10_prefix(2_785);
        assert_eq!(
            op.describe().op,
            "NestedLoopJoinOperator",
            "~20 driving rows must not drain the publisher extension"
        );
    }

    #[test]
    fn membership_lane_still_fires_on_large_planner_estimate() {
        // 55_700 / 10 = 5_570 driving rows: well above the floor.
        let op = bsbm_q10_prefix(10);
        assert_eq!(op.describe().op, "MembershipJoinOperator");
    }

    /// `VALUES ?a { 30 rows } . ?a :knows ?b . ?b :knows ?a`.
    ///
    /// A producer-seeded chain is the case where the operator estimate and the
    /// planner disagree: `NestedLoopJoinOperator` reports `left × 10`, so the
    /// second probe's left says 300 while the statistics say the same 30 rows
    /// VALUES supplied. Reading the operator first admitted the lane on the
    /// ×10 heuristic and drained the whole 100k `:knows` extension for 30
    /// driving rows — under the floor, and not what EXPLAIN's `driving-est`
    /// reported for the same step.
    #[test]
    fn membership_lane_prefers_planner_estimate_over_nested_loop_fanout() {
        use crate::seed::EmptyOperator;
        use crate::values::ValuesOperator;
        use crate::Binding;

        let stats = knows_stats(100_000);
        let (a, b) = (VarId(0), VarId(1));
        let rows: Vec<Vec<Binding>> = (0..30)
            .map(|n| vec![Binding::sid(Sid::new(101, format!("p{n}").as_str()))])
            .collect();
        let seed: BoxedOperator = Box::new(ValuesOperator::new(
            Box::new(EmptyOperator::new()),
            vec![a],
            rows,
        ));
        assert_eq!(seed.estimated_rows(), Some(30), "VALUES reports its rows");

        let first = make_pattern(a, "knows", b);
        let second = make_pattern(b, "knows", a);
        let bounds = HashMap::new();
        let planning = PlanningContext::current();
        let mut planner = HashJoinPlanner::new(Some(&stats)).with_left_estimate(Some(30));
        let mut bound: HashSet<VarId> = HashSet::new();
        bound.extend(seed.schema().iter().copied());

        let mut op = seed;
        for tp in [&first, &second] {
            planner.before_step(tp, &bound);
            op = build_scan_or_join(
                Some(op),
                tp,
                &bounds,
                Vec::new(),
                None,
                EmitMask::ALL,
                &[],
                &planning,
                &planner,
            );
            bound.extend(op.schema().iter().copied());
        }

        assert_eq!(
            op.describe().op,
            "NestedLoopJoinOperator",
            "30 planner-estimated driving rows must not drain the :knows extension"
        );
    }

    /// The build ceiling still applies independently of the driving side.
    #[test]
    fn membership_lane_declines_unbounded_build() {
        let stats = knows_stats(5_000_000);
        let planner = HashJoinPlanner::new(Some(&stats));
        let (left_schema, tp) = mutual_knows_right_triple();
        assert!(membership_join_key_vars(
            &left_schema,
            &tp,
            &PlanningContext::current(),
            &planner,
            None,
        )
        .is_none());
    }
}
