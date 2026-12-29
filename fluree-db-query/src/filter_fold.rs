//! Fold `FILTER(?x = ?y)` / `FILTER(sameTerm(?x, ?y))` into an equijoin.
//!
//! When a filter equates two variables that are each bound by triple patterns
//! in the same scope, unifying the variables — renaming one to the other and
//! dropping the filter — turns a cross-product-plus-filter into a shared-
//! variable join. The stats-driven pattern reordering, the count planner, and
//! the index fast paths all then apply, which is a large, common analytic
//! speedup (e.g. BSBM BI-2: ~28s → ~0.03s).
//!
//! ## Soundness
//!
//! A join unifies on the *encoded term*, which is neither SPARQL value equality
//! nor RDF term equality. It is exact for nodes, and for literals it sits
//! somewhere between the two:
//!
//! - looser than term equality, on purpose. A bare numeric object carries no
//!   datatype constraint into the probe, so `1`, `"1"^^xsd:long` and `1.0` all
//!   unify — a deliberate product decision, pinned by
//!   `it_literal_identity.rs::bare_numeric_literals_stay_lenient_across_subtypes`,
//!   and one the index's normalized numeric key is built around.
//! - looser again where the encoding flattens datatypes: every string-dictionary
//!   datatype that is not `xsd:string` or `rdf:langString` reaches the join key
//!   as `xsd:string`, so `"abc"^^ex:custom` unifies with `"abc"`.
//! - and it is not value equality either: `"1"^^xsd:string` and `1` never unify,
//!   while `=` raises a type error rather than the join's silent non-match.
//!
//! So **neither** `=` **nor** `sameTerm` may be folded on a literal-valued
//! variable, and the fold requires both variables to be provably
//! **node-valued**: each is used as a subject/predicate position (always a node)
//! or appears only as the object of predicates whose stats prove every object is
//! a ref ([`StatsView::is_property_ref_only`]). On nodes the three notions
//! coincide — an IRI or blank node has no cross-datatype equality and no
//! encoding to flatten — so one guard serves both functions. When node-ness
//! can't be proven, the filter is left untouched: correct, just not accelerated.
//!
//! `sameTerm` used to fold with no guard at all, on the premise that it *is*
//! term equality and so needs none; the premise was about SPARQL, not about this
//! engine's join, and it turned a 21-row answer into 35 (#1723).
//!
//! The fold runs once over the lowered query (recursing into every sub-SELECT
//! scope) before operator construction. At a scope level it only rewrites a
//! variable that appears in a triple, filter or bind; the rename itself
//! ([`Pattern::substitute_var`]) reports any occurrence it cannot rewrite (a
//! property path or search adapter inside an `EXISTS`, or a subquery) and the
//! fold then declines instead of leaving the variable unbound.

use crate::ir::triple::{Ref, Term};
use crate::ir::{Expression, Function, Grouping, Pattern, PostValues, Query, SubqueryPattern};
use crate::sort::SortSpec;
use crate::var_registry::VarId;
use fluree_db_core::StatsView;

/// Cheap structural pre-check: does the query contain any `FILTER(?x = ?y)` /
/// `sameTerm(?x, ?y)` (recursively, including subqueries)? Lets callers skip
/// cloning the IR for the (common) queries with nothing to fold.
pub fn has_equijoin_filter(query: &Query) -> bool {
    patterns_have_equijoin_filter(&query.patterns)
}

fn patterns_have_equijoin_filter(patterns: &[Pattern]) -> bool {
    patterns.iter().any(|p| match p {
        Pattern::Filter(e) => equality_vars(e).is_some(),
        Pattern::Optional(i) | Pattern::Minus(i) | Pattern::Exists(i) | Pattern::NotExists(i) => {
            patterns_have_equijoin_filter(i)
        }
        Pattern::Union(branches) => branches.iter().any(|b| patterns_have_equijoin_filter(b)),
        Pattern::Graph { patterns, .. } => patterns_have_equijoin_filter(patterns),
        Pattern::Service(sp) => patterns_have_equijoin_filter(&sp.patterns),
        Pattern::Subquery(sq) => patterns_have_equijoin_filter(&sq.patterns),
        _ => false,
    })
}

/// Fold equijoin filters across the whole query, recursing into every subquery
/// scope. No-op without stats (the node guard needs the per-predicate datatype
/// breakdown).
pub fn fold_equijoin_filters(query: &mut Query, stats: Option<&StatsView>) {
    let Some(stats) = stats else {
        return;
    };

    // Top-level scope. We do NOT rewrite `QueryOutput`, so we only fold when the
    // projection is a concrete variable list: the survivor choice keeps a
    // projected variable (skipping when both sides are projected), so the
    // dropped variable is never an output column. A wildcard / non-tuple output
    // (`projected_vars()` is `None`, e.g. `SELECT *`, CONSTRUCT, ASK) implicitly
    // projects every variable, so dropping one would change the result shape —
    // skip the top-level scope there (subquery scopes still fold; their SELECT
    // list is always concrete and is rewritten in place).
    if let Some(output_vars) = query.output.projected_vars() {
        let mut scope = FoldScope::top(query);
        while let Some((renamed, _drop, _keep)) = find_foldable(&scope, Some(&output_vars), stats) {
            scope = renamed;
        }
        scope.commit_top(query);
    }

    for p in &mut query.patterns {
        fold_in_pattern(p, stats);
    }
}

/// Recurse through container patterns to find and fold subquery scopes. Only
/// `SubqueryPattern` bodies are folded as scopes; OPTIONAL/UNION/etc. inner
/// blocks are traversed for nested subqueries but not folded themselves
/// (their join semantics make in-place unification subtler — conservative).
fn fold_in_pattern(p: &mut Pattern, stats: &StatsView) {
    match p {
        Pattern::Subquery(sq) => fold_subquery(sq, stats),
        Pattern::Optional(inner)
        | Pattern::Minus(inner)
        | Pattern::Exists(inner)
        | Pattern::NotExists(inner) => {
            for q in inner {
                fold_in_pattern(q, stats);
            }
        }
        Pattern::Graph { patterns, .. } => {
            for q in patterns {
                fold_in_pattern(q, stats);
            }
        }
        Pattern::Service(sp) => {
            for q in &mut sp.patterns {
                fold_in_pattern(q, stats);
            }
        }
        Pattern::Union(branches) => {
            for branch in branches {
                for q in branch {
                    fold_in_pattern(q, stats);
                }
            }
        }
        _ => {}
    }
}

/// Fold a subquery scope. The subquery's SELECT list is rewritten, so there's
/// no output restriction (unlike the top-level scope).
fn fold_subquery(sq: &mut SubqueryPattern, stats: &StatsView) {
    // Pass the SELECT list as the protected set: when both equated vars are
    // selected, keeping one and renaming the other would collapse two output
    // columns into one — so the survivor rule skips that case.
    let mut scope = FoldScope::sub(sq);
    while let Some((renamed, _drop, _keep)) = find_foldable(&scope, Some(&scope.select), stats) {
        scope = renamed;
    }
    scope.commit_sub(sq);
    for p in &mut sq.patterns {
        fold_in_pattern(p, stats);
    }
}

/// The pieces of one scope the fold rewrites: WHERE patterns plus the
/// modifiers that can mention the dropped variable (the subquery SELECT list,
/// grouping, ORDER BY, expression-ORDER-BY binds, post-query VALUES). A trial
/// clones this once and renames the whole scope; the caller commits it only
/// when every part rewrote cleanly.
#[derive(Clone)]
struct FoldScope {
    select: Vec<VarId>,
    patterns: Vec<Pattern>,
    grouping: Option<Grouping>,
    ordering: Vec<SortSpec>,
    order_binds: Vec<(VarId, Expression)>,
    post_values: Option<PostValues>,
}

impl FoldScope {
    fn top(query: &Query) -> Self {
        Self {
            select: Vec::new(),
            patterns: query.patterns.clone(),
            grouping: query.grouping.clone(),
            ordering: query.ordering.clone(),
            order_binds: query.order_binds.clone(),
            post_values: query.post_values.clone(),
        }
    }

    fn sub(sq: &SubqueryPattern) -> Self {
        Self {
            select: sq.select.clone(),
            patterns: sq.patterns.clone(),
            grouping: sq.grouping.clone(),
            ordering: sq.ordering.clone(),
            order_binds: sq.order_binds.clone(),
            post_values: None,
        }
    }

    fn commit_top(self, query: &mut Query) {
        query.patterns = self.patterns;
        query.grouping = self.grouping;
        query.ordering = self.ordering;
        query.order_binds = self.order_binds;
        query.post_values = self.post_values;
    }

    fn commit_sub(self, sq: &mut SubqueryPattern) {
        sq.select = self.select;
        sq.patterns = self.patterns;
        sq.grouping = self.grouping;
        sq.ordering = self.ordering;
        sq.order_binds = self.order_binds;
    }

    /// Rename `drop` to `keep` throughout the scope. Returns `false` when any
    /// pattern or expression could not rewrite it; the scope is then partial
    /// and the caller must keep its original.
    fn rename(&mut self, drop: VarId, keep: VarId) -> bool {
        let mut ok = true;
        for v in &mut self.select {
            if *v == drop {
                *v = keep;
            }
        }
        for p in &mut self.patterns {
            ok &= p.substitute_var(drop, keep);
        }
        let rename_order_bind: fn(&mut Expression, VarId, VarId) -> bool = self
            .grouping
            .as_ref()
            .map_or(Expression::substitute_var, |g| g.group_row_renamer(drop));
        if let Some(g) = &mut self.grouping {
            ok &= g.substitute_var(drop, keep);
        }
        for spec in &mut self.ordering {
            if spec.var == drop {
                spec.var = keep;
            }
        }
        for (v, expr) in &mut self.order_binds {
            if *v == drop {
                *v = keep;
            }
            ok &= rename_order_bind(expr, drop, keep);
        }
        // The post-query VALUES clause lives outside `patterns`; it must be
        // unified too, or a `VALUES ?y { … }` on the dropped side would be
        // left referencing a variable the join no longer produces.
        if let Some(pv) = &mut self.post_values {
            ok &= pv.substitute_var(drop, keep);
        }
        ok
    }
}

/// Find the first foldable `FILTER(?x = ?y)` / `sameTerm` in `scope.patterns`
/// whose whole-scope rename succeeds, and return that renamed scope.
///
/// The returned scope has the filter at the fold position removed and `drop`
/// renamed to `keep` in its patterns and modifiers. A candidate whose rename
/// reports a miss (a member it cannot rewrite, a subquery, a HAVING/ORDER
/// BY/VALUES expression) is skipped so a later filter can still fold.
/// `output_vars` (the enclosing scope's projected variables, when its
/// projection is NOT rewritten — i.e. the top-level query) constrains the
/// survivor so the dropped variable is never a projected output.
fn find_foldable(
    scope: &FoldScope,
    output_vars: Option<&[VarId]>,
    stats: &StatsView,
) -> Option<(FoldScope, VarId, VarId)> {
    let patterns = &scope.patterns;
    for (idx, p) in patterns.iter().enumerate() {
        let Pattern::Filter(expr) = p else {
            continue;
        };
        let Some((x, y)) = equality_vars(expr) else {
            continue;
        };

        // Both variables must be bound by a triple pattern at this scope level,
        // so unifying them is a valid equijoin (not a cross-scope correlation).
        if !var_bound_by_triple(patterns, x) || !var_bound_by_triple(patterns, y) {
            continue;
        }

        // Skip when a single triple already binds both vars (e.g. a self-loop
        // `?s :p ?o FILTER(?s = ?o)`): there is no cross-product to eliminate,
        // and dedicated overlay-aware encoded-filter count fast paths handle
        // that shape — folding would bypass them.
        if triple_binds_both(patterns, x, y) {
            continue;
        }

        // The join unifies on the encoded term, which matches neither `=` (value
        // equality) nor `sameTerm` (term equality) on literals — see the module
        // doc. Both functions therefore need both vars to be node-valued, where
        // all three notions agree.
        if !var_node_valued(patterns, x, stats) || !var_node_valued(patterns, y, stats) {
            continue;
        }

        // Choose the survivor. The dropped variable is renamed away, so prefer
        // to keep a projected output variable; skip when both are projected.
        let projected = |v: VarId| output_vars.is_some_and(|o| o.contains(&v));
        let (drop, keep) = match (projected(x), projected(y)) {
            (true, true) => continue,
            (true, false) => (y, x),
            (false, true) => (x, y),
            (false, false) if x.0 <= y.0 => (y, x),
            (false, false) => (x, y),
        };

        // The dropped variable may appear only in a triple, or in a filter or
        // bind, at this scope level. Anything else that mentions it (a
        // container, property path, search adapter, VALUES, subquery, …) keeps
        // the fold out of this scope.
        if !drop_mentions_are_direct(patterns, drop) {
            continue;
        }

        // Ask the rename itself whether the whole scope rewrites cleanly: one
        // clone, one rename pass. A pattern member it cannot rewrite (a
        // property path or search adapter inside an `EXISTS`, a subquery) or a
        // modifier expression reports a miss here, in release builds too, so
        // the two cannot drift apart. Skipping only this candidate leaves a
        // later foldable filter in the scope available.
        let mut trial = scope.clone();
        trial.patterns.remove(idx);
        if !trial.rename(drop, keep) {
            continue;
        }

        return Some((trial, drop, keep));
    }
    None
}

/// Match `FILTER(?x = ?y)` or `FILTER(sameTerm(?x, ?y))`; returns the two
/// variables. Which of the two functions it was does not survive: both fold
/// under the same node-valued guard, and on nodes they mean the same thing.
fn equality_vars(expr: &Expression) -> Option<(VarId, VarId)> {
    let Expression::Call { func, args } = expr else {
        return None;
    };
    if !matches!(func, Function::Eq | Function::SameTerm) {
        return None;
    }
    if args.len() != 2 {
        return None;
    }
    match (&args[0], &args[1]) {
        (Expression::Var(x), Expression::Var(y)) => Some((*x, *y)),
        _ => None,
    }
}

/// True if `v` appears in any position of triple pattern `tp`.
fn triple_has_var(tp: &crate::ir::TriplePattern, v: VarId) -> bool {
    matches!(tp.s, Ref::Var(x) if x == v)
        || matches!(tp.p, Ref::Var(x) if x == v)
        || matches!(tp.o, Term::Var(x) if x == v)
}

/// True if `v` appears in any top-level triple pattern (s/p/o) of `patterns`.
fn var_bound_by_triple(patterns: &[Pattern], v: VarId) -> bool {
    patterns
        .iter()
        .any(|p| matches!(p, Pattern::Triple(tp) if triple_has_var(tp, v)))
}

/// True if any single top-level triple binds BOTH `x` and `y`.
fn triple_binds_both(patterns: &[Pattern], x: VarId, y: VarId) -> bool {
    patterns
        .iter()
        .any(|p| matches!(p, Pattern::Triple(tp) if triple_has_var(tp, x) && triple_has_var(tp, y)))
}

/// True if `v` is provably node-valued across the scope's top-level triples:
/// used as a subject/predicate (always a node), or only as the object of
/// predicates whose stats prove every object is a ref.
fn var_node_valued(patterns: &[Pattern], v: VarId, stats: &StatsView) -> bool {
    let mut has_object = false;
    let mut all_object_predicates_ref = true;
    for p in patterns {
        let Pattern::Triple(tp) = p else {
            continue;
        };
        if matches!(tp.s, Ref::Var(x) if x == v) || matches!(tp.p, Ref::Var(x) if x == v) {
            return true;
        }
        if matches!(tp.o, Term::Var(x) if x == v) {
            has_object = true;
            if !predicate_ref_only(&tp.p, stats) {
                all_object_predicates_ref = false;
            }
        }
    }
    has_object && all_object_predicates_ref
}

/// Whether the predicate's objects are provably all node/IRI refs.
fn predicate_ref_only(pred: &Ref, stats: &StatsView) -> bool {
    match pred {
        Ref::Sid(sid) => stats.is_property_ref_only(sid).unwrap_or(false),
        Ref::Iri(iri) => stats.is_property_ref_only_by_iri(iri).unwrap_or(false),
        // A variable predicate has no known object datatype.
        Ref::Var(_) => false,
    }
}

/// True if the dropped variable appears only where renaming at this scope is
/// allowed: a triple, or a filter or bind. Embedded patterns inside those are
/// checked by the rename itself ([`Pattern::substitute_var`] reports a miss
/// for a property path, search adapter or subquery that reads `drop`).
fn drop_mentions_are_direct(patterns: &[Pattern], drop: VarId) -> bool {
    patterns.iter().all(|p| match p {
        Pattern::Triple(_) | Pattern::Filter(_) | Pattern::Bind { .. } => true,
        other => !other.referenced_vars().contains(&drop),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ir::{
        AggregateFn, AggregateSpec, Grouping, Query, QueryOutput, ReasoningConfig, TriplePattern,
    };
    use fluree_db_core::Sid;
    use fluree_graph_json_ld::ParsedContext;

    const FEAT: u16 = 100;

    fn feature_pred() -> Sid {
        Sid::new(FEAT, "feature")
    }

    // `<p1> feature ?f1 . ?other feature ?f2 . FILTER(?f1 <op> ?f2)` GROUP BY
    // ?other, COUNT(?f2). Mirrors BSBM BI-2 (shared-feature count).
    fn shared_feature_query(eq_func: Function) -> Query {
        let f1 = VarId(0);
        let f2 = VarId(1);
        let other = VarId(2);
        let cnt = VarId(3);
        let feat = feature_pred();
        let patterns = vec![
            Pattern::Triple(TriplePattern::new(
                Ref::Sid(Sid::new(FEAT, "p1")),
                Ref::Sid(feat.clone()),
                Term::Var(f1),
            )),
            Pattern::Triple(TriplePattern::new(
                Ref::Var(other),
                Ref::Sid(feat),
                Term::Var(f2),
            )),
            Pattern::Filter(Expression::Call {
                func: eq_func,
                args: vec![Expression::Var(f1), Expression::Var(f2)],
            }),
        ];
        let grouping = Grouping::assemble(
            vec![other],
            vec![AggregateSpec {
                function: AggregateFn::Count(f2),
                output_var: cnt,
            }],
            vec![],
            None,
        )
        .expect("valid grouping");
        Query {
            context: ParsedContext::default(),
            orig_context: None,
            output: QueryOutput::select_all(vec![other, cnt]),
            patterns,
            reasoning: ReasoningConfig::default(),
            include_system_facts: false,
            union_default_graph: None,
            cypher_vocab: None,
            unmatched_optional: Default::default(),
            rdf_list_view: false,
            grouping,
            ordering: Vec::new(),
            order_binds: Vec::new(),
            limit: None,
            offset: None,
            post_values: None,
        }
    }

    fn stats_with_feature_ref_only(ref_only: bool) -> StatsView {
        let mut stats = StatsView::default();
        stats.property_ref_only.insert(feature_pred(), ref_only);
        stats
    }

    fn count_input_var(query: &Query) -> Option<VarId> {
        query
            .grouping
            .as_ref()?
            .aggregates()
            .next()?
            .function
            .input_var()
    }

    #[test]
    fn folds_equality_on_ref_predicate() {
        let mut query = shared_feature_query(Function::Eq);
        fold_equijoin_filters(&mut query, Some(&stats_with_feature_ref_only(true)));

        // FILTER removed, two triples remain.
        assert_eq!(query.patterns.len(), 2);
        assert!(query
            .patterns
            .iter()
            .all(|p| !matches!(p, Pattern::Filter(_))));
        // The two feature objects are now the SAME variable (an equijoin), and
        // the aggregate counts that surviving variable.
        let object_vars: Vec<VarId> = query
            .patterns
            .iter()
            .filter_map(|p| match p {
                Pattern::Triple(tp) => tp.o.as_var(),
                _ => None,
            })
            .collect();
        assert_eq!(object_vars, vec![VarId(0), VarId(0)]);
        assert_eq!(count_input_var(&query), Some(VarId(0)));
    }

    #[test]
    fn does_not_fold_equality_on_literal_predicate() {
        // Not ref-only => `=` is value equality, which a term-join would not
        // preserve. The filter must stay.
        let mut query = shared_feature_query(Function::Eq);
        fold_equijoin_filters(&mut query, Some(&stats_with_feature_ref_only(false)));

        assert_eq!(query.patterns.len(), 3);
        assert!(query
            .patterns
            .iter()
            .any(|p| matches!(p, Pattern::Filter(_))));
        assert_eq!(count_input_var(&query), Some(VarId(1)));
    }

    #[test]
    fn does_not_fold_without_stats() {
        let mut query = shared_feature_query(Function::Eq);
        fold_equijoin_filters(&mut query, None);
        assert_eq!(query.patterns.len(), 3);
    }

    #[test]
    fn rewrites_post_values_on_dropped_var() {
        // `{ ?s1 feature ?x . ?s2 feature ?y . FILTER(?x = ?y) } VALUES ?y { … }`
        // with `?x` projected. Folding drops `?y` (renamed to `?x`); the
        // post-query VALUES must follow, or it would constrain a variable the
        // unified join no longer produces.
        let s1 = VarId(0);
        let s2 = VarId(1);
        let x = VarId(2);
        let y = VarId(3);
        let feat = feature_pred();
        let patterns = vec![
            Pattern::Triple(TriplePattern::new(
                Ref::Var(s1),
                Ref::Sid(feat.clone()),
                Term::Var(x),
            )),
            Pattern::Triple(TriplePattern::new(
                Ref::Var(s2),
                Ref::Sid(feat),
                Term::Var(y),
            )),
            Pattern::Filter(Expression::Call {
                func: Function::Eq,
                args: vec![Expression::Var(x), Expression::Var(y)],
            }),
        ];
        let mut query = Query {
            context: ParsedContext::default(),
            orig_context: None,
            output: QueryOutput::select_all(vec![x]),
            patterns,
            reasoning: ReasoningConfig::default(),
            include_system_facts: false,
            union_default_graph: None,
            cypher_vocab: None,
            unmatched_optional: Default::default(),
            rdf_list_view: false,
            grouping: None,
            ordering: Vec::new(),
            order_binds: Vec::new(),
            limit: None,
            offset: None,
            post_values: Some(crate::ir::PostValues::new(vec![y], Vec::new())),
        };
        fold_equijoin_filters(&mut query, Some(&stats_with_feature_ref_only(true)));

        assert_eq!(query.patterns.len(), 2);
        match &query.post_values {
            Some(post_values) => assert_eq!(post_values.vars, vec![x]),
            None => panic!("expected post-query VALUES"),
        }
    }

    #[test]
    fn does_not_fold_self_loop_in_single_triple() {
        // `?s feature ?o . FILTER(?s = ?o)` — both vars in one triple; there is
        // no cross-product to eliminate and a dedicated encoded-filter count
        // fast path owns this shape. Must not fold.
        let s = VarId(0);
        let o = VarId(1);
        let patterns = vec![
            Pattern::Triple(TriplePattern::new(
                Ref::Var(s),
                Ref::Sid(feature_pred()),
                Term::Var(o),
            )),
            Pattern::Filter(Expression::Call {
                func: Function::Eq,
                args: vec![Expression::Var(s), Expression::Var(o)],
            }),
        ];
        let mut query = Query {
            context: ParsedContext::default(),
            orig_context: None,
            output: QueryOutput::select_all(vec![s, o]),
            patterns,
            reasoning: ReasoningConfig::default(),
            include_system_facts: false,
            union_default_graph: None,
            cypher_vocab: None,
            unmatched_optional: Default::default(),
            rdf_list_view: false,
            grouping: None,
            ordering: Vec::new(),
            order_binds: Vec::new(),
            limit: None,
            offset: None,
            post_values: None,
        };
        fold_equijoin_filters(&mut query, Some(&stats_with_feature_ref_only(true)));
        assert_eq!(query.patterns.len(), 2);
        assert!(query
            .patterns
            .iter()
            .any(|p| matches!(p, Pattern::Filter(_))));
    }

    #[test]
    fn sameterm_folds_on_ref_predicate() {
        // On a provably ref-only predicate the join IS term equality, so
        // `sameTerm` folds exactly like `=`.
        let mut query = shared_feature_query(Function::SameTerm);
        fold_equijoin_filters(&mut query, Some(&stats_with_feature_ref_only(true)));

        assert_eq!(query.patterns.len(), 2);
        assert_eq!(count_input_var(&query), Some(VarId(0)));
    }

    #[test]
    fn does_not_fold_sameterm_on_literal_predicate() {
        // #1723: the join unifies on the encoded term, which is looser than term
        // equality for literals (`1` unifies with `1.0`, `"abc"^^ex:custom` with
        // `"abc"`). `sameTerm` needs the same node guard as `=`.
        let mut query = shared_feature_query(Function::SameTerm);
        fold_equijoin_filters(&mut query, Some(&stats_with_feature_ref_only(false)));

        assert_eq!(query.patterns.len(), 3);
        assert!(query
            .patterns
            .iter()
            .any(|p| matches!(p, Pattern::Filter(_))));
        assert_eq!(count_input_var(&query), Some(VarId(1)));
    }

    #[test]
    fn does_not_fold_sameterm_on_unknown_predicate() {
        // No stats entry for the predicate at all: `is_property_ref_only` is
        // `None`, which must fail closed for `sameTerm` as it does for `=`.
        let mut query = shared_feature_query(Function::SameTerm);
        fold_equijoin_filters(&mut query, Some(&StatsView::default()));

        assert_eq!(query.patterns.len(), 3);
        assert!(query
            .patterns
            .iter()
            .any(|p| matches!(p, Pattern::Filter(_))));
    }

    /// The shared-feature query with `FILTER(EXISTS { body })` beside the
    /// equality, folded.
    fn folded_beside_an_exists(body: Vec<Pattern>) -> Query {
        let mut query = shared_feature_query(Function::Eq);
        query.patterns.push(Pattern::Filter(Expression::Exists {
            patterns: body,
            negated: false,
        }));
        fold_equijoin_filters(&mut query, Some(&stats_with_feature_ref_only(true)));
        query
    }

    fn dropped_var_reaches_p1() -> Pattern {
        Pattern::Triple(TriplePattern::new(
            Ref::Var(VarId(1)),
            Ref::Sid(feature_pred()),
            Term::Sid(Sid::new(FEAT, "p1")),
        ))
    }

    #[test]
    fn does_not_fold_when_an_embedded_exists_holds_the_dropped_var_in_a_path() {
        // The rename cannot reach a property path, so folding would leave the
        // path reading a variable nothing binds.
        let query = folded_beside_an_exists(vec![Pattern::PropertyPath(
            crate::ir::PropertyPathPattern::new(
                Ref::Var(VarId(1)),
                feature_pred(),
                crate::ir::PathModifier::OneOrMore,
                Ref::Sid(Sid::new(FEAT, "p1")),
            ),
        )]);

        assert_eq!(query.patterns.len(), 4);
        assert_eq!(count_input_var(&query), Some(VarId(1)));
    }

    #[test]
    fn does_not_fold_when_an_embedded_exists_holds_the_dropped_var_in_a_subquery() {
        // The subquery's unprojected variables are its own: renaming one could
        // merge it with another of the same name.
        let query = folded_beside_an_exists(vec![Pattern::Subquery(SubqueryPattern::new(
            vec![VarId(2)],
            vec![dropped_var_reaches_p1()],
        ))]);

        assert_eq!(query.patterns.len(), 4);
        assert_eq!(count_input_var(&query), Some(VarId(1)));
    }

    #[test]
    fn does_not_fold_when_a_post_values_bind_cannot_rename_the_dropped_var() {
        // The fold relies on the rename's own answer: an occurrence it reports
        // a miss on (here a subquery in an EXISTS in a VALUES bind) declines
        // the fold instead of being renamed in part.
        let mut query = shared_feature_query(Function::Eq);
        query.post_values = Some(crate::ir::PostValues {
            vars: Vec::new(),
            rows: Vec::new(),
            then: vec![(
                VarId(9),
                Expression::Exists {
                    patterns: vec![Pattern::Subquery(SubqueryPattern::new(
                        vec![VarId(1)],
                        vec![dropped_var_reaches_p1()],
                    ))],
                    negated: false,
                },
            )],
        });
        fold_equijoin_filters(&mut query, Some(&stats_with_feature_ref_only(true)));

        // Filter and both variables stay; the dropped var is not renamed.
        assert_eq!(query.patterns.len(), 3);
        assert!(query
            .patterns
            .iter()
            .any(|p| matches!(p, Pattern::Filter(_))));
        assert_eq!(count_input_var(&query), Some(VarId(1)));
    }

    #[test]
    fn folds_through_a_container_in_an_embedded_exists() {
        let query =
            folded_beside_an_exists(vec![Pattern::Optional(vec![dropped_var_reaches_p1()])]);

        assert_eq!(query.patterns.len(), 3);
        assert_eq!(count_input_var(&query), Some(VarId(0)));
        let Some(Pattern::Filter(Expression::Exists { patterns: body, .. })) =
            query.patterns.last()
        else {
            panic!("the EXISTS filter stays last: {:?}", query.patterns);
        };
        assert_eq!(body[0].referenced_vars(), vec![VarId(0)]);
    }

    fn eq_filter(a: VarId, b: VarId) -> Pattern {
        Pattern::Filter(Expression::Call {
            func: Function::Eq,
            args: vec![Expression::Var(a), Expression::Var(b)],
        })
    }

    fn feature_triple(s: VarId, o: VarId) -> Pattern {
        Pattern::Triple(TriplePattern::new(
            Ref::Var(s),
            Ref::Sid(feature_pred()),
            Term::Var(o),
        ))
    }

    #[test]
    fn a_declined_filter_does_not_stop_a_later_fold_in_the_scope() {
        // Two foldable filters: `FILTER(?f1 = ?f2)` drops the higher variable
        // (?f2 = VarId(1)) and `FILTER(?g1 = ?g2)` drops VarId(7). The first
        // candidate cannot rename ?f2 because a post-query VALUES bind reads it
        // inside a subquery; the second must still fold.
        let (f1, f2) = (VarId(0), VarId(1));
        let (g1, g2) = (VarId(6), VarId(7));
        let patterns = vec![
            feature_triple(VarId(2), f1),
            feature_triple(VarId(3), f2),
            eq_filter(f1, f2),
            feature_triple(VarId(4), g1),
            feature_triple(VarId(5), g2),
            eq_filter(g1, g2),
        ];
        let mut query = Query {
            context: ParsedContext::default(),
            orig_context: None,
            output: QueryOutput::select_all(vec![f1, g1]),
            patterns,
            reasoning: ReasoningConfig::default(),
            include_system_facts: false,
            union_default_graph: None,
            cypher_vocab: None,
            unmatched_optional: Default::default(),
            rdf_list_view: false,
            grouping: None,
            ordering: Vec::new(),
            order_binds: Vec::new(),
            limit: None,
            offset: None,
            post_values: Some(crate::ir::PostValues {
                vars: Vec::new(),
                rows: Vec::new(),
                then: vec![(
                    VarId(9),
                    Expression::Exists {
                        patterns: vec![Pattern::Subquery(SubqueryPattern::new(
                            vec![f2],
                            vec![dropped_var_reaches_p1()],
                        ))],
                        negated: false,
                    },
                )],
            }),
        };
        fold_equijoin_filters(&mut query, Some(&stats_with_feature_ref_only(true)));

        assert_eq!(query.patterns.len(), 5);
        assert!(matches!(query.patterns[2], Pattern::Filter(_)));
        assert_eq!(query.patterns[1].referenced_vars(), vec![VarId(3), f2]);
        assert_eq!(query.patterns[3].referenced_vars(), vec![VarId(4), g1]);
        assert_eq!(query.patterns[4].referenced_vars(), vec![VarId(5), g1]);
        assert!(query
            .patterns
            .iter()
            .all(|p| !p.referenced_vars().contains(&g2)));
    }

    #[test]
    fn a_declined_filter_does_not_stop_a_later_fold_in_a_subquery() {
        // Same in a subquery scope: the first candidate's rename meets a
        // property path in an EXISTS filter and is skipped; the second folds.
        let (f1, f2) = (VarId(0), VarId(1));
        let (g1, g2) = (VarId(6), VarId(7));
        let path = Pattern::PropertyPath(crate::ir::PropertyPathPattern::new(
            Ref::Var(f2),
            feature_pred(),
            crate::ir::PathModifier::OneOrMore,
            Ref::Sid(Sid::new(FEAT, "p1")),
        ));
        let sq = SubqueryPattern::new(
            vec![f1, g1],
            vec![
                feature_triple(VarId(2), f1),
                feature_triple(VarId(3), f2),
                eq_filter(f1, f2),
                feature_triple(VarId(4), g1),
                feature_triple(VarId(5), g2),
                eq_filter(g1, g2),
                Pattern::Filter(Expression::Exists {
                    patterns: vec![path],
                    negated: false,
                }),
            ],
        );
        let mut query = shared_feature_query(Function::Eq);
        query.patterns = vec![Pattern::Subquery(sq)];
        query.output = QueryOutput::select_all(vec![]);
        fold_equijoin_filters(&mut query, Some(&stats_with_feature_ref_only(true)));

        let Pattern::Subquery(sq) = &query.patterns[0] else {
            panic!("the subquery stays");
        };
        assert_eq!(sq.patterns.len(), 6);
        assert!(matches!(sq.patterns[2], Pattern::Filter(_)));
        assert_eq!(sq.patterns[1].referenced_vars(), vec![VarId(3), f2]);
        assert_eq!(sq.patterns[3].referenced_vars(), vec![VarId(4), g1]);
        assert_eq!(sq.patterns[4].referenced_vars(), vec![VarId(5), g1]);
    }
}
