//! Statement-level read-path lowering.

use fluree_db_core::{FlakeValue, Sid};
use fluree_db_query::binding::{Binding, UnmatchedOptional};
use fluree_db_query::ir::grouping::{AggregateFn, AggregateSpec, Grouping};
use fluree_db_query::ir::{Pattern, Query, QueryOutput, SubqueryPattern};
use fluree_db_query::parse::encode::IriEncoder;
use fluree_db_query::sort::{SortDirection, SortSpec};
use fluree_db_query::var_registry::VarId;
use fluree_graph_json_ld::ParsedContext;
use fluree_vocab::namespaces::XSD;
use fluree_vocab::xsd_names;

use crate::ast::{
    Expr, FuncCall, Literal, OrderDirection, ProjectionItem, ReadClause, ReturnClause,
    UnwindClause, WithClause,
};

use super::context::LoweringContext;
use super::expr::lower_expr;
use super::pattern::lower_pattern;
use super::{LowerError, Result};

pub fn lower_query<E: IriEncoder>(
    ctx: &mut LoweringContext<'_, E>,
    q: &crate::ast::Query,
) -> Result<Query> {
    if q.union_tail.is_some() {
        return lower_union_query(ctx, q);
    }

    let SingleBranch {
        patterns,
        output,
        ordering,
        limit,
        offset,
        grouping,
    } = lower_single_branch(ctx, q, &[])?;

    Ok(Query {
        context: ParsedContext::new(),
        orig_context: None,
        output,
        patterns,
        grouping,
        ordering,
        order_binds: Vec::new(),
        limit,
        offset,
        reasoning: Default::default(),
        post_values: None,
        // System-fact filter ON — hides f:reifies* from untyped relationship matches.
        include_system_facts: false,
        union_default_graph: None,
        cypher_vocab: None,
        // Cypher null: a later pattern using a var an OPTIONAL MATCH left
        // null matches nothing (SPARQL's unbound would match anything).
        unmatched_optional: UnmatchedOptional::Poisoned,
        rdf_list_view: false,
    })
}

/// Lower a chain of UNION-connected queries into a single top-level
/// `Query` whose WHERE is a `Pattern::Union` of one branch per query.
/// Each branch is wrapped in a `Subquery` so it can carry its own
/// solution modifiers and aggregates.
///
/// Cypher rules enforced here:
/// - **Column-name match.** Every branch must project the same VarIds
///   in the same order. Wildcard projection (`RETURN *`) is rejected
///   in UNION branches because the projected-vars list is opaque
///   (it expands at execution time to whatever is bound).
/// - **Uniform variant.** The openCypher spec disallows mixing
///   `UNION` and `UNION ALL` in the same chain — every join in the
///   chain must use the same variant. We enforce this rather than
///   silently collapsing to a single global bag/set choice.
fn lower_union_query<E: IriEncoder>(
    ctx: &mut LoweringContext<'_, E>,
    q: &crate::ast::Query,
) -> Result<Query> {
    let mut branches: Vec<Vec<Pattern>> = Vec::new();
    let mut union_variant: Option<bool> = None; // Some(true) = UNION ALL, Some(false) = UNION
    let mut projected_vars: Option<Vec<VarId>> = None;

    let mut cursor = q;
    loop {
        // Reject RETURN * in branches — wildcard's projected-vars
        // list is empty at lower time, so column-name compatibility
        // can't be checked. Users must enumerate columns.
        if uses_wildcard_return(cursor) {
            return Err(LowerError::unsupported(
                "RETURN * is rejected in UNION branches — list columns explicitly so column-name compatibility can be checked at lower time",
            ));
        }

        let branch = lower_single_branch(ctx, cursor, &[])?;
        let branch_vars = branch.projected_vars();
        if branch_vars.is_empty() {
            return Err(LowerError::unsupported(
                "UNION branches must project at least one column",
            ));
        }
        match &projected_vars {
            None => projected_vars = Some(branch_vars.clone()),
            Some(existing) if existing != &branch_vars => {
                return Err(LowerError::unsupported(
                    "UNION branches must project the same columns in the same order (Cypher's column-name-match rule)",
                ));
            }
            _ => {}
        }
        branches.push(vec![branch.into_subquery_pattern(branch_vars)]);

        match &cursor.union_tail {
            Some(tail) => {
                match union_variant {
                    None => union_variant = Some(tail.all),
                    Some(prev) if prev != tail.all => {
                        return Err(LowerError::unsupported(
                            "mixing `UNION` and `UNION ALL` in the same chain is not allowed — every join in a UNION chain must use the same variant",
                        ));
                    }
                    _ => {}
                }
                cursor = &tail.right;
            }
            None => break,
        }
    }

    let projected = projected_vars.expect("at least one branch");
    let all = union_variant.unwrap_or(false);
    let output = if all {
        QueryOutput::select_all(projected)
    } else {
        QueryOutput::select_distinct(projected)
    };

    Ok(Query {
        context: ParsedContext::new(),
        orig_context: None,
        output,
        patterns: vec![Pattern::Union(branches)],
        grouping: None,
        ordering: Vec::new(),
        order_binds: Vec::new(),
        limit: None,
        offset: None,
        reasoning: Default::default(),
        post_values: None,
        include_system_facts: false,
        union_default_graph: None,
        cypher_vocab: None,
        // Cypher null: a later pattern using a var an OPTIONAL MATCH left
        // null matches nothing (SPARQL's unbound would match anything).
        unmatched_optional: UnmatchedOptional::Poisoned,
        rdf_list_view: false,
    })
}

/// Augment a subquery's select list with any VarIds referenced by
/// its ORDER BY specs that aren't already in the list.
///
/// SubqueryOperator's pipeline applies `ProjectOperator(select)`
/// BEFORE `SortOperator(ordering)`, so a sort key absent from
/// `select` is dropped before sorting can read it — silently
/// un-sorting the subquery's output. The synthetic property-accessor
/// vars (`?#__prop_*`) emitted by `lower_order_by` for `ORDER BY n.age`
/// are exactly this case.
///
/// Surfacing the extra vars to the outer scope is safe because the
/// `?#`-prefix convention causes the wildcard formatter to filter
/// them out of `RETURN *` output (see `crates/fluree-db-api/src/format/mod.rs`).
fn augment_select_with_sort_vars(mut select: Vec<VarId>, ordering: &[SortSpec]) -> Vec<VarId> {
    for spec in ordering {
        if !select.contains(&spec.var) {
            select.push(spec.var);
        }
    }
    select
}

/// True if the query's RETURN uses `*`. Walks only the head query
/// (the caller iterates the chain).
fn uses_wildcard_return(q: &crate::ast::Query) -> bool {
    q.return_clause
        .items
        .iter()
        .any(|item| matches!(&item.expr, Expr::Var(v) if v.name == "*"))
}

struct SingleBranch {
    patterns: Vec<Pattern>,
    output: QueryOutput,
    ordering: Vec<SortSpec>,
    limit: Option<usize>,
    offset: Option<usize>,
    grouping: Option<Grouping>,
}

impl SingleBranch {
    /// The variables this branch projects, in order. Used to check
    /// column-name compatibility across UNION branches.
    fn projected_vars(&self) -> Vec<VarId> {
        self.output.projected_vars().unwrap_or_default()
    }

    /// Wrap this branch into a `Pattern::Subquery` for use as a UNION
    /// branch. The select list pins which variables surface out of
    /// the branch into the outer Union.
    fn into_subquery_pattern(self, select: Vec<VarId>) -> Pattern {
        // SubqueryOperator applies ProjectOperator BEFORE SortOperator,
        // so any sort key that isn't in `select` is dropped before
        // sorting runs. Augment `select` with vars referenced by
        // ordering. The synthetic property-accessor vars use the
        // `?#__prop_*` naming convention which the wildcard
        // formatter already filters from `RETURN *` output, so
        // surfacing them into the outer scope is invisible to users.
        let augmented_select = augment_select_with_sort_vars(select, &self.ordering);
        let mut sq = SubqueryPattern::new(augmented_select, self.patterns);
        if let Some(limit) = self.limit {
            sq = sq.with_limit(limit);
        }
        if let Some(offset) = self.offset {
            sq = sq.with_offset(offset);
        }
        if !self.ordering.is_empty() {
            sq = sq.with_ordering(self.ordering);
        }
        if let Some(g) = self.grouping {
            sq = sq.with_grouping(g);
        }
        Pattern::Subquery(sq)
    }
}

fn lower_single_branch<E: IriEncoder>(
    ctx: &mut LoweringContext<'_, E>,
    q: &crate::ast::Query,
    outer_scope: &[VarId],
) -> Result<SingleBranch> {
    // Anonymous-hop chains may fuse to a frontier-BFS path only when walk
    // multiplicity is unobservable: DISTINCT output, no aggregates anywhere
    // in the projection or ORDER BY, and no clause that could observe or
    // aggregate per-walk rows (WITH / CALL). See
    // `LoweringContext::fuse_reachability_chains`.
    // Every `Query` node reaches lowering through here — the top level, each
    // UNION branch, and each `CALL { … }` body — so this is the one place the
    // annotation-surface / element-property sets need to be scoped. Save and
    // restore rather than reset: CALL bodies nest inside an enclosing scope.
    let saved_uses = ctx.swap_scope_uses(super::annotation_use::scope_uses(q));
    let saved_fusion = ctx.fuse_reachability_chains;
    ctx.fuse_reachability_chains = q.return_clause.distinct
        && !q
            .return_clause
            .items
            .iter()
            .any(|item| expr_has_aggregate(&item.expr))
        && !q
            .return_clause
            .order_by
            .iter()
            .any(|o| expr_has_aggregate(&o.expr))
        && q.clauses.iter().all(|c| {
            matches!(
                c,
                ReadClause::Match(_)
                    | ReadClause::OptionalMatch(_)
                    | ReadClause::Unwind(_)
                    | ReadClause::InlineRows { .. }
            )
        });
    let result = lower_single_branch_inner(ctx, q, outer_scope);
    ctx.fuse_reachability_chains = saved_fusion;
    ctx.swap_scope_uses(saved_uses);
    result
}

fn lower_single_branch_inner<E: IriEncoder>(
    ctx: &mut LoweringContext<'_, E>,
    q: &crate::ast::Query,
    outer_scope: &[VarId],
) -> Result<SingleBranch> {
    let mut patterns: Vec<Pattern> = Vec::new();
    // Variables visible from an ENCLOSING scope (a CALL body sees its imports);
    // empty at the top level. A `WITH` narrows scope to its projection, so once
    // one is seen the enclosing-scope vars are no longer separately visible —
    // whatever the `WITH` carried forward is already reflected in `patterns`.
    let mut narrowed = false;
    // Imports the last `WITH` carried for correlation without projecting them
    // (`carry_imports`): they are out of scope after it.
    let mut hidden: Vec<VarId> = Vec::new();
    for clause in &q.clauses {
        match clause {
            ReadClause::Match(m) => {
                let mut p = lower_pattern(ctx, &m.pattern)?;
                patterns.append(&mut p);
                if let Some(w) = &m.where_clause {
                    // Property accessors and other side-effecting
                    // sub-expressions append auxiliary triples
                    // before the Filter.
                    let f = lower_expr(ctx, w, &mut patterns)?;
                    patterns.push(Pattern::Filter(f));
                }
            }
            ReadClause::OptionalMatch(m) => {
                let mut inner = lower_pattern(ctx, &m.pattern)?;
                if let Some(w) = &m.where_clause {
                    let f = lower_expr(ctx, w, &mut inner)?;
                    inner.push(Pattern::Filter(f));
                }
                patterns.push(Pattern::Optional(inner));
            }
            ReadClause::With(w) => {
                let (subq, carried) =
                    lower_with(ctx, w, std::mem::take(&mut patterns), outer_scope, &hidden)?;
                patterns.push(Pattern::Subquery(subq));
                narrowed = true;
                hidden = carried;
            }
            ReadClause::Unwind(u) => {
                // `&patterns` ends before the push: the clause-entry scope the
                // alias check reads.
                let unwound = lower_unwind(ctx, u, &patterns, outer_scope)?;
                patterns.push(unwound);
            }
            ReadClause::CallSubquery(call) => {
                // Pipeline clause: outer rows flow INTO the subquery and its
                // RETURN columns continue downstream. Unlike WITH, it does NOT
                // consume the prior patterns — it appends alongside them. The
                // visible scope (which gates valid imports / RETURN collisions /
                // shadowing) is the vars bound by preceding clauses here PLUS the
                // enclosing scope's vars (e.g. a parent CALL's imports), until a
                // WITH narrows them away.
                let mut outer_vars: Vec<VarId> = if narrowed {
                    Vec::new()
                } else {
                    outer_scope.to_vec()
                };
                for v in visible_vars_from_patterns(ctx, &patterns) {
                    if !outer_vars.contains(&v) && !hidden.contains(&v) {
                        outer_vars.push(v);
                    }
                }
                let p = lower_call_subquery(ctx, call, &outer_vars)?;
                patterns.push(p);
            }
            ReadClause::InlineRows { vars, rows } => {
                patterns.push(lower_inline_rows(ctx, vars, rows)?);
            }
        }
    }

    let (output, ordering, limit, offset, group_keys, aggregates, post_binds) =
        lower_return(ctx, &q.return_clause, &mut patterns, outer_scope)?;

    // When the projection mixes aggregates with non-aggregate items,
    // the non-aggregates become GROUP BY keys (Cypher's implicit
    // grouping rule). RETURN has no WHERE/HAVING — those live on WITH.
    // `post_binds` carry aggregate-composite expressions (`count(a)+count(b)`).
    let grouping = Grouping::assemble(group_keys, aggregates, post_binds, None)
        .map_err(|e| LowerError::generic(e.to_string()))?;

    Ok(SingleBranch {
        patterns,
        output,
        ordering,
        limit,
        offset,
        grouping,
    })
}

type LoweredReturn = (
    QueryOutput,
    Vec<SortSpec>,
    Option<usize>,
    Option<usize>,
    Vec<VarId>,
    Vec<AggregateSpec>,
    Vec<(VarId, fluree_db_query::ir::Expression)>,
);

fn lower_return<E: IriEncoder>(
    ctx: &mut LoweringContext<'_, E>,
    r: &ReturnClause,
    patterns: &mut Vec<Pattern>,
    imports: &[VarId],
) -> Result<LoweredReturn> {
    let mut projection = ProjectionState::new(ctx, "RETURN", patterns, imports, &r.items);
    for item in &r.items {
        projection.add_item(ctx, patterns, item)?;
    }

    let output = if projection.saw_star {
        if r.distinct {
            QueryOutput::wildcard_distinct()
        } else {
            QueryOutput::wildcard()
        }
    } else if r.distinct {
        QueryOutput::select_distinct(projection.vars.clone())
    } else {
        QueryOutput::select_all(projection.vars.clone())
    };

    let limit = const_usize(&r.limit)?;
    let offset = const_usize(&r.skip)?;

    let order_by = align_order_by_with_projection(&r.items, &r.order_by);
    reject_order_by_on_list(ctx, &order_by, &projection.list_outputs)?;
    let mut post = Vec::new();
    let ordering = lower_order_by(ctx, &order_by, &mut post)?;

    // GROUP BY keys are only meaningful when aggregates exist; if not,
    // pass an empty list so Grouping::assemble produces None.
    let group_keys = if projection.aggregates.is_empty() {
        Vec::new()
    } else {
        projection.group_keys
    };

    // An ORDER BY on a property of an output node, or on an expression: aggregate
    // first, then join the property or compute the key, and sort (see
    // `reads_after_aggregation`).
    if !projection.aggregates.is_empty()
        && !projection.saw_star
        && reads_after_aggregation(&projection.vars, &post, None, &ordering)
    {
        let grouping = Grouping::assemble(
            group_keys,
            projection.aggregates,
            projection.post_binds,
            None,
        )
        .map_err(|e| LowerError::generic(e.to_string()))?;
        let mut aggregation = SubqueryPattern::new(projection.vars, std::mem::take(patterns));
        if let Some(g) = grouping {
            aggregation = aggregation.with_grouping(g);
        }
        patterns.push(Pattern::Subquery(carry_imports(aggregation, imports)));
        patterns.extend(post);
        return Ok((
            output,
            ordering,
            limit,
            offset,
            Vec::new(),
            Vec::new(),
            Vec::new(),
        ));
    }
    extend_aux(patterns, post);

    Ok((
        output,
        ordering,
        limit,
        offset,
        group_keys,
        projection.aggregates,
        projection.post_binds,
    ))
}

/// Whether an aggregating `WITH` or `RETURN` lowers as two levels: the
/// aggregation, then a stage that joins `post` (the patterns its `WHERE` and
/// `ORDER BY` lowered: property accessors, and binds for expression sort keys)
/// and then filters and sorts. It does when `post` holds anything, provided
/// the second stage can see every read:
/// - a property of an output node (`p.age` with `p` projected) has to be read
///   after aggregation. Joined before it, as one level would, a property with
///   k values repeats every row of the group k times, and `count`, `sum` and
///   `collect` see each row k times;
/// - an expression sort key (`ORDER BY c + 1`) reads the aggregation's
///   outputs, which one level does not have before grouping.
///
/// The two levels are what `WITH p, count(f) AS c WITH p, c WHERE p.age > 30`
/// already lowers to.
///
/// `false` when `post` is empty (one level, as before), or when the second
/// stage could not see a read of `post`, `filter` or the sort keys: only the
/// aggregation's `outputs` and `post`'s own bindings are in scope there. One
/// level then rejects those reads at plan time, as Cypher's scope rule does.
fn reads_after_aggregation(
    outputs: &[VarId],
    post: &[Pattern],
    filter: Option<&fluree_db_query::ir::Expression>,
    ordering: &[SortSpec],
) -> bool {
    let mut visible: std::collections::HashSet<VarId> = outputs.iter().copied().collect();
    for p in post {
        match p {
            // A property accessor (`resolve_property_accessor`):
            // `OPTIONAL { ?node <p> ?#__prop_node_p }`.
            Pattern::Optional(inner) => {
                let [Pattern::Triple(tp)] = inner.as_slice() else {
                    return false;
                };
                let (Some(node), Some(value)) = (tp.s.as_var(), tp.o.as_var()) else {
                    return false;
                };
                if !visible.contains(&node) {
                    return false;
                }
                visible.insert(value);
            }
            Pattern::Bind { var, expr } => {
                if !expr.row_reads().iter().all(|v| visible.contains(v)) {
                    return false;
                }
                visible.insert(*var);
            }
            _ => return false,
        }
    }
    !post.is_empty()
        && filter.is_none_or(|f| f.row_reads().iter().all(|v| visible.contains(v)))
        && ordering.iter().all(|spec| visible.contains(&spec.var))
}

/// Append the auxiliary patterns a `WHERE` or `ORDER BY` lowered, skipping a
/// property accessor the body already joins (the clause-local dedup
/// `resolve_property_accessor` does within one list).
fn extend_aux(patterns: &mut Vec<Pattern>, aux: impl IntoIterator<Item = Pattern>) {
    for p in aux {
        if let Some(key) = property_accessor(&p) {
            if patterns.iter().any(|q| property_accessor(q) == Some(key)) {
                continue;
            }
        }
        patterns.push(p);
    }
}

/// The node and value variables of a property accessor
/// (`resolve_property_accessor`): `OPTIONAL { ?node <p> ?value }`.
fn property_accessor(p: &Pattern) -> Option<(VarId, VarId)> {
    match p {
        Pattern::Optional(inner) => match inner.as_slice() {
            [Pattern::Triple(tp)] => Some((tp.s.as_var()?, tp.o.as_var()?)),
            _ => None,
        },
        _ => None,
    }
}

/// Shared state used while lowering a projection list (RETURN, WITH).
///
/// Each item either: marks `saw_star`, is a bare-var projection
/// (push to `vars` and `group_keys`), is an aggregate (push to
/// `aggregates` + project the aggregate's output VarId), or is a
/// general expression (emit a `Bind` + project the bound VarId,
/// which then participates in GROUP BY as a non-aggregate key).
///
/// `group_keys` holds the non-aggregate projected VarIds. When the
/// projection mixes aggregates with non-aggregate items, Cypher
/// semantics implicitly group by every non-aggregate projection.
/// `Grouping::assemble` consumes `group_keys` as the GROUP BY list,
/// producing `Grouping::Explicit` if both lists are populated and
/// `Grouping::Implicit` for aggregates-only.
struct ProjectionState {
    vars: Vec<VarId>,
    group_keys: Vec<VarId>,
    aggregates: Vec<AggregateSpec>,
    saw_star: bool,
    alias_counter: u32,
    /// Output vars bound to `collect()` — list-valued (a `Binding::List`).
    /// These DO flow out of a `WITH` as a real list and may be projected, fed to
    /// list functions, or `UNWIND`ed downstream. They are tracked only to reject
    /// `ORDER BY` directly on the list: the sort comparator has no meaningful
    /// order for a list value in v1 (see `reject_order_by_on_list`, used by both
    /// the RETURN and WITH paths).
    list_outputs: std::collections::HashSet<VarId>,
    /// Post-aggregation binds: `output_var = <expr over aggregate outputs and
    /// literals>`, for aggregates composed into a larger expression
    /// (`count(a) + count(b)`, `count(m) + 1`, `sum(a) / count(b)`). Fire after
    /// every aggregate is computed, once per group; the ones a `WITH … WHERE`
    /// (lowered to HAVING) reads fire before it, so `WITH p, count(f) + 0 AS c
    /// WHERE c > 1` filters on `c` (`Grouping::binds_before_having`).
    post_binds: Vec<(VarId, fluree_db_query::ir::Expression)>,
    /// Counter for synthetic per-aggregate output vars lifted out of composite
    /// expressions (`?#__agg_N`).
    agg_name_counter: u32,
    /// The clause keyword this projection belongs to (`"RETURN"` / `"WITH"`),
    /// used only to word the alias-collision errors.
    clause: &'static str,
    /// Variables already bound when the clause was *entered* — the snapshot the
    /// alias guard tests against. See [`ProjectionState::check_alias`] for why
    /// this is a clause-entry snapshot rather than a read of the registry or a
    /// per-item recomputation.
    in_scope: std::collections::HashSet<VarId>,
    /// Output VarIds assigned by an earlier `AS` item in this same clause, so a
    /// projection that names one output column twice is rejected rather than
    /// silently emitting one column under two headers.
    assigned: std::collections::HashSet<VarId>,
}

impl ProjectionState {
    /// `items` is read only to decide whether the clause-entry scope snapshot
    /// is needed at all: a projection with no `AS` item can never collide, so
    /// the `visible_vars_from_patterns` walk is skipped entirely. Mirrors
    /// `check_select_aliases` in `fluree-db-sparql`, which returns before its
    /// in-scope walk for the same reason.
    fn new<E: IriEncoder>(
        ctx: &LoweringContext<'_, E>,
        clause: &'static str,
        patterns: &[Pattern],
        imports: &[VarId],
        items: &[ProjectionItem],
    ) -> Self {
        // `imports` are the names a `CALL { … }` body imports. They are not
        // in `patterns` — a CALL body starts with `patterns = []` and the
        // imported variables are seeded per parent row by `SubqueryOperator`
        // — so without them an imported name was invisible here, and
        // `CALL (a) { WITH a.name AS a RETURN a AS z }` clobber-dropped every
        // row. The seed keeps them bound for the whole body, past a `WITH`
        // that does not project them, so they stay in scope here too.
        let in_scope = if items.iter().any(|i| i.alias.is_some()) {
            visible_vars_from_patterns(ctx, patterns)
                .into_iter()
                .chain(imports.iter().copied())
                .collect()
        } else {
            std::collections::HashSet::new()
        };
        Self {
            vars: Vec::new(),
            group_keys: Vec::new(),
            aggregates: Vec::new(),
            saw_star: false,
            alias_counter: 0,
            list_outputs: std::collections::HashSet::new(),
            post_binds: Vec::new(),
            agg_name_counter: 0,
            clause,
            in_scope,
            assigned: std::collections::HashSet::new(),
        }
    }

    /// Claim an output column name for this clause, rejecting a second item
    /// that would produce the same one.
    ///
    /// Covers bare and unaliased items as well as aliases: `RETURN a, a`,
    /// `RETURN a AS a, a` and `RETURN a.name, a.name` all emit two headers
    /// backed by one `VarId`, which any client keying results by column name
    /// reads as one column. Neo4j rejects all of them ("Multiple result
    /// columns with the same name are not supported"). The unaliased label
    /// comes from `projection_label`, which is pure — the synthetic
    /// `?#__ret_N` fallback is skipped because it is unique by construction
    /// and asking for it here would double-bump the counter.
    fn claim_output<E: IriEncoder>(
        &mut self,
        ctx: &mut LoweringContext<'_, E>,
        id: VarId,
    ) -> Result<()> {
        if self.assigned.insert(id) {
            return Ok(());
        }
        let clause = self.clause;
        let name = ctx
            .vars
            .try_name(id)
            .map(ToString::to_string)
            .unwrap_or_else(|| format!("?v{}", id.0));
        Err(LowerError::generic(format!(
            "{clause} produces the output name `{name}` twice — two projected columns cannot \
             share one name, the second would silently overwrite the first. Give each item a \
             distinct name (e.g. `AS {name}2`)."
        )))
    }

    /// Reject a `RETURN` / `WITH` alias that would assign onto a variable the
    /// clause already has in scope, or onto one an earlier item in the same
    /// clause already assigned.
    ///
    /// An alias interns through the statement-wide `VarRegistry`, which is a
    /// name↔id *bijection* (`crates/fluree-db-query/src/var_registry.rs`). So
    /// `RETURN expr AS v` where `v` is already bound does not mint a new
    /// column — it emits a `Pattern::Bind` onto the *bound* variable, and
    /// `BindOperator`'s deliberate clobber prevention
    /// (`crates/fluree-db-query/src/bind.rs`) then either drops the row (the computed
    /// value differs from the existing binding) or keeps the old value (the
    /// computed value is unbound). Either way the projection is silently
    /// `WHERE v = expr`, projecting `v`. This is the same failure the
    /// CALL-subquery guard in `lower_call_branch` diagnoses and rejects; it
    /// was simply never generalized to the top-level projection.
    ///
    /// Two details this guard has to get right:
    ///
    /// 1. `in_scope` is snapshotted at **clause entry**, not read from the
    ///    registry. `WITH pair[0] AS x, pair[1] AS y … OPTIONAL MATCH (x)-[…]->(y)`
    ///    is legal and common: the pattern binds `x`/`y` *after* the alias
    ///    assigns them. A registry-wide check would reject it.
    /// 2. The snapshot is taken **once per clause**, not per item — `add_item`
    ///    pushes its own auxiliary `Optional`/`Bind` patterns into the same
    ///    list, so a per-item recomputation would see item N-1's own bind as
    ///    "already in scope".
    ///
    /// The identity projection `v AS v` never reaches here: `add_item`
    /// projects it bare, with no `Bind`.
    ///
    /// Synthetic `?#__*` variables cannot false-trigger: an alias is a
    /// user-written identifier, and `visible_vars_from_patterns` filters the
    /// synthetic names out of the snapshot anyway.
    fn check_alias<E: IriEncoder>(
        &mut self,
        ctx: &mut LoweringContext<'_, E>,
        item: &ProjectionItem,
    ) -> Result<()> {
        let Some(alias) = &item.alias else {
            return Ok(());
        };
        let alias_id = ctx.intern_var(&alias.name);
        self.claim_output(ctx, alias_id)?;
        let clause = self.clause;
        if self.in_scope.contains(&alias_id) {
            return Err(LowerError::generic(format!(
                "{clause} alias `{name}` is already bound by an earlier clause — assigning \
                 onto it would silently drop rows or discard the projected value instead of \
                 returning it. Alias to a name that is not already bound (e.g. \
                 `AS {name}_value`).",
                name = alias.name
            )));
        }
        Ok(())
    }

    fn add_item<E: IriEncoder>(
        &mut self,
        ctx: &mut LoweringContext<'_, E>,
        patterns: &mut Vec<Pattern>,
        item: &ProjectionItem,
    ) -> Result<()> {
        if let Expr::Var(v) = &item.expr {
            if v.name == "*" {
                self.saw_star = true;
                return Ok(());
            }
            // `x AS x` is `x`; a `Bind` onto an already-bound variable is an
            // equality check, not a projection.
            if item.alias.as_ref().is_none_or(|alias| alias.name == v.name) {
                let id = ctx.intern_var(&v.name);
                self.claim_output(ctx, id)?;
                self.vars.push(id);
                self.group_keys.push(id);
                return Ok(());
            }
        }
        // Every remaining path below mints the item's output VarId from the
        // alias and emits a `Bind` (or an aggregate spec) onto it, so the
        // collision guard belongs here — once, ahead of all of them.
        self.check_alias(ctx, item)?;
        if item.alias.is_none() {
            if let Some(label) = projection_label(&item.expr) {
                let id = ctx.intern_var(&label);
                self.claim_output(ctx, id)?;
            }
        }
        if let Expr::Call(call) = &item.expr {
            if is_aggregate(&call.name) {
                let output_var =
                    aggregate_output_var(ctx, &item.alias, &item.expr, &mut self.alias_counter);
                let input_var = aggregate_input_var(ctx, call, patterns)?;
                let function = build_aggregate_fn(&call.name, call.distinct, input_var)?;
                if call.name.eq_ignore_ascii_case("collect") {
                    self.list_outputs.insert(output_var);
                }
                self.aggregates.push(AggregateSpec {
                    function,
                    output_var,
                });
                self.vars.push(output_var);
                return Ok(());
            }
        }
        // An aggregate composed into a larger expression (`count(m) + 1`,
        // `count(a) + count(b)`, `sum(a) / count(b)`): lift each aggregate to
        // its own spec, then evaluate the surrounding expression as a
        // post-aggregation bind referencing those outputs.
        if expr_has_aggregate(&item.expr) {
            return self.add_aggregate_composite(ctx, patterns, item);
        }
        let lowered = lower_expr(ctx, &item.expr, patterns)?;
        let alias_id = aggregate_output_var(ctx, &item.alias, &item.expr, &mut self.alias_counter);
        patterns.push(Pattern::Bind {
            var: alias_id,
            expr: lowered,
        });
        self.vars.push(alias_id);
        self.group_keys.push(alias_id);
        Ok(())
    }

    fn expand_star<E: IriEncoder>(&mut self, ctx: &LoweringContext<'_, E>, patterns: &[Pattern]) {
        for var in visible_vars_from_patterns(ctx, patterns) {
            if !self.vars.contains(&var) {
                self.vars.push(var);
            }
            if !self.group_keys.contains(&var) {
                self.group_keys.push(var);
            }
        }
    }

    /// Lower a projection item whose expression *contains* aggregates but isn't
    /// a bare aggregate call. Each aggregate sub-expression is lifted into a
    /// spec with a synthetic `?#__agg_N` output; the rewritten expression
    /// (aggregate outputs + literals) becomes a post-aggregation bind to the
    /// item's output variable.
    fn add_aggregate_composite<E: IriEncoder>(
        &mut self,
        ctx: &mut LoweringContext<'_, E>,
        patterns: &mut Vec<Pattern>,
        item: &ProjectionItem,
    ) -> Result<()> {
        let mut rewritten = item.expr.clone();
        extract_aggregates(
            ctx,
            &mut rewritten,
            patterns,
            &mut self.aggregates,
            &mut self.agg_name_counter,
        )?;
        if composite_references_grouping_value(&rewritten) {
            return Err(LowerError::unsupported(
                "an aggregate expression may combine aggregates with literals (e.g. \
                 `count(a) + count(b)`, `count(m) + 1`); referencing a grouping key inside the \
                 expression is deferred — project it separately and reference its alias",
            ));
        }
        let lowered = lower_expr(ctx, &rewritten, patterns)?;
        let output_var =
            aggregate_output_var(ctx, &item.alias, &item.expr, &mut self.alias_counter);
        self.post_binds.push((output_var, lowered));
        self.vars.push(output_var);
        Ok(())
    }
}

/// Rewrite ORDER BY keys that are written as an expression already projected
/// under an alias (e.g. `RETURN f.id AS friendId … ORDER BY f.id`) to reference
/// that alias. Under aggregation the sort runs post-grouping, where only group
/// keys and aggregate outputs survive; re-lowering the bare `f.id` would mint a
/// fresh pre-grouping variable absent from the sorted stream ("Sort variable
/// not found"). Aliasing makes `ORDER BY f.id` behave like `ORDER BY friendId`.
fn align_order_by_with_projection(
    items: &[ProjectionItem],
    order_by: &[crate::ast::OrderItem],
) -> Vec<crate::ast::OrderItem> {
    order_by
        .iter()
        .map(|oi| match projection_alias_for(items, &oi.expr) {
            Some(alias) => crate::ast::OrderItem {
                expr: Expr::Var(alias),
                direction: oi.direction,
            },
            None => oi.clone(),
        })
        .collect()
}

/// The alias a projection item gives to `e`, if any item projects exactly that
/// expression under an alias (bare variable or property accessor only).
fn projection_alias_for(items: &[ProjectionItem], e: &Expr) -> Option<crate::ast::Variable> {
    items.iter().find_map(|it| {
        let alias = it.alias.as_ref()?;
        expr_matches_ignoring_span(&it.expr, e).then(|| alias.clone())
    })
}

/// Structural equality for the projection-key shapes shared by a projection and
/// an ORDER BY — bare variables and property accessors — ignoring source spans
/// (the two occurrences are at different positions).
fn expr_matches_ignoring_span(a: &Expr, b: &Expr) -> bool {
    match (a, b) {
        (Expr::Var(x), Expr::Var(y)) => x.name == y.name,
        (Expr::Prop(xi, xf, _), Expr::Prop(yi, yf, _)) => {
            xf == yf && expr_matches_ignoring_span(xi, yi)
        }
        _ => false,
    }
}

/// Reject ORDER BY keys that reference a `collect()` list. The list carrier
/// (`Binding::Grouped`) is treated as an internal value by the sort comparator
/// (and the join/group key paths), so ordering by it is unsound until real
/// list semantics land. ORDER BY on *other* keys while a list is merely
/// projected is fine — the sort never inspects the list column.
fn reject_order_by_on_list<E: IriEncoder>(
    ctx: &mut LoweringContext<'_, E>,
    order_by: &[crate::ast::OrderItem],
    list_outputs: &std::collections::HashSet<VarId>,
) -> Result<()> {
    for item in order_by {
        if may_yield_list(ctx, &item.expr, list_outputs) {
            return Err(LowerError::unsupported(
                "ORDER BY on a collect() list is not supported in v1 (list ordering is deferred)",
            ));
        }
    }
    Ok(())
}

/// True if `e`'s value may be a `collect()` list output, or a list built from
/// one: the variable bound to it, a `collect()` call, or an expression that
/// passes a list through (`tail(fs)`, `fs + [x]`, `fs[1..]`, `CASE … THEN fs`).
/// An expression that reads such a list but yields something else (`size(fs)`,
/// `any(x IN fs WHERE …)`, a comparison) sorts like any value.
fn may_yield_list<E: IriEncoder>(
    ctx: &mut LoweringContext<'_, E>,
    e: &Expr,
    list_outputs: &std::collections::HashSet<VarId>,
) -> bool {
    use crate::ast::BinOp;
    match e {
        Expr::Var(v) => list_outputs.contains(&ctx.intern_var(&v.name)),
        Expr::Call(c) => {
            c.name.eq_ignore_ascii_case("collect")
                || (!c.name.eq_ignore_ascii_case("size")
                    && !c.name.eq_ignore_ascii_case("length")
                    && c.args.iter().any(|a| may_yield_list(ctx, a, list_outputs)))
        }
        Expr::BinOp(BinOp::Add, a, b, _) => {
            may_yield_list(ctx, a, list_outputs) || may_yield_list(ctx, b, list_outputs)
        }
        // Comparisons, boolean and numeric operators, and the predicates
        // below yield a scalar.
        Expr::BinOp(..)
        | Expr::UnaryOp(..)
        | Expr::In(..)
        | Expr::StartsWith(..)
        | Expr::EndsWith(..)
        | Expr::Contains(..)
        | Expr::RegexMatch(..)
        | Expr::IsNull(..)
        | Expr::IsNotNull(..)
        | Expr::ListPredicate(_) => false,
        Expr::Prop(a, _, _) | Expr::Index(a, _, _) => may_yield_list(ctx, a, list_outputs),
        Expr::List(items, _) => items.iter().any(|e| may_yield_list(ctx, e, list_outputs)),
        Expr::Map(entries, _) => entries
            .iter()
            .any(|(_, v)| may_yield_list(ctx, v, list_outputs)),
        Expr::Case(c) => {
            c.branches
                .iter()
                .any(|(_, res)| may_yield_list(ctx, res, list_outputs))
                || c.else_branch
                    .as_ref()
                    .is_some_and(|e| may_yield_list(ctx, e, list_outputs))
        }
        Expr::ListComprehension(c) => {
            may_yield_list(ctx, &c.list, list_outputs)
                || c.map
                    .as_ref()
                    .is_some_and(|m| may_yield_list(ctx, m, list_outputs))
        }
        Expr::Reduce(r) => {
            may_yield_list(ctx, &r.init, list_outputs)
                || may_yield_list(ctx, &r.list, list_outputs)
                || may_yield_list(ctx, &r.body, list_outputs)
        }
        Expr::MapProjection(mp) => mp.selectors.iter().any(|sel| {
            matches!(sel, crate::ast::MapProjectionSelector::Literal(_, e)
                if may_yield_list(ctx, e, list_outputs))
        }),
        // A pattern comprehension is its own subquery scope; its body does not
        // reference outer collect outputs by variable in a way the sort sees.
        Expr::PatternComprehension(_) | Expr::Lit(_) | Expr::Param(_) | Expr::Exists(_, _, _) => {
            false
        }
    }
}

/// True if `e` contains an aggregate function call anywhere.
fn expr_has_aggregate(e: &Expr) -> bool {
    match e {
        Expr::Call(c) => is_aggregate(&c.name) || c.args.iter().any(expr_has_aggregate),
        Expr::BinOp(_, l, r, _)
        | Expr::In(l, r, _)
        | Expr::StartsWith(l, r, _)
        | Expr::EndsWith(l, r, _)
        | Expr::Contains(l, r, _)
        | Expr::RegexMatch(l, r, _)
        | Expr::Index(l, r, _) => expr_has_aggregate(l) || expr_has_aggregate(r),
        Expr::UnaryOp(_, x, _)
        | Expr::IsNull(x, _)
        | Expr::IsNotNull(x, _)
        | Expr::Prop(x, _, _) => expr_has_aggregate(x),
        Expr::List(items, _) => items.iter().any(expr_has_aggregate),
        Expr::Map(entries, _) => entries.iter().any(|(_, v)| expr_has_aggregate(v)),
        // An aggregate can only legally appear in the list/init position
        // (`[x IN collect(y) | x]`), never in a loop-local scoped body.
        Expr::ListComprehension(c) => expr_has_aggregate(&c.list),
        Expr::Reduce(r) => expr_has_aggregate(&r.init) || expr_has_aggregate(&r.list),
        Expr::ListPredicate(p) => expr_has_aggregate(&p.list),
        Expr::MapProjection(mp) => mp.selectors.iter().any(|sel| {
            matches!(sel, crate::ast::MapProjectionSelector::Literal(_, e) if expr_has_aggregate(e))
        }),
        // A pattern comprehension is its own subquery scope — aggregates inside
        // it don't bubble to the outer projection.
        Expr::PatternComprehension(_) => false,
        Expr::Var(_) | Expr::Lit(_) | Expr::Param(_) | Expr::Case(_) | Expr::Exists(_, _, _) => {
            false
        }
    }
}

/// Replace every aggregate call in `e` with a synthetic `?#__agg_N` variable,
/// pushing the corresponding [`AggregateSpec`] (its input lowered into
/// `patterns`, pre-grouping). After this, `e` references aggregate outputs,
/// literals, and any grouping values left in place.
fn extract_aggregates<E: IriEncoder>(
    ctx: &mut LoweringContext<'_, E>,
    e: &mut Expr,
    patterns: &mut Vec<Pattern>,
    aggregates: &mut Vec<AggregateSpec>,
    counter: &mut u32,
) -> Result<()> {
    // `collect()` is list-valued, so it can only be nested inside a *list*
    // function (`size`/`head`/…) — never in arithmetic / comparison, where it
    // would silently evaluate to null. The flag tracks whether the current
    // position is a direct argument of a list function (propagated through
    // nested list functions like `size(reverse(collect(x)))`).
    extract_aggregates_inner(ctx, e, patterns, aggregates, counter, false)
}

fn extract_aggregates_inner<E: IriEncoder>(
    ctx: &mut LoweringContext<'_, E>,
    e: &mut Expr,
    patterns: &mut Vec<Pattern>,
    aggregates: &mut Vec<AggregateSpec>,
    counter: &mut u32,
    collect_allowed: bool,
) -> Result<()> {
    match e {
        Expr::Call(call) if is_aggregate(&call.name) => {
            if call.name.eq_ignore_ascii_case("collect") && !collect_allowed {
                return Err(LowerError::unsupported(
                    "collect() inside an expression is only supported as the argument of a \
                     list function (size/head/last/tail/reverse) — e.g. `size(collect(x))`",
                ));
            }
            let name = format!("?#__agg_{counter}");
            *counter += 1;
            let output_var = ctx.intern_var(&name);
            let input_var = aggregate_input_var(ctx, call, patterns)?;
            let function = build_aggregate_fn(&call.name, call.distinct, input_var)?;
            aggregates.push(AggregateSpec {
                function,
                output_var,
            });
            *e = Expr::Var(crate::ast::Variable {
                name,
                span: call.span,
            });
            Ok(())
        }
        Expr::Call(call) => {
            // A list function's direct arguments may contain a collect; any
            // other function's arguments may not.
            let allow = is_list_function(&call.name);
            for a in &mut call.args {
                extract_aggregates_inner(ctx, a, patterns, aggregates, counter, allow)?;
            }
            Ok(())
        }
        Expr::BinOp(_, l, r, _)
        | Expr::In(l, r, _)
        | Expr::StartsWith(l, r, _)
        | Expr::EndsWith(l, r, _)
        | Expr::Contains(l, r, _)
        | Expr::RegexMatch(l, r, _)
        | Expr::Index(l, r, _) => {
            extract_aggregates_inner(ctx, l, patterns, aggregates, counter, false)?;
            extract_aggregates_inner(ctx, r, patterns, aggregates, counter, false)
        }
        Expr::UnaryOp(_, x, _)
        | Expr::IsNull(x, _)
        | Expr::IsNotNull(x, _)
        | Expr::Prop(x, _, _) => {
            extract_aggregates_inner(ctx, x, patterns, aggregates, counter, false)
        }
        Expr::List(items, _) => {
            for it in items {
                extract_aggregates_inner(ctx, it, patterns, aggregates, counter, false)?;
            }
            Ok(())
        }
        Expr::Map(entries, _) => {
            for (_, v) in entries {
                extract_aggregates_inner(ctx, v, patterns, aggregates, counter, false)?;
            }
            Ok(())
        }
        // Only the list/init position can carry an aggregate; loop-local scoped
        // bodies can't (and must not have their aggregates hoisted out). The list
        // position is list-consuming, so `collect()` is allowed there
        // (`[x IN collect(p) | x.name]`).
        Expr::ListComprehension(c) => {
            extract_aggregates_inner(ctx, &mut c.list, patterns, aggregates, counter, true)
        }
        Expr::ListPredicate(p) => {
            extract_aggregates_inner(ctx, &mut p.list, patterns, aggregates, counter, true)
        }
        Expr::Reduce(r) => {
            extract_aggregates_inner(ctx, &mut r.init, patterns, aggregates, counter, false)?;
            extract_aggregates_inner(ctx, &mut r.list, patterns, aggregates, counter, true)
        }
        Expr::MapProjection(mp) => {
            for sel in &mut mp.selectors {
                if let crate::ast::MapProjectionSelector::Literal(_, e) = sel {
                    extract_aggregates_inner(ctx, e, patterns, aggregates, counter, false)?;
                }
            }
            Ok(())
        }
        // A pattern comprehension is a self-contained subquery — its inner
        // expressions must not have aggregates hoisted to the outer scope.
        Expr::PatternComprehension(_) => Ok(()),
        Expr::Case(_) | Expr::Exists(_, _, _) => Err(LowerError::unsupported(
            "aggregates inside CASE / EXISTS are not supported in v1",
        )),
        Expr::Var(_) | Expr::Lit(_) | Expr::Param(_) => Ok(()),
    }
}

/// Cypher list functions that consume a list value (and may therefore wrap a
/// `collect()` in an expression).
fn is_list_function(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "size" | "head" | "last" | "tail" | "reverse"
    )
}

/// After [`extract_aggregates`], `e` should reference only aggregate outputs
/// (`?#__agg_*`) and literals. A remaining bare variable or property accessor
/// means the expression mixes a grouping value in — not yet supported.
fn composite_references_grouping_value(e: &Expr) -> bool {
    match e {
        Expr::Var(v) => !v.name.starts_with("?#__agg_"),
        Expr::Prop(_, _, _) => true,
        Expr::BinOp(_, l, r, _)
        | Expr::In(l, r, _)
        | Expr::StartsWith(l, r, _)
        | Expr::EndsWith(l, r, _)
        | Expr::Contains(l, r, _)
        | Expr::RegexMatch(l, r, _)
        | Expr::Index(l, r, _) => {
            composite_references_grouping_value(l) || composite_references_grouping_value(r)
        }
        Expr::UnaryOp(_, x, _) | Expr::IsNull(x, _) | Expr::IsNotNull(x, _) => {
            composite_references_grouping_value(x)
        }
        Expr::Call(c) => c.args.iter().any(composite_references_grouping_value),
        Expr::List(items, _) => items.iter().any(composite_references_grouping_value),
        Expr::Map(entries, _) => entries
            .iter()
            .any(|(_, v)| composite_references_grouping_value(v)),
        // Only the outer-scope list/init can carry a grouping value; loop-local
        // scoped bodies reference internal vars, not grouping keys.
        Expr::ListComprehension(c) => composite_references_grouping_value(&c.list),
        Expr::ListPredicate(p) => composite_references_grouping_value(&p.list),
        Expr::Reduce(r) => {
            composite_references_grouping_value(&r.init)
                || composite_references_grouping_value(&r.list)
        }
        // A map projection reads the node's properties — a grouping value (like a
        // bare property accessor). A pattern comprehension correlates on outer
        // (grouping) variables, so treat it the same.
        Expr::MapProjection(_) | Expr::PatternComprehension(_) => true,
        Expr::Lit(_) | Expr::Param(_) | Expr::Case(_) | Expr::Exists(_, _, _) => false,
    }
}

/// True if `name` is one of the v1-supported Cypher aggregate
/// functions. Non-aggregate functions fall through to the scalar Bind
/// lowering.
fn is_aggregate(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "count" | "sum" | "avg" | "min" | "max" | "collect"
    )
}

/// Build the IR `AggregateFn` for a v1-supported Cypher aggregate,
/// embedding the resolved input variable and DISTINCT semantics. The
/// input var is `None` only for `count(*)` (→ `CountAll`).
fn build_aggregate_fn(name: &str, distinct: bool, input_var: Option<VarId>) -> Result<AggregateFn> {
    use fluree_db_query::ir::InputSemantics;
    let semantics = if distinct {
        InputSemantics::Set
    } else {
        InputSemantics::List
    };
    let lname = name.to_ascii_lowercase();
    Ok(match (lname.as_str(), input_var) {
        ("count", None) => AggregateFn::CountAll,
        ("count", Some(v)) if distinct => AggregateFn::CountDistinct(v),
        ("count", Some(v)) => AggregateFn::Count(v),
        ("sum", Some(v)) => AggregateFn::Sum(v, semantics),
        ("avg", Some(v)) => AggregateFn::Avg(v, semantics),
        ("min", Some(v)) => AggregateFn::Min(v),
        ("max", Some(v)) => AggregateFn::Max(v),
        ("collect", Some(v)) => AggregateFn::Collect(v, semantics),
        // sum/avg/min/max without an argument is already rejected in
        // aggregate_input_var; this arm is unreachable in practice.
        (other, _) => {
            return Err(LowerError::unsupported(format!(
                "{other}() is not a supported aggregate in v1"
            )))
        }
    })
}

/// Resolve the aggregate's input variable: `None` for `count(*)`,
/// a bare-variable VarId for `count(n)` / `sum(n)` / etc., a
/// property-accessor's synthetic VarId for `sum(n.age)`, or a pre-aggregation
/// `Bind` for expression-valued arguments (`sum(n.age * 2)`).
fn aggregate_input_var<E: IriEncoder>(
    ctx: &mut LoweringContext<'_, E>,
    call: &FuncCall,
    aux: &mut Vec<Pattern>,
) -> Result<Option<VarId>> {
    if call.args.is_empty() {
        // count(*) — no input variable; only count takes no argument.
        if !call.name.eq_ignore_ascii_case("count") {
            return Err(LowerError::unsupported(format!(
                "{}(*) is not supported — only count(*) takes no argument",
                call.name
            )));
        }
        return Ok(None);
    }
    if call.args.len() != 1 {
        return Err(LowerError::unsupported(format!(
            "{}() takes exactly one argument in v1",
            call.name
        )));
    }
    match &call.args[0] {
        Expr::Var(v) => Ok(Some(ctx.intern_var(&v.name))),
        Expr::Prop(target, key, _) => {
            let var = crate::lower::expr::resolve_property_accessor(ctx, target, key, aux)?;
            Ok(Some(var))
        }
        // A list-literal argument (structured `collect([a, b])`) lowers to a
        // pre-aggregation Bind that builds the per-row list, then the aggregate
        // gathers those list values into a list of tuples.
        Expr::List(..) => {
            let expr = crate::lower::expr::lower_expr(ctx, &call.args[0], aux)?;
            let var = ctx.fresh_synth();
            aux.push(Pattern::Bind { var, expr });
            Ok(Some(var))
        }
        other => {
            if expr_has_aggregate(other) {
                return Err(LowerError::unsupported(format!(
                    "{}() argument cannot contain another aggregate",
                    call.name
                )));
            }
            let expr = crate::lower::expr::lower_expr(ctx, other, aux)?;
            let var = ctx.fresh_synth();
            aux.push(Pattern::Bind { var, expr });
            Ok(Some(var))
        }
    }
}

/// Mint the output VarId for a projection item: the user's alias if
/// provided, otherwise the projected expression's surface text so the
/// rendered column reads as Neo4j does (`a.name`, `count(m)`). The
/// surface label always contains a `.`, `(`, or operator and so can never
/// collide with a user variable (a bare identifier). Falls back to a
/// synthetic `?#__ret_N` only for expressions we can't render — those
/// still project correctly (the formatter emits every explicit column),
/// they just carry an opaque label.
fn aggregate_output_var<E: IriEncoder>(
    ctx: &mut LoweringContext<'_, E>,
    alias: &Option<crate::ast::Variable>,
    expr: &Expr,
    counter: &mut u32,
) -> VarId {
    match alias {
        Some(a) => ctx.intern_var(&a.name),
        None => match projection_label(expr) {
            Some(label) => ctx.intern_var(&label),
            None => {
                let name = format!("?#__ret_{counter}");
                *counter += 1;
                ctx.intern_var(&name)
            }
        },
    }
}

/// Render a projected expression to its Neo4j column label. Covers the
/// surface forms LDBC / openCypher actually project unaliased; returns
/// `None` for shapes with no obvious textual label.
fn projection_label(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Var(v) => Some(v.name.clone()),
        Expr::Prop(target, key, _) => Some(format!("{}.{}", projection_label(target)?, key)),
        Expr::Call(call) => {
            let args = call
                .args
                .iter()
                .map(|a| projection_label(a).unwrap_or_else(|| "…".to_string()))
                .collect::<Vec<_>>()
                .join(", ");
            let distinct = if call.distinct { "DISTINCT " } else { "" };
            Some(format!("{}({distinct}{args})", call.name))
        }
        _ => None,
    }
}

fn lower_order_by<E: IriEncoder>(
    ctx: &mut LoweringContext<'_, E>,
    items: &[crate::ast::OrderItem],
    aux: &mut Vec<Pattern>,
) -> Result<Vec<SortSpec>> {
    let mut out = Vec::with_capacity(items.len());
    for it in items {
        // ORDER BY accepts a bare variable or a property accessor
        // (`ORDER BY n.age`). The latter resolves through the same
        // helper that handles `n.age` in WHERE/RETURN, emitting the
        // property triple into `aux` so the ordering key is bound
        // before SortSpec evaluates.
        let var = match &it.expr {
            Expr::Var(v) => ctx.intern_var(&v.name),
            Expr::Prop(target, key, _) => {
                crate::lower::expr::resolve_property_accessor(ctx, target, key, aux)?
            }
            // An aggregate ORDER BY key must reference a projected alias (the
            // aggregate is computed by grouping, not re-derivable in a sort
            // Bind). `align_order_by_with_projection` already rewrites a key
            // that matches a projected item to its alias.
            other if expr_has_aggregate(other) => {
                return Err(LowerError::unsupported(
                    "ORDER BY over an aggregate must reference its projected alias \
                     (e.g. `RETURN count(x) AS c ORDER BY c`)",
                ));
            }
            // A general expression key (`ORDER BY toInteger(n.id)`, arithmetic,
            // etc.): lower it to a synthetic pre-sort Bind and order by that var.
            // Property accessors inside it emit their own aux patterns.
            other => {
                let expr = crate::lower::expr::lower_expr(ctx, other, aux)?;
                let var = ctx.fresh_synth();
                aux.push(Pattern::Bind { var, expr });
                var
            }
        };
        let direction = match it.direction {
            OrderDirection::Ascending => SortDirection::Ascending,
            OrderDirection::Descending => SortDirection::Descending,
        };
        out.push(SortSpec { var, direction });
    }
    Ok(out)
}

fn const_usize(e: &Option<Expr>) -> Result<Option<usize>> {
    match e {
        None => Ok(None),
        // openCypher errors on a negative SKIP/LIMIT; reject rather than
        // silently clamping to 0 (which a driver would not expect).
        Some(Expr::Lit(crate::ast::Literal::Integer(n, _))) => {
            if *n < 0 {
                return Err(LowerError::unsupported(
                    "SKIP/LIMIT must be a non-negative integer",
                ));
            }
            Ok(Some(*n as usize))
        }
        Some(_) => Err(LowerError::unsupported(
            "non-literal SKIP/LIMIT is deferred — write a literal integer",
        )),
    }
}

/// Lower a `WITH` clause boundary to a `Pattern::Subquery`. All
/// previously-accumulated patterns become the subquery body. The
/// WITH's projection items become the subquery's select list.
/// WITH-induced modifiers (WHERE, ORDER BY, SKIP, LIMIT) and
/// aggregates apply inside the subquery.
/// Keep a bounded fixed-chain expansion's identity-carrying relationship list
/// alive across a `WITH` that projects its path variable. Without this the
/// list is dropped at the projection boundary, and `relationships(p)` after
/// the `WITH` falls back to the path value — which carries no per-hop
/// reifier, so `r.prop` over it reads nothing.
///
/// **Only valid for a non-aggregating `WITH`.** A grouping projection has
/// already fixed its group keys, so a variable added to `select` here is
/// neither a key nor an aggregate output and reaches the outer scope as a
/// `Binding::Grouped` — which the evaluator asserts against. The caller gates
/// on that; see `lower_with`.
fn augment_select_with_path_rel_lists<E: IriEncoder>(
    ctx: &LoweringContext<'_, E>,
    mut select: Vec<VarId>,
) -> Vec<VarId> {
    for path in select.clone() {
        if let Some(list) = ctx.path_rel_list(path) {
            if !select.contains(&list) {
                select.push(list);
            }
        }
    }
    select
}

/// Returns the subquery and the `imports` it carries without projecting them
/// (see `carry_imports`), which are out of scope after it. `hidden` holds the
/// ones an earlier `WITH` carried, which `WITH *` does not bring back.
fn lower_with<E: IriEncoder>(
    ctx: &mut LoweringContext<'_, E>,
    w: &WithClause,
    mut inner_patterns: Vec<Pattern>,
    imports: &[VarId],
    hidden: &[VarId],
) -> Result<(SubqueryPattern, Vec<VarId>)> {
    let mut projection = ProjectionState::new(ctx, "WITH", &inner_patterns, imports, &w.items);
    for item in &w.items {
        projection.add_item(ctx, &mut inner_patterns, item)?;
    }
    if projection.saw_star {
        projection.expand_star(ctx, &inner_patterns);
        projection.vars.retain(|v| !hidden.contains(v));
        projection.group_keys.retain(|v| !hidden.contains(v));
    }
    let projected = projection.vars.clone();
    let carried_imports = |sq: SubqueryPattern| {
        let carried = imports
            .iter()
            .copied()
            .filter(|v| sq.select.contains(v) && !projected.contains(v))
            .collect();
        (sq, carried)
    };
    // Captured before `projection` is partially moved below; used to reject an
    // ORDER BY on a collect() list (sorting a list value is unsound in v1).
    let list_outputs = projection.list_outputs.clone();
    // Same reason: `projection.aggregates` is moved into `Grouping::assemble`
    // below, but the select-list augmentation that runs after it has to know
    // whether this `WITH` groups.
    let has_aggregates = !projection.aggregates.is_empty();

    // WITH WHERE routing:
    //
    // - If no aggregates are projected, the WHERE filters the
    //   subquery's pre-projection solution stream (regular Filter).
    // - If aggregates are projected, the WHERE is HAVING-shaped: it
    //   evaluates on per-group output rows. We don't try to split a
    //   composite expression into pre-aggregation Filter + HAVING in
    //   v1; the entire WITH WHERE becomes HAVING when aggregates are
    //   present. References to non-aggregate group keys still
    //   evaluate correctly because those bindings survive aggregation.
    //
    // The earlier broken behavior pushed the WHERE into `inner_patterns`
    // as a Filter, which ran before aggregation and made any
    // reference to an aggregate output variable (e.g. `WHERE c > 0`
    // after `count(*) AS c`) silently match zero rows.
    //
    // - With SKIP or LIMIT, the WHERE filters the clause's sliced rows, as
    //   openCypher's WITH applies it to its results: `WITH x ORDER BY x
    //   LIMIT 5 WHERE x > 3` keeps at most two rows. The clause is lowered
    //   without it, and `filter_after_slice` adds the stage that filters.
    //   Without a slice, filtering before or after the sort gives the same
    //   rows, so the WHERE stays in the clause as above.
    //
    // The WHERE's auxiliary patterns (property accessors) and the ORDER BY's
    // (accessors, and binds for expression keys) are lowered into `post` and
    // placed below: in the body, or, when they read a property of an output
    // node of an aggregating WITH, in a stage after the aggregation.
    let mut post: Vec<Pattern> = Vec::new();
    let lowered_where = match &w.where_clause {
        Some(where_expr) => Some(lower_expr(ctx, where_expr, &mut post)?),
        None => None,
    };
    let limit = const_usize(&w.limit)?;
    let offset = const_usize(&w.skip)?;
    let (lowered_where, after_slice) = match lowered_where {
        Some(filter) if limit.is_some() || offset.is_some() => {
            (None, Some((filter, std::mem::take(&mut post))))
        }
        unsliced => (unsliced, None),
    };
    let where_aux = post.len();

    let group_keys = if projection.aggregates.is_empty() {
        Vec::new()
    } else {
        projection.group_keys
    };

    // Align accessor/var keys that match an aliased projection item to that
    // alias (so they survive grouping).
    let order_by = align_order_by_with_projection(&w.items, &w.order_by);
    reject_order_by_on_list(ctx, &order_by, &list_outputs)?;
    let ordering = lower_order_by(ctx, &order_by, &mut post)?;
    // After an aggregating or DISTINCT WITH, a WHERE sees only what the
    // clause projects; after a plain one it also sees the variables before it.
    let scoped = has_aggregates || w.distinct;

    if has_aggregates
        && !projection.saw_star
        && reads_after_aggregation(&projection.vars, &post, lowered_where.as_ref(), &ordering)
    {
        // Two levels: the aggregation, then the property joins, the WHERE as
        // a filter, the sort and the slice, as a second `WITH` would.
        let grouping = Grouping::assemble(
            group_keys,
            projection.aggregates,
            projection.post_binds,
            None,
        )
        .map_err(|e| LowerError::generic(e.to_string()))?;
        let mut aggregation = SubqueryPattern::new(projection.vars.clone(), inner_patterns);
        if let Some(g) = grouping {
            aggregation = aggregation.with_grouping(g);
        }
        let mut stage = vec![Pattern::Subquery(carry_imports(aggregation, imports))];
        stage.extend(post);
        if let Some(filter) = lowered_where {
            stage.push(Pattern::Filter(filter));
        }
        let mut sq = SubqueryPattern::new(
            augment_select_with_sort_vars(projection.vars, &ordering),
            stage,
        );
        if !ordering.is_empty() {
            sq = sq.with_ordering(ordering);
        }
        if let Some(limit) = limit {
            sq = sq.with_limit(limit);
        }
        if let Some(offset) = offset {
            sq = sq.with_offset(offset);
        }
        if w.distinct {
            sq = sq.with_distinct();
        }
        let sq = carry_imports(sq, imports);
        return match after_slice {
            Some(after) => filter_after_slice(ctx, sq, &[], after, scoped)
                .map(|stage| carried_imports(carry_imports(stage, imports))),
            None => Ok(carried_imports(sq)),
        };
    }

    // One level. With aggregates the WHERE is HAVING; without, a Filter over
    // the body, after the patterns it reads.
    let having = if has_aggregates {
        extend_aux(&mut inner_patterns, post);
        lowered_where
    } else {
        let order_aux = post.split_off(where_aux);
        extend_aux(&mut inner_patterns, post);
        if let Some(filter) = lowered_where {
            inner_patterns.push(Pattern::Filter(filter));
        }
        extend_aux(&mut inner_patterns, order_aux);
        None
    };
    let grouping = Grouping::assemble(
        group_keys,
        projection.aggregates,
        projection.post_binds,
        having,
    )
    .map_err(|e| LowerError::generic(e.to_string()))?;

    // SubqueryOperator runs Project BEFORE Sort. Sort keys not in
    // `select` are dropped before the sort can see them, silently
    // un-sorting the result. Augment `select` with any vars the
    // ordering references (the synthetic `?#__prop_*` names stay
    // hidden from `RETURN *` via the wildcard formatter filter).
    let augmented_select = augment_select_with_sort_vars(projection.vars, &ordering);
    // An aggregating `WITH` cannot carry the identity list. `Grouping::assemble`
    // has fixed the group keys by this point, so a list pushed into `select`
    // here is neither a key nor an aggregate output: it arrives at the RETURN
    // as `Binding::Grouped` and trips the evaluator's grouped-binding
    // assertion on any read of it. Dropping it is the documented fallback —
    // `relationships(p)` coalesces back to the path value, which answers
    // `size()`, `type()` and the endpoints correctly and reads `null` for the
    // per-hop properties it cannot carry (see `lower/expr.rs`).
    let mut augmented_select = if has_aggregates {
        augmented_select
    } else {
        augment_select_with_path_rel_lists(ctx, augmented_select)
    };
    // A plain WITH's sliced rows keep the variables before it that the WHERE
    // after the slice reads; the stage drops them again.
    let carried = match &after_slice {
        Some(after) if !scoped => carried_into_where(after, &inner_patterns, &augmented_select),
        _ => Vec::new(),
    };
    augmented_select.extend(&carried);
    let mut sq = SubqueryPattern::new(augmented_select, inner_patterns);

    if !ordering.is_empty() {
        sq = sq.with_ordering(ordering);
    }
    if let Some(limit) = limit {
        sq = sq.with_limit(limit);
    }
    if let Some(offset) = offset {
        sq = sq.with_offset(offset);
    }
    if w.distinct {
        sq = sq.with_distinct();
    }
    if let Some(g) = grouping {
        sq = sq.with_grouping(g);
    }
    let sq = carry_imports(sq, imports);
    match after_slice {
        Some(after) => filter_after_slice(ctx, sq, &carried, after, scoped)
            .map(|stage| carried_imports(carry_imports(stage, imports))),
        None => Ok(carried_imports(sq)),
    }
}

/// Keep a subquery that this lowering builds inside a `CALL (p) { … }` body
/// correlated with the imports it reads (`imports` is empty elsewhere).
///
/// The CALL seeds its imports for each outer row, but a subquery correlates
/// with its parent only on what it selects. A `WITH f` after
/// `MATCH (p)-[:knows]->(f)` selects `f` alone, so it used to run over every
/// `p` and the CALL crossed each outer row with the whole result. Now the
/// subquery:
/// - selects the imports it reads;
/// - groups by them when it groups, so an aggregate counts per import, as
///   `lower_call_branch` already does for a grouping `RETURN`;
/// - pins them, so they are seeded for each row. A slice, a `DISTINCT` and a
///   zero-match `OPTIONAL` then apply per import, as the CALL's per-row
///   semantics have it.
fn carry_imports(mut sq: SubqueryPattern, imports: &[VarId]) -> SubqueryPattern {
    if imports.is_empty() {
        return sq;
    }
    let mut reads: std::collections::HashSet<VarId> = sq
        .patterns
        .iter()
        .flat_map(Pattern::referenced_vars)
        .collect();
    reads.extend(sq.ordering.iter().map(|spec| spec.var));
    if let Some(g) = &sq.grouping {
        reads.extend(g.aggregates().filter_map(|spec| spec.function.input_var()));
        reads.extend(g.binds().flat_map(|(_, expr)| expr.referenced_vars()));
        if let Some(having) = g.having() {
            reads.extend(having.referenced_vars());
        }
    }
    let read: Vec<VarId> = imports
        .iter()
        .copied()
        .filter(|v| reads.contains(v))
        .collect();
    if read.is_empty() {
        return sq;
    }
    for v in &read {
        if !sq.select.contains(v) {
            sq.select.push(*v);
        }
        if !sq.pinned_vars.contains(v) {
            sq.pinned_vars.push(*v);
        }
    }
    if let Some(g) = sq.grouping.take() {
        sq.grouping = Some(prepend_group_keys(g, &read));
    }
    sq
}

/// A sliced `WITH`'s `WHERE`, lowered for the stage after the slice: the
/// filter, and the property accessors it reads.
type AfterSlice = (fluree_db_query::ir::Expression, Vec<Pattern>);

/// What a pattern a `WHERE` lowered reads from the row: a property accessor,
/// its node; anything else, what it references and does not bind.
fn aux_reads(p: &Pattern) -> Vec<VarId> {
    match property_accessor(p) {
        Some((node, _)) => vec![node],
        None => {
            let produced = p.produced_vars();
            p.referenced_vars()
                .into_iter()
                .filter(|v| !produced.contains(v))
                .collect()
        }
    }
}

/// The variables a plain `WITH`'s sliced rows carry for the `WHERE` after the
/// slice: what it reads (an `exists { … }` body included, so the body still
/// correlates with them) that the clause's body binds and `select` does not
/// already hold. A `WHERE` after a plain `WITH` sees the variables before it,
/// as it does with no slice, where the filter runs in the clause's body.
fn carried_into_where(
    (filter, post): &AfterSlice,
    body: &[Pattern],
    select: &[VarId],
) -> Vec<VarId> {
    let bound = fluree_db_query::ir::pattern::produced_vars_of(body);
    let reads = filter
        .referenced_vars()
        .into_iter()
        .chain(post.iter().flat_map(aux_reads));
    let mut carried = Vec::new();
    for var in reads {
        if bound.contains(&var) && !select.contains(&var) && !carried.contains(&var) {
            carried.push(var);
        }
    }
    carried
}

/// The stage after a sliced `WITH` (`inner`, lowered without its `WHERE`):
/// the `WHERE`'s property accessors, then its filter, over the sliced rows.
/// The rows keep the clause's order, as rows do across any `WITH`. The stage
/// repeats `DISTINCT`, because an accessor over a property with several
/// values can repeat a row, and projects what `inner` does, less the
/// `carried` variables.
///
/// An accessor whose value `inner` already carries (a sort key, or a carried
/// variable) is not joined again. When `scoped` (an aggregating or `DISTINCT`
/// clause), a read of anything `inner` does not project is an error, as one
/// level reports a HAVING read of an ungrouped variable, rather than a free
/// variable that matches every node.
fn filter_after_slice<E: IriEncoder>(
    ctx: &LoweringContext<'_, E>,
    inner: SubqueryPattern,
    carried: &[VarId],
    (filter, post): AfterSlice,
    scoped: bool,
) -> Result<SubqueryPattern> {
    let mut visible: std::collections::HashSet<VarId> = inner.select.iter().copied().collect();
    // The first read a scoped clause does not see; a plain one reads as its
    // body did.
    let unseen = |visible: &std::collections::HashSet<VarId>, reads: Vec<VarId>| {
        reads.into_iter().find(|v| scoped && !visible.contains(v))
    };
    let out_of_scope = |var: VarId| {
        LowerError::generic(format!(
            "WITH … WHERE reads `{}`, which is out of scope: after an aggregating or \
             DISTINCT WITH, its WHERE sees only the variables the WITH projects",
            ctx.vars.try_name(var).unwrap_or("?")
        ))
    };
    let select: Vec<VarId> = inner
        .select
        .iter()
        .copied()
        .filter(|v| !carried.contains(v))
        .collect();
    let distinct = inner.distinct;
    let mut stage = vec![Pattern::Subquery(inner)];
    for p in post {
        if property_accessor(&p).is_some_and(|(_, value)| visible.contains(&value)) {
            continue;
        }
        if let Some(var) = unseen(&visible, aux_reads(&p)) {
            return Err(out_of_scope(var));
        }
        visible.extend(p.produced_vars());
        stage.push(p);
    }
    if let Some(var) = unseen(&visible, filter.row_reads()) {
        return Err(out_of_scope(var));
    }
    stage.push(Pattern::Filter(filter));
    let mut sq = SubqueryPattern::new(select, stage);
    if distinct {
        sq = sq.with_distinct();
    }
    Ok(sq)
}

/// Lower a `CALL [(imports)] { … }` subquery clause to a `Pattern::Subquery`.
///
/// The imported variables become the subquery's correlation inputs: they are
/// prepended to the SELECT list so `SubqueryOperator` (which derives
/// correlation from `parent_schema ∩ select`) seeds/hash-joins on them, and so
/// the outer columns survive into the output. The inner RETURN columns are
/// appended as the subquery's new outputs.
fn lower_call_subquery<E: IriEncoder>(
    ctx: &mut LoweringContext<'_, E>,
    call: &crate::ast::CallSubqueryClause,
    outer_vars: &[VarId],
) -> Result<Pattern> {
    let outer_set: std::collections::HashSet<VarId> = outer_vars.iter().copied().collect();

    // Resolve the import list. `CALL (*)` imports the entire visible outer scope
    // (so the body may reference any outer variable, with no shadowing
    // ambiguity); an explicit `CALL (a, b)` imports just those, each of which
    // must already be bound outside (`CALL (x)` for an unbound `x` is invalid).
    let import_vars: Vec<VarId> = if call.import_all {
        outer_vars.to_vec()
    } else {
        let vars: Vec<VarId> = call
            .imports
            .iter()
            .map(|v| ctx.intern_var(&v.name))
            .collect();
        for (v, imp) in vars.iter().zip(&call.imports) {
            if !outer_set.contains(v) {
                return Err(LowerError::unsupported(format!(
                    "CALL imports `{}`, which is not bound in the outer scope — only variables \
                     already bound by a preceding clause can be imported",
                    imp.name
                )));
            }
        }
        vars
    };

    // Walk the (right-recursive) UNION chain, lowering + validating each branch.
    let mut branch_subqueries: Vec<Pattern> = Vec::new();
    let mut projected: Option<Vec<VarId>> = None;
    let mut union_variant: Option<bool> = None; // Some(true) = UNION ALL
    let mut cursor = &*call.query;
    loop {
        let (sq, return_vars) = lower_call_branch(ctx, cursor, &import_vars, &outer_set)?;
        match &projected {
            None => projected = Some(return_vars.clone()),
            Some(existing) if existing != &return_vars => {
                return Err(LowerError::unsupported(
                    "CALL { … UNION … } branches must RETURN the same columns in the same order \
                     (Cypher's column-name-match rule)",
                ));
            }
            _ => {}
        }
        branch_subqueries.push(Pattern::Subquery(sq));

        match &cursor.union_tail {
            Some(tail) => {
                match union_variant {
                    None => union_variant = Some(tail.all),
                    Some(prev) if prev != tail.all => {
                        return Err(LowerError::unsupported(
                            "mixing `UNION` and `UNION ALL` in one CALL body is not allowed — \
                             every join in the chain must use the same variant",
                        ));
                    }
                    _ => {}
                }
                cursor = &tail.right;
            }
            None => break,
        }
    }

    let projected = projected.expect("at least one branch");
    // select = imports (correlation) ++ return columns.
    let mut select = import_vars;
    for rv in projected {
        if !select.contains(&rv) {
            select.push(rv);
        }
    }

    if branch_subqueries.len() == 1 {
        // No UNION: the single branch subquery (its select already = imports ++
        // returns) IS the CALL pattern.
        return Ok(branch_subqueries.pop().expect("one branch"));
    }

    // UNION: the branches become a `Pattern::Union`, wrapped in the CALL
    // subquery so the import seed flows CALL → Union → each branch and the
    // parent-row merge happens once. Plain `UNION` dedups the combined result
    // (DISTINCT on the CALL subquery, keyed per correlation group); `UNION ALL`
    // keeps duplicates.
    let union = Pattern::Union(branch_subqueries.into_iter().map(|p| vec![p]).collect());
    let all = union_variant.unwrap_or(false);
    let mut call_sq = SubqueryPattern::new(select, vec![union]);
    if !all {
        call_sq = call_sq.with_distinct();
    }
    Ok(Pattern::Subquery(call_sq))
}

/// Lower and validate one CALL body branch (one link in the UNION chain) into a
/// `SubqueryPattern` whose select is `imports ++ return columns`, returning the
/// branch's RETURN columns for cross-branch column-compatibility checking.
fn lower_call_branch<E: IriEncoder>(
    ctx: &mut LoweringContext<'_, E>,
    branch_query: &crate::ast::Query,
    import_vars: &[VarId],
    outer_set: &std::collections::HashSet<VarId>,
) -> Result<(SubqueryPattern, Vec<VarId>)> {
    if uses_wildcard_return(branch_query) {
        return Err(LowerError::unsupported(
            "CALL { … } must RETURN explicit columns, not `*` — the subquery's output schema must be statically known",
        ));
    }

    // The branch body sees the CALL's imports as its enclosing scope, so a
    // NESTED CALL inside it can correlate on them.
    let mut branch = lower_single_branch(ctx, branch_query, import_vars)?;
    let return_vars = branch.projected_vars();
    if return_vars.is_empty() {
        return Err(LowerError::unsupported(
            "CALL { … } subquery must RETURN at least one column",
        ));
    }

    // Cypher forbids a subquery RETURN that re-introduces ANY name already bound
    // in the outer scope (not just an import) — the executor would treat the
    // collision as an existing parent var and silently drop the subquery's
    // value. Reject rather than shadow. Synthetic `?#__*` vars are excluded from
    // `outer_set` already, so they can't false-trigger.
    for rv in &return_vars {
        if outer_set.contains(rv) {
            let name = ctx
                .vars
                .try_name(*rv)
                .map(ToString::to_string)
                .unwrap_or_else(|| format!("?v{}", rv.0));
            return Err(LowerError::unsupported(format!(
                "CALL subquery RETURNs `{name}`, which is already bound in the outer scope — \
                 a subquery cannot return a variable that already exists outside it"
            )));
        }
    }

    let mut body_referenced: std::collections::HashSet<VarId> = branch
        .patterns
        .iter()
        .flat_map(Pattern::referenced_vars)
        .collect();
    // Aggregate inputs, post-aggregation binds, and HAVING live under
    // `branch.grouping`, not `branch.patterns`. A body that touches an outer
    // variable only inside an aggregate (`RETURN count(x)`), a composite bind,
    // or a HAVING filter must still be visible to BOTH the strict-shadowing
    // check (else it's silently mis-bound to the outer var) and the correlated-
    // aggregate promotion below (else the aggregate fails to partition per
    // import). Fold those referenced vars in.
    if let Some(g) = &branch.grouping {
        for spec in g.aggregates() {
            if let Some(input) = spec.function.input_var() {
                body_referenced.insert(input);
            }
        }
        for (_, expr) in g.binds() {
            body_referenced.extend(expr.referenced_vars());
        }
        if let Some(having) = g.having() {
            body_referenced.extend(having.referenced_vars());
        }
    }

    // Strict shadowing boundary: the subquery body may only see its imports. A
    // body that references a NON-imported variable whose name also exists in the
    // outer scope is ambiguous — under proper scoped-CALL semantics that inner
    // name is a FRESH variable (the outer one is invisible), but our shared
    // VarRegistry would silently treat it as the outer var (unbound here, since
    // it isn't seeded), yielding wrong results. Reject until real per-subquery
    // scoping lands: rename the inner variable, or import it to correlate.
    let import_set: std::collections::HashSet<VarId> = import_vars.iter().copied().collect();
    for v in &body_referenced {
        if outer_set.contains(v) && !import_set.contains(v) {
            let name = ctx
                .vars
                .try_name(*v)
                .map(ToString::to_string)
                .unwrap_or_else(|| format!("?v{}", v.0));
            return Err(LowerError::unsupported(format!(
                "CALL subquery uses `{name}`, which shares a name with an outer variable but \
                 is not imported — rename the inner variable, or add it to the CALL scope \
                 (`CALL ({name}, …) {{ … }}`) to correlate on it"
            )));
        }
    }

    // Correlated aggregation: a `CALL (p) { … RETURN count(f) }` body lowers to
    // IMPLICIT grouping (no GROUP BY key). Evaluated once + hash-joined (the
    // materialize path SubqueryOperator picks for a large parent), that collapses
    // to a single global aggregate. Cypher semantics group the subquery per
    // import, so promote the body-referenced imports to GROUP BY keys — correct
    // in both per-row and materialize-once modes (a single-valued seed groups to
    // one row either way). Only imports actually bound inside the body qualify;
    // a pure pass-through import isn't available to group on.
    if branch.grouping.is_some() && !import_vars.is_empty() {
        let group_imports: Vec<VarId> = import_vars
            .iter()
            .copied()
            .filter(|v| body_referenced.contains(v))
            .collect();
        if !group_imports.is_empty() {
            branch.grouping = branch
                .grouping
                .take()
                .map(|g| prepend_group_keys(g, &group_imports));
        }
    }

    // select = imports (correlation) ++ return columns.
    let mut select: Vec<VarId> = import_vars.to_vec();
    for rv in &return_vars {
        if !select.contains(rv) {
            select.push(*rv);
        }
    }

    match branch.into_subquery_pattern(select) {
        // Pin the CALL imports: openCypher defines `CALL (p)` as a per-row
        // lateral binding, so `p` must be SEEDED even when the body binds it
        // only via OPTIONAL MATCH (the shared engine's Family-B rule would
        // otherwise leave it unseeded and reconcile at merge, dropping a
        // zero-match parent that `OPTIONAL MATCH … RETURN count(…)` must
        // retain as 0).
        Pattern::Subquery(sq) => Ok((sq.with_pinned_vars(import_vars.to_vec()), return_vars)),
        _ => unreachable!("into_subquery_pattern always yields Pattern::Subquery"),
    }
}

/// Rebuild a `Grouping` with `extra` prepended to its GROUP BY keys (dedup).
/// Turns `Implicit` grouping into `Explicit` so a correlated aggregate is
/// partitioned per imported variable.
fn prepend_group_keys(grouping: Grouping, extra: &[VarId]) -> Grouping {
    let mut group_by: Vec<VarId> = extra.to_vec();
    for v in grouping.group_by_vars() {
        if !group_by.contains(&v) {
            group_by.push(v);
        }
    }
    let aggregates: Vec<AggregateSpec> = grouping.aggregates().cloned().collect();
    let binds: Vec<(VarId, fluree_db_query::ir::Expression)> = grouping.binds().cloned().collect();
    let having = grouping.having().cloned();
    match Grouping::assemble(group_by, aggregates, binds, having) {
        Ok(Some(grouping)) => grouping,
        Ok(None) | Err(_) => unreachable!("non-empty group_by yields Explicit grouping"),
    }
}

fn visible_vars_from_patterns<E: IriEncoder>(
    ctx: &LoweringContext<'_, E>,
    patterns: &[Pattern],
) -> Vec<VarId> {
    let mut out = Vec::new();
    for var in patterns.iter().flat_map(Pattern::produced_vars) {
        if out.contains(&var) {
            continue;
        }
        if ctx
            .vars
            .try_name(var)
            .is_some_and(|name| name.starts_with("?#__"))
        {
            continue;
        }
        out.push(var);
    }
    out
}

/// Lower `UNWIND <list> AS x` to a `Pattern::Values` with one row per
/// list element. v1 supports inline literal lists; `$param`-bound
/// lists need API-layer parameter substitution and are deferred.
fn lower_unwind<E: IriEncoder>(
    ctx: &mut LoweringContext<'_, E>,
    u: &UnwindClause,
    scope: &[Pattern],
    imports: &[VarId],
) -> Result<Pattern> {
    let alias = ctx.intern_var(&u.alias.name);

    // A constant inline list lowers to `Values` (one row per element). Any
    // other (runtime) expression — `UNWIND nodes(path) AS n`, `UNWIND range(..)`
    // — lowers to a `Pattern::Unwind` that the operator explodes per input row.
    //
    // `UNWIND … AS v` introduces a NEW binding, so an alias that is already
    // bound is the same collision fluree/db#1857 is about, one clause over —
    // and it was silently dropping every row:
    //
    //     MATCH (a)-[r:KNOWS]->(b) UNWIND [1, 2, 3] AS a RETURN a   -> 0 rows
    //     MATCH (a)-[r:KNOWS]->(b) UNWIND range(1, 3) AS a RETURN a -> 0 rows
    //     MATCH (a)-[r:KNOWS]->(b) UNWIND labels(a) AS a RETURN a   -> 3 rows
    //
    // The boundary is NOT constant-list vs runtime expression, which is the
    // obvious guess and is wrong — `range(1, 3)` is a runtime expression and
    // still drops. It is whether the list expression REFERENCES the alias.
    // `labels(a)` does, so the planner must keep the `Unwind` downstream of
    // the MATCH, where `UnwindOperator` shadows the column as openCypher
    // wants. An uncorrelated list can float above the MATCH, where the alias
    // is not yet in the child schema, so the operator appends a new column
    // instead of shadowing and the join against the bound value matches
    // nothing.
    //
    // So the one case that works does so by accident of plan ordering, which
    // is not a property the lowering can promise. Rejecting the whole shape is
    // one rule rather than a rule about plan shape, and it is what the rest of
    // this change does with the same collision. No in-repo query uses the
    // shape. Making it work for real means keeping an uncorrelated `Unwind`
    // pinned below its MATCH, which is a planner change, not a lowering one.
    // `imports` covers a name a `CALL { … }` body imports — see
    // `ProjectionState::new`.
    if imports.contains(&alias) || visible_vars_from_patterns(ctx, scope).contains(&alias) {
        return Err(LowerError::generic(format!(
            "UNWIND alias `{}` is already bound by an earlier clause — UNWIND introduces a \
             new binding, so assigning onto a bound name silently drops every row. Unwind \
             into a name that is not already bound (e.g. `AS {}_item`).",
            u.alias.name, u.alias.name
        )));
    }

    match &u.expr {
        Expr::List(items, _) if items.iter().all(|i| matches!(i, Expr::Lit(_))) => {
            let mut rows: Vec<Vec<Binding>> = Vec::with_capacity(items.len());
            for item in items {
                rows.push(vec![literal_to_binding(item)?]);
            }
            Ok(Pattern::Values {
                vars: vec![alias],
                rows,
            })
        }
        Expr::Param(_) => Err(LowerError::unsupported(
            "UNWIND $param requires API-layer parameter substitution; submit pre-substituted UNWIND [a, b, c] AS x in v1",
        )),
        other => {
            let mut aux = Vec::new();
            let list = crate::lower::expr::lower_expr(ctx, other, &mut aux)?;
            // Any auxiliary patterns the list expression needs (e.g. property
            // accessors) must run before the UNWIND.
            aux.push(Pattern::Unwind { var: alias, list });
            // A single pattern is expected by the caller; wrap multiple in the
            // natural sequence via a Union-of-one is wrong, so return the last
            // and prepend aux through the caller. We only ever produce aux for
            // property accessors here, which is rare for an UNWIND source.
            if aux.len() == 1 {
                Ok(aux.pop().unwrap())
            } else {
                Err(LowerError::unsupported(
                    "UNWIND over an expression that needs auxiliary patterns is deferred",
                ))
            }
        }
    }
}

/// Lower a desugared `InlineRows` (constant multi-column row set, produced by
/// the `UNWIND $listOfMaps` → VALUES rewrite) to a `Pattern::Values`.
fn lower_inline_rows<E: IriEncoder>(
    ctx: &mut LoweringContext<'_, E>,
    vars: &[crate::ast::Variable],
    rows: &[Vec<Expr>],
) -> Result<Pattern> {
    let col_vars: Vec<VarId> = vars.iter().map(|v| ctx.intern_var(&v.name)).collect();
    let mut out_rows: Vec<Vec<Binding>> = Vec::with_capacity(rows.len());
    for row in rows {
        if row.len() != col_vars.len() {
            return Err(LowerError::unsupported(
                "internal: InlineRows row width does not match its column count",
            ));
        }
        let mut cells = Vec::with_capacity(row.len());
        for cell in row {
            cells.push(literal_to_binding(cell)?);
        }
        out_rows.push(cells);
    }
    Ok(Pattern::Values {
        vars: col_vars,
        rows: out_rows,
    })
}

fn literal_to_binding(e: &Expr) -> Result<Binding> {
    let lit = match e {
        Expr::Lit(lit) => lit,
        // Constant list/map cells (procedure-shim rows like dbms.components'
        // `versions` column) recurse element-wise.
        Expr::List(items, _) => {
            return items
                .iter()
                .map(literal_to_binding)
                .collect::<Result<Vec<_>>>()
                .map(Binding::List);
        }
        Expr::Map(entries, _) => {
            return entries
                .iter()
                .map(|(k, v)| Ok((std::sync::Arc::from(k.as_str()), literal_to_binding(v)?)))
                .collect::<Result<Vec<_>>>()
                .map(Binding::Map);
        }
        _ => {
            return Err(LowerError::unsupported(
                "UNWIND list elements must be literals in v1 (no nested expressions yet)",
            ));
        }
    };
    Ok(match lit {
        Literal::Integer(n, _) => {
            Binding::lit(FlakeValue::Long(*n), Sid::new(XSD, xsd_names::LONG))
        }
        Literal::Float(f, _) => {
            Binding::lit(FlakeValue::double(*f), Sid::new(XSD, xsd_names::DOUBLE))
        }
        Literal::String(s, _) => Binding::lit(
            FlakeValue::String(s.clone()),
            Sid::new(XSD, xsd_names::STRING),
        ),
        Literal::Bool(b, _) => {
            Binding::lit(FlakeValue::Boolean(*b), Sid::new(XSD, xsd_names::BOOLEAN))
        }
        Literal::Null(_) => Binding::Unbound,
    })
}
