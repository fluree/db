//! Filter operator
//!
//! This module provides the FilterOperator which wraps a child operator
//! and filters rows based on a predicate expression.
//!
//! # Filter Evaluation Semantics
//!
//! This uses **two-valued logic** (true/false), not SQL 3-valued NULL logic:
//!
//! - **Unbound variables**: Comparisons involving unbound vars yield `false`
//! - **Type mismatches**: Comparisons between incompatible types yield `false`
//!   (except `!=` which yields `true` for mismatched types)
//! - **NaN**: Comparisons involving NaN yield `false` (except `!=` → `true`)
//! - **Logical operators**: Standard boolean logic (AND, OR, NOT)
//!
//! Note: `NOT(unbound_comparison)` evaluates to `true` because the inner
//! comparison returns `false`, which is then negated. This differs from
//! SQL NULL semantics where NULL comparisons propagate.

use crate::binding::{Batch, Binding};
use crate::context::ExecutionContext;
use crate::error::Result;
use crate::eval::PreparedBoolExpression;
use crate::execute::build_where_operators_seeded;
use crate::exists::any_solution;
use crate::ir::triple::{Ref, TriplePattern};
use crate::ir::{Expression, FlakeValue, Pattern};
use crate::operator::{BoxedOperator, Operator, OperatorState};
use crate::seed::{EmptyOperator, SeedOperator};
use crate::var_registry::VarId;
use async_trait::async_trait;
use rustc_hash::{FxHashMap, FxHashSet};
use std::borrow::Cow;
use std::collections::HashSet;
use std::sync::Arc;

use crate::execute::fast_paths_disabled;
use crate::fast_path_common::{extend_subjects_for_predicate_set, try_normalize_pred_sid};
use crate::fast_path_outcome::{stamp_fast_path, FastPathFallback, FastPathOutcome};
use crate::index_scope::{IndexMember, IndexScope, MemberSet};
use fluree_db_core::Sid;

/// Filter rows from a batch using two-valued logic.
///
/// Evaluates `expr` for each row in `batch`. Rows where the expression evaluates
/// to `true` are kept; rows that evaluate to `false` or encounter an error
/// (type mismatch, unbound variable) are filtered out.
///
/// Returns `None` if no rows pass the filter.
pub fn filter_batch(
    batch: Batch,
    expr: &PreparedBoolExpression,
    ctx: &ExecutionContext<'_>,
) -> Result<Option<Batch>> {
    let mut keep = Vec::with_capacity(batch.len());
    for row in batch.rows() {
        keep.push(expr.eval_to_bool_non_strict(&row, Some(ctx))?);
    }
    Ok(batch.filter_rows(&keep))
}

/// Whether the expression embeds a pattern list — EXISTS, NOT EXISTS or a
/// pattern comprehension — which is resolved asynchronously per row.
pub fn contains_exists(expr: &Expression) -> bool {
    let mut found = false;
    expr.for_each_embedded_patterns(&mut |_| found = true);
    found
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct ExistsSemijoinKey {
    subject_var: VarId,
    pred: Sid,
}

/// Cached subject sets for simple correlated EXISTS patterns.
///
/// The cache maps (subject_var, p_id) -> set of matching subject IDs (s_id).
///
/// The key deliberately omits the object position: a cache entry answers
/// "does this subject have *any* object for this predicate". That is only the
/// truth value of the EXISTS when the inner object is a genuinely free
/// variable, so every producer and consumer of an entry must first establish
/// that the object variable carries no binding — see the object-position gates
/// in [`build_exists_semijoin_cache`] and [`try_eval_simple_exists_semijoin`].
#[derive(Default)]
struct ExistsSemijoinCache {
    subjects_by_key: FxHashMap<ExistsSemijoinKey, FxHashSet<u64>>,
}

/// `fast-path outcome` site name for the EXISTS semijoin cache. This path has
/// no `FastPathOperator` to stamp for it, so the cache build stamps its own
/// verdict once per FILTER `open()`.
const EXISTS_SEMIJOIN_SITE: &str = "exists_semijoin";

/// `fast-path outcome` site of the cache over a default graph of several
/// graphs, or of none. It stamps apart from [`EXISTS_SEMIJOIN_SITE`] so a test
/// can tell which of the two read a scope.
const EXISTS_SEMIJOIN_UNION_SITE: &str = "exists_semijoin_union";

/// The graphs a cache entry's subject set is read from: the FILTER's scope.
enum SubjectSource<'a> {
    /// One graph whose index alone answers for it.
    One(IndexMember<'a>),
    /// A default graph of several graphs of one ledger, the index alone
    /// answering for each. `EXISTS { ?x <p> ?o }` holds when some member has a
    /// triple `(x, p, _)`, so the set is the union of the members' sets:
    /// subject ids are ledger-wide, and a set ignores duplicates.
    Union(MemberSet<'a>),
    /// A default graph of none: no subject has any predicate.
    Empty,
}

impl<'a> SubjectSource<'a> {
    /// The source for `ctx`'s scope. `Err` is why the cache over several
    /// graphs declined, which its site stamps. `None` where no cache reads the
    /// scope, as before: one graph with novelty, or no index scope.
    fn of(ctx: &'a ExecutionContext<'_>) -> Option<std::result::Result<Self, FastPathFallback>> {
        Some(match ctx.index_scope()? {
            // A pooled graph has no tree of its own for the cache to walk.
            IndexScope::One(member)
                if member.index_is_current() && !member.store().is_pooled(member.g_id()) =>
            {
                Ok(SubjectSource::One(member))
            }
            IndexScope::One(_) => return None,
            // The union lanes answer to the differential's kill switch; the
            // one-graph cache never has.
            IndexScope::Union(_) | IndexScope::Empty if fast_paths_disabled() => {
                Err(FastPathFallback::KillSwitch)
            }
            IndexScope::Union(set) if !set.all_current() => Err(FastPathFallback::Novelty),
            IndexScope::Union(set) => Ok(SubjectSource::Union(set)),
            IndexScope::Empty => Ok(SubjectSource::Empty),
        })
    }

    fn site(&self) -> &'static str {
        match self {
            SubjectSource::One(_) => EXISTS_SEMIJOIN_SITE,
            SubjectSource::Union(_) | SubjectSource::Empty => EXISTS_SEMIJOIN_UNION_SITE,
        }
    }

    /// The subjects with a triple of predicate `p_id` in the source.
    fn subjects(&self, p_id: u32, tracker: &fluree_db_core::Tracker) -> Result<FxHashSet<u64>> {
        let mut out = FxHashSet::default();
        match self {
            SubjectSource::One(member) => {
                extend_subjects_for_predicate_set(
                    member.store(),
                    member.g_id(),
                    p_id,
                    &mut out,
                    tracker,
                )?;
            }
            SubjectSource::Union(set) => {
                for member in set.members() {
                    extend_subjects_for_predicate_set(
                        set.store(),
                        member.g_id(),
                        p_id,
                        &mut out,
                        tracker,
                    )?;
                }
            }
            SubjectSource::Empty => {}
        }
        Ok(out)
    }
}

/// `(subject_var, predicate, object_var)` of `?s <p> ?o`: a variable subject
/// and object, a bound predicate, no datatype constraint.
fn simple_exists_key(tp: &TriplePattern) -> Option<(VarId, Ref, VarId)> {
    let Ref::Var(sv) = &tp.s else {
        return None;
    };
    if !tp.p_bound() || tp.dtc.is_some() {
        return None;
    }
    Some((*sv, tp.p.clone(), tp.o.as_var()?))
}

/// Collect `(subject_var, predicate, object_var)` for every hoistable
/// `EXISTS { ?s <p> ?o }` in `expr`. `list_view` is set when such an EXISTS
/// reads its triple as RDF lists (`crate::list_view`, the Graph Store `GET`):
/// its rows are then not the predicate's stored rows, and it is not hoisted.
///
/// The object variable is carried out so the caller can reject the pattern
/// when that variable is correlated; `Term::is_bound()` below is a plan-time
/// syntactic test ("is not a variable") and says nothing about whether the
/// variable is bound at runtime.
fn collect_simple_exists_keys(
    expr: &Expression,
    out: &mut Vec<(VarId, Ref, VarId)>,
    list_view: &mut bool,
) {
    match expr {
        Expression::Exists {
            patterns,
            negated: _,
        } => {
            // Only handle EXISTS { ?s <p> ?o } (single triple) here; more complex
            // inner patterns keep the generic per-row seeded execution.
            match patterns.as_slice() {
                [Pattern::Triple(tp)] => out.extend(simple_exists_key(tp)),
                [Pattern::ListView(lv)] => *list_view |= simple_exists_key(&lv.triple).is_some(),
                _ => {}
            }
        }
        Expression::Call { func: _, args } => {
            for a in args {
                collect_simple_exists_keys(a, out, list_view);
            }
        }
        Expression::Map(entries) => {
            for (_, v) in entries {
                collect_simple_exists_keys(v, out, list_view);
            }
        }
        // Scoped iteration / member access: an EXISTS buried in a comprehension
        // body or behind eval-time member access is not a hoistable semijoin key
        // (it references loop locals), so it is opaque to this optimizer.
        Expression::ListComprehension { .. }
        | Expression::Reduce { .. }
        | Expression::ListPredicate { .. }
        | Expression::Member { .. }
        | Expression::PatternComprehension { .. }
        | Expression::Resolved(_) => {}
        Expression::Var(_) | Expression::Const(_) => {}
    }
}

fn build_exists_semijoin_cache(
    expr: &Expression,
    schema: &[VarId],
    ctx: &ExecutionContext<'_>,
) -> Result<Option<ExistsSemijoinCache>> {
    let Some(source) = SubjectSource::of(ctx) else {
        return Ok(None);
    };
    // Every scope arm reads this store: `index_scope` admits a member only
    // when it is read through the context's store.
    let Some(store) = ctx.binary_store() else {
        return Ok(None);
    };

    let mut exists_nodes: Vec<(VarId, Ref, VarId)> = Vec::new();
    let mut list_view = false;
    collect_simple_exists_keys(expr, &mut exists_nodes, &mut list_view);
    if exists_nodes.is_empty() {
        // An EXISTS of the cache's shape read as RDF lists: the
        // cache over several graphs (or none) says why it stood down; the
        // one-graph cache stays silent, as it always has.
        let reason = match &source {
            _ if !list_view => None,
            Ok(SubjectSource::One(_)) => None,
            Err(FastPathFallback::KillSwitch) => Some(FastPathFallback::KillSwitch),
            Ok(SubjectSource::Union(_) | SubjectSource::Empty) | Err(_) => {
                Some(FastPathFallback::ListView)
            }
        };
        if let Some(reason) = reason {
            stamp_fast_path(
                EXISTS_SEMIJOIN_UNION_SITE,
                FastPathOutcome::Fallback(reason),
            );
        }
        return Ok(None);
    }
    let source = match source {
        Ok(source) => source,
        Err(reason) => {
            stamp_fast_path(
                EXISTS_SEMIJOIN_UNION_SITE,
                FastPathOutcome::Fallback(reason),
            );
            return Ok(None);
        }
    };

    // Only cache EXISTS nodes whose correlated var is actually present in the batch schema.
    let schema_vars: HashSet<VarId> = schema.iter().copied().collect();

    let mut cache = ExistsSemijoinCache::default();
    for (sv, pred_ref, ov) in exists_nodes {
        if !schema_vars.contains(&sv) {
            continue;
        }
        // An object var an outer pattern can bind makes this EXISTS ask about
        // one specific object, which the subject-set key cannot express.
        //
        // This is deliberately more conservative than the per-row guard in
        // `try_eval_simple_exists_semijoin`, which declines only rows where the
        // var is actually bound: a var in the schema may still be unbound in a
        // given row (an unmatched OPTIONAL), and those rows would take the
        // semijoin. Cache-build time has no per-row bindings to consult, so the
        // choice is between skipping the entry and speculatively paying a PSOT
        // scan for rows that may all decline. Skipping is the better trade, and
        // it costs only performance — the per-row guard is what keeps the
        // answer right.
        if schema_vars.contains(&ov) {
            continue;
        }
        let Some(pred_sid) = try_normalize_pred_sid(store, &pred_ref) else {
            continue;
        };
        let key = ExistsSemijoinKey {
            subject_var: sv,
            pred: pred_sid.clone(),
        };
        if cache.subjects_by_key.contains_key(&key) {
            continue;
        }

        // Resolve p_id once, then scan PSOT to collect matching subjects.
        let Some(p_id) = store.sid_to_p_id(&pred_sid) else {
            cache.subjects_by_key.insert(key, FxHashSet::default());
            continue;
        };

        cache
            .subjects_by_key
            .insert(key, source.subjects(p_id, &ctx.tracker)?);
    }

    if cache.subjects_by_key.is_empty() {
        stamp_fast_path(
            source.site(),
            FastPathOutcome::Fallback(FastPathFallback::GateDeclined),
        );
        Ok(None)
    } else {
        stamp_fast_path(source.site(), FastPathOutcome::Proceed);
        Ok(Some(cache))
    }
}

/// Check if an EXISTS subquery is uncorrelated with respect to a batch schema.
///
/// An EXISTS is uncorrelated when its pattern variables share no variables with
/// the batch schema — meaning the result is the same regardless of the row.
fn is_uncorrelated_exists(patterns: &[Pattern], batch_schema: &[VarId]) -> bool {
    let schema_vars: HashSet<VarId> = batch_schema.iter().copied().collect();
    let pattern_vars: HashSet<VarId> = patterns
        .iter()
        .flat_map(super::ir::Pattern::referenced_vars)
        .collect();
    pattern_vars.is_disjoint(&schema_vars)
}

/// The seed an `EXISTS` body or a pattern comprehension correlates with: the
/// row's bindings, except that a per-group list (`Binding::Grouped`) seeds as
/// unbound. A list is not a term the pattern can match, and the group row does
/// not bind that variable to one value, so it is free in the pattern, as any
/// variable the grouping does not produce is ([`Expression::row_reads`]).
///
/// No query reaches the list case today, so a debug build asserts it away: a
/// change that makes it reachable fails loudly there and needs its own test.
/// Release builds keep the spec reading above.
fn correlation_seed(batch: &Batch, row_idx: usize) -> SeedOperator {
    let width = batch.schema().len();
    let carries_list =
        (0..width).any(|col| matches!(batch.get_by_col(row_idx, col), Binding::Grouped(_)));
    // Unreachable today: a variable only an EXISTS or comprehension body reads
    // is not a row read, so dependency tracing keeps it out of the group row.
    debug_assert!(
        !carries_list,
        "a per-group list reached an EXISTS / pattern-comprehension seed"
    );
    if !carries_list {
        return SeedOperator::from_batch_row(batch, row_idx);
    }
    let schema: Arc<[VarId]> = Arc::from(batch.schema().to_vec().into_boxed_slice());
    let row = (0..width)
        .map(|col| match batch.get_by_col(row_idx, col) {
            Binding::Grouped(_) => Binding::Unbound,
            other => other.clone(),
        })
        .collect();
    SeedOperator::from_row(schema, row)
}

/// Evaluate a pattern comprehension for a given row (always correlated): run the
/// subquery seeded with the row's bindings, evaluate `projection` per match, and
/// collect the non-null results into a `Binding::List`.
async fn eval_pattern_comprehension_for_row(
    patterns: &[Pattern],
    slot: u32,
    projection: &Expression,
    batch: &Batch,
    row_idx: usize,
    ctx: &ExecutionContext<'_>,
    planning: &crate::temporal_mode::PlanningContext,
) -> Result<Binding> {
    let seed = correlation_seed(batch, row_idx);
    let mut op = crate::analyze::adopt(
        build_where_operators_seeded(Some(Box::new(seed)), patterns, None, None, planning)?,
        slot,
    );
    op.open(ctx).await?;

    // The projection may itself hold an async subquery (a nested EXISTS or
    // pattern comprehension, e.g. `[(a)-->(b) | EXISTS { (b)-->(c) }]`) or a
    // metadata read (`[(a)-->(b) | keys(b)]`). When it does, resolve those per
    // inner match before the synchronous eval.
    let reads = RowReads::of(projection);
    let mut items = Vec::new();
    while let Some(result) = op.next_batch(ctx).await? {
        for r in 0..result.len() {
            let Some(rv) = result.row_view(r) else {
                continue;
            };
            let val = reads
                .resolve(projection, &result, r, ctx, planning)
                .await?
                .try_eval_to_binding(&rv, Some(ctx))?;
            if !matches!(val, Binding::Unbound | Binding::Poisoned) {
                items.push(val);
            }
        }
    }
    op.close();
    Ok(Binding::List(items))
}

/// Pre-evaluate all uncorrelated EXISTS nodes in an expression tree.
///
/// Called once per batch (not per row). Uncorrelated EXISTS subexpressions
/// are evaluated against an empty seed and replaced with boolean constants.
/// Correlated EXISTS nodes are left in place for per-row evaluation.
fn pre_resolve_uncorrelated<'a>(
    expr: &'a Expression,
    batch_schema: &'a [VarId],
    ctx: &'a ExecutionContext<'a>,
    planning: &'a crate::temporal_mode::PlanningContext,
    slots: &'a crate::analyze::ClauseSlots,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Expression>> + Send + 'a>> {
    Box::pin(async move {
        match expr {
            Expression::Exists { patterns, negated } => {
                let slot = slots.next();
                if is_uncorrelated_exists(patterns, batch_schema) {
                    #[expect(clippy::box_default)]
                    let seed: BoxedOperator = Box::new(EmptyOperator::new());
                    let found = any_solution(seed, patterns, slot, None, planning, ctx).await?;
                    Ok(Expression::Const(FlakeValue::Boolean(found != *negated)))
                } else {
                    Ok(expr.clone())
                }
            }
            Expression::Call { func, args } => {
                let mut resolved_args = Vec::with_capacity(args.len());
                for arg in args {
                    resolved_args.push(
                        pre_resolve_uncorrelated(arg, batch_schema, ctx, planning, slots).await?,
                    );
                }
                Ok(Expression::Call {
                    func: func.clone(),
                    args: resolved_args,
                })
            }
            // Recurse into map literals so an uncorrelated EXISTS in a computed
            // entry (`{ok: EXISTS { ... }}`) is resolved once per batch too.
            // Correlated ones are left in place for phase 2 (per-row).
            Expression::Map(entries) => {
                let mut out = Vec::with_capacity(entries.len());
                for (k, v) in entries {
                    out.push((
                        k.clone(),
                        pre_resolve_uncorrelated(v, batch_schema, ctx, planning, slots).await?,
                    ));
                }
                Ok(Expression::Map(out))
            }
            _ => Ok(expr.clone()),
        }
    })
}

fn try_eval_simple_exists_semijoin(
    patterns: &[Pattern],
    negated: bool,
    batch: &Batch,
    row_idx: usize,
    ctx: &ExecutionContext<'_>,
    cache: &ExistsSemijoinCache,
) -> Result<Option<bool>> {
    let Some(store) = ctx.binary_store() else {
        return Ok(None);
    };
    if patterns.len() != 1 {
        return Ok(None);
    }
    let Pattern::Triple(tp) = &patterns[0] else {
        return Ok(None);
    };
    let Ref::Var(subject_var) = &tp.s else {
        return Ok(None);
    };
    if tp.dtc.is_some() {
        return Ok(None);
    }
    if !tp.p_bound() {
        return Ok(None);
    }
    // `Term::is_bound()` is `!is_var()` — a plan-time syntactic test. It rejects
    // a constant object but says nothing about a variable the current row has
    // already bound, and the cache key carries no object at all, so a
    // correlated object would silently be answered as "any object".
    //
    // Testing the row rather than the schema is not merely permissive, it is
    // the correct reading: EXISTS substitutes only the bindings the row
    // actually carries, so a variable left unbound by an unmatched OPTIONAL is
    // a fresh free variable inside the subpattern. For those rows "does this
    // subject have any object for this predicate" is exactly the question being
    // asked, and the semijoin answers it.
    let Some(object_var) = tp.o.as_var() else {
        return Ok(None);
    };
    if batch
        .get(row_idx, object_var)
        .is_some_and(Binding::is_matchable)
    {
        return Ok(None);
    }
    let Some(pred_sid) = try_normalize_pred_sid(store, &tp.p) else {
        return Ok(None);
    };

    let key = ExistsSemijoinKey {
        subject_var: *subject_var,
        pred: pred_sid,
    };
    let Some(subjects) = cache.subjects_by_key.get(&key) else {
        return Ok(None);
    };

    let Some(binding) = batch.get(row_idx, *subject_var) else {
        return Ok(Some(false));
    };
    let s_id = match binding {
        // The cache holds persisted subject ids, and with the cache built
        // (no live novelty in any graph it read) an encoded subject carries
        // one — the common case on an indexed ledger, so it must not drop to
        // the per-row path.
        Binding::EncodedSid { s_id, .. } => Some(*s_id),
        // No subject is in an empty set: skip the dictionary lookup.
        Binding::Sid { .. } if subjects.is_empty() => None,
        // A decoded subject (what the members of a default graph of several
        // graphs bind) costs one dictionary lookup.
        Binding::Sid { sid, .. } => store
            .find_subject_id_by_parts(sid.namespace_code, sid.name.as_ref())
            .map_err(|e| crate::error::QueryError::Internal(format!("sid->s_id: {e}")))?,
        // Anything else keeps the per-row correlated evaluation.
        _ => return Ok(None),
    };

    let has_match = s_id.is_some_and(|id| subjects.contains(&id));
    Ok(Some(if negated { !has_match } else { has_match }))
}

/// Replace remaining (correlated) `Expression::Exists` nodes with per-row constants.
///
/// Called once per row. Evaluates correlated EXISTS subqueries seeded with
/// the current row's bindings and replaces them with `Const(Bool(result))`.
fn resolve_exists_for_row<'a>(
    expr: &'a Expression,
    batch: &'a Batch,
    row_idx: usize,
    ctx: &'a ExecutionContext<'a>,
    cache: Option<&'a ExistsSemijoinCache>,
    planning: &'a crate::temporal_mode::PlanningContext,
    slots: &'a crate::analyze::ClauseSlots,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Expression>> + Send + 'a>> {
    Box::pin(async move {
        match expr {
            Expression::Exists { patterns, negated } => {
                // Taken before any shortcut, so every row numbers its clauses
                // alike.
                let slot = slots.next();
                if let Some(c) = cache {
                    if let Some(result) =
                        try_eval_simple_exists_semijoin(patterns, *negated, batch, row_idx, ctx, c)?
                    {
                        return Ok(Expression::Const(FlakeValue::Boolean(result)));
                    }
                }

                let seed = correlation_seed(batch, row_idx);
                let found =
                    any_solution(Box::new(seed), patterns, slot, None, planning, ctx).await?;
                Ok(Expression::Const(FlakeValue::Boolean(found != *negated)))
            }
            Expression::PatternComprehension {
                patterns,
                projection,
            } => {
                let list = eval_pattern_comprehension_for_row(
                    patterns,
                    slots.next(),
                    projection,
                    batch,
                    row_idx,
                    ctx,
                    planning,
                )
                .await?;
                Ok(Expression::Resolved(Box::new(list)))
            }
            Expression::Call { func, args } => {
                let mut resolved_args = Vec::with_capacity(args.len());
                for arg in args {
                    resolved_args.push(
                        resolve_exists_for_row(arg, batch, row_idx, ctx, cache, planning, slots)
                            .await?,
                    );
                }
                Ok(Expression::Call {
                    func: func.clone(),
                    args: resolved_args,
                })
            }
            // Resolve nested async subqueries inside a map literal too.
            Expression::Map(entries) => {
                let mut out = Vec::with_capacity(entries.len());
                for (k, v) in entries {
                    out.push((
                        k.clone(),
                        resolve_exists_for_row(v, batch, row_idx, ctx, cache, planning, slots)
                            .await?,
                    ));
                }
                Ok(Expression::Map(out))
            }
            // Other variants carry no async subquery (or carry it only behind a
            // loop-local scope, which is rejected at lowering) — clone as-is.
            _ => Ok(expr.clone()),
        }
    })
}

/// What the synchronous evaluator cannot answer in an expression used as a
/// *value* (a BIND, an UNWIND list, a pattern comprehension's projection), and
/// the one place it is resolved for a row before that evaluator runs:
///
/// 1. an embedded EXISTS or pattern comprehension, correlated through the
///    row's bindings (left in place it evaluates to unbound);
/// 2. a Cypher metadata read under a non-root view policy, through the
///    policy-filtered path (the synchronous readers are fail-closed there).
///
/// Every such caller needs both, so they share [`Self::resolve`]. It is the
/// counterpart of what [`RowPredicate`] does for a row filter, without its
/// semijoin cache: each call resolves independently.
#[derive(Clone, Copy)]
pub(crate) struct RowReads {
    has_exists: bool,
    has_metadata: bool,
}

impl RowReads {
    /// The reads of `expr`; computed once, not per row.
    pub(crate) fn of(expr: &Expression) -> Self {
        Self {
            has_exists: contains_exists(expr),
            has_metadata: crate::eval::metadata_resolve::contains_metadata_read(expr),
        }
    }

    /// `expr` (the expression `self` was built from) with those reads replaced
    /// by their values for `batch[row_idx]`, or as it is when it has none.
    pub(crate) async fn resolve<'e>(
        self,
        expr: &'e Expression,
        batch: &Batch,
        row_idx: usize,
        ctx: &ExecutionContext<'_>,
        planning: &crate::temporal_mode::PlanningContext,
    ) -> Result<Cow<'e, Expression>> {
        let mut expr = Cow::Borrowed(expr);
        if self.has_exists {
            let slots = crate::analyze::ClauseSlots::per_row();
            let resolved =
                resolve_exists_for_row(&expr, batch, row_idx, ctx, None, planning, &slots).await?;
            expr = Cow::Owned(resolved);
        }
        if self.has_metadata && !ctx.allow_unfiltered() {
            if let Some(row) = batch.row_view(row_idx) {
                let resolved =
                    crate::eval::metadata_resolve::resolve_row_metadata(&expr, &row, ctx).await?;
                expr = Cow::Owned(resolved);
            }
        }
        Ok(expr)
    }
}

/// Filter a batch using an expression that contains EXISTS subexpressions.
///
/// Two-phase evaluation:
/// 1. Pre-resolve uncorrelated EXISTS once per batch (O(1) per subexpression).
/// 2. For each row, resolve remaining correlated EXISTS per-row, then evaluate.
///
/// If ALL EXISTS subexpressions are uncorrelated, phase 2 skips async work
/// entirely and uses the fast synchronous `filter_batch` path.
async fn filter_batch_with_exists(
    batch: Batch,
    expr: &Expression,
    ctx: &ExecutionContext<'_>,
    cache: Option<&ExistsSemijoinCache>,
    planning: &crate::temporal_mode::PlanningContext,
    needs_metadata: bool,
) -> Result<Option<Batch>> {
    // Phase 1: resolve uncorrelated EXISTS once for the whole batch
    let batch_slots = crate::analyze::ClauseSlots::per_batch();
    let partially_resolved =
        pre_resolve_uncorrelated(expr, batch.schema(), ctx, planning, &batch_slots).await?;

    // If no EXISTS nodes remain and there are no policy-filtered metadata reads
    // to resolve, we can use the fast synchronous path.
    if !needs_metadata && !contains_exists(&partially_resolved) {
        let prepared = PreparedBoolExpression::new(partially_resolved);
        return filter_batch(batch, &prepared, ctx);
    }

    // Phase 2: resolve remaining correlated EXISTS (and metadata) per-row
    let mut keep = Vec::with_capacity(batch.len());
    for (row_idx, row) in batch.rows().enumerate() {
        let resolved_expr = resolve_exists_for_row(
            &partially_resolved,
            &batch,
            row_idx,
            ctx,
            cache,
            planning,
            &crate::analyze::ClauseSlots::per_row(),
        )
        .await?;
        let resolved_expr = if needs_metadata {
            crate::eval::metadata_resolve::resolve_row_metadata(&resolved_expr, &row, ctx).await?
        } else {
            resolved_expr
        };
        keep.push(resolved_expr.eval_to_bool_non_strict(&row, Some(ctx))?);
    }

    Ok(batch.filter_rows(&keep))
}

/// The row predicate of a FILTER or a HAVING: one evaluator for both.
///
/// EXISTS subexpressions resolve through the planner (uncorrelated ones once
/// per batch, correlated ones per row, simple correlated ones through a
/// semijoin cache built at `open`), and a Cypher metadata read under a
/// non-root view policy through the policy-filtered async path. Everything
/// else evaluates synchronously.
pub(crate) struct RowPredicate {
    expr: Expression,
    prepared_expr: PreparedBoolExpression,
    /// Whether the expression contains EXISTS subexpressions (cached)
    has_exists: bool,
    /// Whether the expression contains a Cypher metadata read that must be
    /// policy-filtered asynchronously when a non-root view policy is active.
    has_metadata: bool,
    /// Optional semijoin caches for simple correlated EXISTS patterns.
    exists_semijoin: Option<ExistsSemijoinCache>,
    /// Planning context captured at planner-time for EXISTS subplans.
    planning: crate::temporal_mode::PlanningContext,
}

impl RowPredicate {
    pub(crate) fn new(expr: Expression, planning: crate::temporal_mode::PlanningContext) -> Self {
        let has_exists = contains_exists(&expr);
        let has_metadata = crate::eval::metadata_resolve::contains_metadata_read(&expr);
        let prepared_expr = PreparedBoolExpression::new(expr.clone());
        Self {
            expr,
            prepared_expr,
            has_exists,
            has_metadata,
            exists_semijoin: None,
            planning,
        }
    }

    pub(crate) fn expr(&self) -> &Expression {
        &self.expr
    }

    /// Prepare for rows of `schema` (the semijoin cache for simple EXISTS).
    pub(crate) fn open(&mut self, schema: &[VarId], ctx: &ExecutionContext<'_>) -> Result<()> {
        if self.has_exists {
            self.exists_semijoin = build_exists_semijoin_cache(&self.expr, schema, ctx)?;
        }
        Ok(())
    }

    /// Keep the rows of `batch` the predicate holds for; `None` when none do.
    pub(crate) async fn filter(
        &self,
        batch: Batch,
        ctx: &ExecutionContext<'_>,
    ) -> Result<Option<Batch>> {
        // Cypher metadata reads must be resolved through the policy-filtered
        // async path when a non-root view policy is active (the synchronous
        // readers are fail-closed there).
        let needs_metadata = self.has_metadata && !ctx.allow_unfiltered();
        if self.has_exists || needs_metadata {
            filter_batch_with_exists(
                batch,
                &self.expr,
                ctx,
                self.exists_semijoin.as_ref(),
                &self.planning,
                needs_metadata,
            )
            .await
        } else {
            filter_batch(batch, &self.prepared_expr, ctx)
        }
    }
}

/// Filter operator - applies a predicate to each row from child
///
/// Rows where the filter evaluates to `false` or encounters an error
/// (type mismatch, unbound var) are filtered out.
pub struct FilterOperator {
    /// Child operator providing input rows
    child: BoxedOperator,
    /// The predicate, shared with HAVING
    predicate: RowPredicate,
    /// Output schema (same as child)
    schema: Arc<[VarId]>,
    /// Operator state
    state: OperatorState,
}

impl FilterOperator {
    /// Create a new filter operator with current-state planning context.
    ///
    /// Construction sites that have a captured [`PlanningContext`] should call
    /// [`FilterOperator::new_with_planning`] instead so that FILTER EXISTS
    /// subplans inherit the same temporal mode.
    pub fn new(child: BoxedOperator, expr: Expression) -> Self {
        Self::new_with_planning(
            child,
            expr,
            crate::temporal_mode::PlanningContext::current(),
        )
    }

    /// Create a new filter operator that captures a planning context for any
    /// FILTER EXISTS subplans.
    pub fn new_with_planning(
        child: BoxedOperator,
        expr: Expression,
        planning: crate::temporal_mode::PlanningContext,
    ) -> Self {
        let schema = Arc::from(child.schema().to_vec().into_boxed_slice());
        Self {
            child,
            predicate: RowPredicate::new(expr, planning),
            schema,
            state: OperatorState::Created,
        }
    }

    /// Get the filter expression
    pub fn expr(&self) -> &Expression {
        self.predicate.expr()
    }
}

#[async_trait]
impl Operator for FilterOperator {
    /// Item 11 (F-AUD-7): DECLINE forwarding — a FILTER may reject arbitrarily many
    /// input rows, so producing `k` output can require unboundedly many input rows.
    /// Explicit (was a silent trait-default no-op) so the swallow is observable.
    fn set_row_budget(&mut self, budget: usize) {
        tracing::debug!(
            budget,
            "FILTER row-budget swallowed (unsound to forward: a filter rejects rows)"
        );
    }

    fn plan_children(&self) -> Vec<crate::plan_node::PlanChild<'_>> {
        vec![crate::plan_node::PlanChild::child(self.child.as_ref())]
    }

    fn children_mut(&mut self) -> Vec<&mut crate::operator::BoxedOperator> {
        vec![&mut self.child]
    }
    fn schema(&self) -> &[VarId] {
        &self.schema
    }

    async fn open(&mut self, ctx: &ExecutionContext<'_>) -> Result<()> {
        self.child.open(ctx).await?;
        self.predicate.open(&self.schema, ctx)?;
        self.state = OperatorState::Open;
        Ok(())
    }

    async fn next_batch(&mut self, ctx: &ExecutionContext<'_>) -> Result<Option<Batch>> {
        if self.state != OperatorState::Open {
            return Ok(None);
        }

        loop {
            let batch = match self.child.next_batch(ctx).await? {
                Some(b) => b,
                None => {
                    self.state = OperatorState::Exhausted;
                    return Ok(None);
                }
            };

            if batch.is_empty() {
                continue;
            }

            if let Some(filtered) = self.predicate.filter(batch, ctx).await? {
                return Ok(Some(filtered));
            }
        }
    }

    fn close(&mut self) {
        self.child.close();
        self.state = OperatorState::Closed;
    }

    fn estimated_rows(&self) -> Option<usize> {
        // Estimate: child rows * selectivity (assume 50% for now)
        self.child.estimated_rows().map(|r| r / 2)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ir::triple::{Ref, Term, TriplePattern};
    use crate::ir::FlakeValue;
    use fluree_db_core::Sid;

    #[test]
    fn contains_exists_false_for_var() {
        assert!(!contains_exists(&Expression::Var(VarId(0))));
    }

    #[test]
    fn contains_exists_false_for_const() {
        assert!(!contains_exists(&Expression::Const(FlakeValue::Boolean(
            true
        ))));
    }

    #[test]
    fn contains_exists_true_for_direct() {
        let expr = Expression::Exists {
            patterns: vec![],
            negated: false,
        };
        assert!(contains_exists(&expr));
    }

    #[test]
    fn contains_exists_true_for_negated() {
        let expr = Expression::Exists {
            patterns: vec![],
            negated: true,
        };
        assert!(contains_exists(&expr));
    }

    #[test]
    fn contains_exists_true_nested_in_call() {
        // FILTER(?x = ?y || NOT EXISTS { ... })
        let exists = Expression::Exists {
            patterns: vec![],
            negated: true,
        };
        let eq = Expression::eq(Expression::Var(VarId(0)), Expression::Var(VarId(1)));
        let or = Expression::or(vec![eq, exists]);
        assert!(contains_exists(&or));
    }

    #[test]
    fn contains_exists_false_for_plain_call() {
        let eq = Expression::eq(
            Expression::Var(VarId(0)),
            Expression::Const(FlakeValue::Long(42)),
        );
        assert!(!contains_exists(&eq));
    }

    #[test]
    fn contains_exists_deeply_nested() {
        // AND(OR(true, EXISTS{}), ?x > 5)
        let exists = Expression::Exists {
            patterns: vec![],
            negated: false,
        };
        let inner_or = Expression::or(vec![Expression::Const(FlakeValue::Boolean(true)), exists]);
        let gt = Expression::gt(
            Expression::Var(VarId(0)),
            Expression::Const(FlakeValue::Long(5)),
        );
        let and = Expression::and(vec![inner_or, gt]);
        assert!(contains_exists(&and));
    }

    #[test]
    fn uncorrelated_exists_no_shared_vars() {
        // EXISTS { ?z :p ?w } where batch schema is [?x, ?y]
        let patterns = vec![Pattern::Triple(TriplePattern::new(
            Ref::Var(VarId(10)),
            Ref::Sid(Sid::new(100, "p")),
            Term::Var(VarId(11)),
        ))];
        let schema = &[VarId(0), VarId(1)];
        assert!(is_uncorrelated_exists(&patterns, schema));
    }

    /// The semijoin key carries no object, so the object var has to travel out
    /// of the collector for the caller to test it against the batch schema.
    #[test]
    fn simple_exists_key_carries_object_var() {
        let expr = Expression::Exists {
            patterns: vec![Pattern::Triple(TriplePattern::new(
                Ref::Var(VarId(0)),
                Ref::Sid(Sid::new(100, "member")),
                Term::Var(VarId(7)),
            ))],
            negated: true,
        };
        let mut out = Vec::new();
        collect_simple_exists_keys(&expr, &mut out, &mut false);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].0, VarId(0));
        assert_eq!(out[0].2, VarId(7));
    }

    #[test]
    fn simple_exists_key_declines_constant_object() {
        let expr = Expression::Exists {
            patterns: vec![Pattern::Triple(TriplePattern::new(
                Ref::Var(VarId(0)),
                Ref::Sid(Sid::new(100, "member")),
                Term::Value(FlakeValue::Long(1)),
            ))],
            negated: true,
        };
        let mut out = Vec::new();
        collect_simple_exists_keys(&expr, &mut out, &mut false);
        assert!(out.is_empty());
    }

    #[test]
    fn correlated_exists_shared_vars() {
        // EXISTS { ?x :p ?w } where batch schema is [?x, ?y]
        let patterns = vec![Pattern::Triple(TriplePattern::new(
            Ref::Var(VarId(0)), // shared with schema
            Ref::Sid(Sid::new(100, "p")),
            Term::Var(VarId(11)),
        ))];
        let schema = &[VarId(0), VarId(1)];
        assert!(!is_uncorrelated_exists(&patterns, schema));
    }
}
