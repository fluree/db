//! Operator tree building
//!
//! Builds the complete operator tree for a query including:
//! WHERE patterns → GROUP BY → Aggregates → HAVING → ORDER BY → PROJECT → DISTINCT → OFFSET → LIMIT

use crate::aggregate::AggregateOperator;
use crate::binary_scan::{lang_tag_equality, EmitMask};
use crate::count_rows::CountRowsOperator;
use crate::distinct::DistinctOperator;
use crate::error::{QueryError, Result};
use crate::eval::PreparedBoolExpression;
use crate::fast_count::{
    count_blank_node_subjects_operator, count_distinct_position_operator,
    count_literal_objects_operator, count_rows_lang_filter_operator,
    count_rows_numeric_compare_operator, count_rows_operator, count_triples_operator,
    sum_compare_as_count_operator, DistinctPosition, NumericCompareOp,
};
use crate::fast_exists_join_count_distinct_object::exists_join_count_distinct_object_operator;
use crate::fast_group_count_firsts::{
    GroupByObjectStarTopKOperator, PredicateGroupCountFirstsOperator,
    PredicateObjectCountFirstsOperator,
};
use crate::fast_label_regex_type::label_regex_type_operator;
use crate::fast_min_max_string::{predicate_min_max_string_operator, MinMaxMode};
use crate::fast_path_outcome::{stamp_fast_path, FastPathFallback, FastPathOutcome};
use crate::fast_path_plus_count_all::{
    property_path_plus_count_all_operator, transitive_path_plus_count_all_operator,
};
use crate::fast_post_order_limit::post_order_desc_limit_operator;
use crate::fast_predicate_scalar_agg::{
    predicate_scalar_agg_operator, DateComponentFn, NumericUnaryFn, ScalarAggKind, SumExprI64,
};
use crate::fast_star_const_order_topk::star_const_ordered_limit_operator;
use crate::fast_string_fold::{predicate_string_fold_operator, StringFoldAgg};
use crate::fast_string_prefix_count_all::{
    string_prefix_count_all_operator, string_prefix_sum_strstarts_operator,
};
use crate::fast_sum_strlen_group_concat::sum_strlen_group_concat_operator;
use crate::fast_union_star_count_all::{UnionCountMode, UnionStarCountAllOperator};
use crate::fast_whole_graph_agg::{
    detect_whole_graph_scalar_aggs, whole_graph_scalar_aggs_operator,
};
use crate::group_aggregate::{GroupAggregateOperator, StreamingAggSpec};
use crate::groupby::GroupByOperator;
use crate::having::HavingOperator;
use crate::index_scope::ScopeKind;
use crate::ir::triple::{Ref, Term, TriplePattern};
use crate::ir::{
    AggregateFn, AggregateSpec, Aggregation, Expression, Grouping, InputSemantics, PathModifier,
    Pattern, Query, QueryOutput, UngroupedProjection,
};
use crate::limit::LimitOperator;
use crate::offset::OffsetOperator;
use crate::operator::inline::InlineOperator;
use crate::operator::BoxedOperator;
use crate::project::ProjectOperator;
use crate::sort::SortDirection;
use crate::sort::SortOperator;
use crate::sort::SortSpec;
use crate::stats_query::{
    count_by_predicate_union_operator, stats_count_by_predicate_operator,
    STATS_COUNT_BY_PREDICATE_UNION_SITE,
};
use crate::temporal_mode::PlanningContext;
use crate::var_registry::VarId;
use fluree_db_core::StatsView;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use super::dependency::{compute_variable_deps, VariableDeps};
use super::where_plan::build_where_operators_with_needed;
use super::where_plan::collect_var_stats;

// ---------------------------------------------------------------------------
// Shared detection helpers
// ---------------------------------------------------------------------------

/// Extract a bound predicate (IRI or SID) from a triple pattern's predicate position.
/// Returns `None` if the predicate is a variable or other non-bound form.
pub(crate) fn extract_bound_predicate(p: &Ref) -> Option<Ref> {
    p.is_bound().then(|| p.clone())
}

/// Validate a triple pattern as `?s <bound_pred> ?o` with no datatype constraint.
/// Returns `(subject_var, bound_predicate, object_var)`.
///
/// **Contract: `?s` and `?o` are distinct variables.** A repeated variable
/// (`{ ?x <p> ?x }`) carries an implicit equality join that the metadata-backed
/// fast paths cannot express — they answer from per-predicate index metadata
/// and never compare the subject to the object — so it is declined here and
/// left to the general pipeline. Callers may rely on distinctness; a detector
/// that destructures a triple itself instead of calling this helper must
/// re-establish it (see `detect_count_distinct_position` and
/// `detect_count_triples`, which admit a variable predicate and so check all
/// three positions pairwise).
pub(crate) fn validate_simple_triple(tp: &TriplePattern) -> Option<(VarId, Ref, VarId)> {
    let Ref::Var(sv) = &tp.s else { return None };
    let pred = extract_bound_predicate(&tp.p)?;
    let Term::Var(ov) = &tp.o else { return None };
    if tp.dtc.is_some() {
        return None;
    }
    if sv == ov {
        return None;
    }
    Some((*sv, pred, *ov))
}

#[derive(Clone)]
struct StarConstOrderTopKSpec {
    subject_var: VarId,
    label_var: VarId,
    label_pred: Ref,
    const_constraints: Vec<(Ref, Term)>,
    numeric_pred: Ref,
    numeric_threshold: crate::ir::triple::Term, // stored as Term::Value for convenience
    limit: usize,
}

/// Detected shape for the reverse-POST `ORDER BY DESC(?o) LIMIT k` fast path.
struct PostOrderDescLimitSpec {
    /// SELECT vars, in projection order (subset of `{subject_var, object_var}`).
    projected: Vec<VarId>,
    subject_var: VarId,
    object_var: VarId,
    /// Predicate whose object is the ORDER BY key.
    anchor_pred: Ref,
    /// Optional `?s rdf:type <Class>` constraint object.
    class_term: Option<Term>,
    distinct: bool,
    limit: usize,
    offset: usize,
}

/// Detect `SELECT ?s ?o WHERE { ?s <p> ?o [ ; ?s a <Class> ] } ORDER BY DESC(?o) LIMIT k`.
///
/// Shape-only (no stats): the object-datatype order-preservation proof and the
/// profitability budget are enforced at runtime by
/// [`post_order_desc_limit_operator`], which bails to the fallback tree on any
/// uncertainty. v1 is DESC-only (the ASC complement is served today by
/// [`detect_star_const_numeric_label_order_limit`] only for its narrow shape).
fn detect_post_order_desc_limit(
    query: &Query,
    stats: Option<&StatsView>,
) -> Option<PostOrderDescLimitSpec> {
    if query.grouping.is_some() || query.post_values.is_some() {
        return None;
    }
    let limit = query.limit?;
    if limit == 0 {
        return None;
    }
    let offset = query.offset.unwrap_or(0);
    if query.ordering.len() != 1 {
        return None;
    }
    let ob = &query.ordering[0];
    if ob.direction != SortDirection::Descending {
        return None;
    }
    let object_var = ob.var;

    // WHERE must be only triple patterns: one anchor `?s <p> ?o`, optionally one
    // `?s rdf:type <Class>`.
    let mut anchor: Option<(VarId, Ref)> = None;
    let mut class_term: Option<Term> = None;
    let mut subject_var: Option<VarId> = None;
    let mut triple_count = 0usize;
    for p in &query.patterns {
        let Pattern::Triple(tp) = p else {
            return None;
        };
        triple_count += 1;
        if triple_count > 2 {
            return None;
        }
        let Ref::Var(sv) = &tp.s else {
            return None;
        };
        match subject_var {
            None => subject_var = Some(*sv),
            Some(x) if x != *sv => return None,
            _ => {}
        }
        if tp.dtc.is_some() {
            return None;
        }
        if matches!(&tp.o, Term::Var(v) if *v == object_var) {
            if anchor.is_some() || !tp.p_bound() {
                return None;
            }
            anchor = Some((*sv, tp.p.clone()));
        } else if tp.p.is_rdf_type() {
            if class_term.is_some() {
                return None;
            }
            match &tp.o {
                Term::Sid(_) | Term::Iri(_) => class_term = Some(tp.o.clone()),
                _ => return None,
            }
        } else {
            return None;
        }
    }

    let (anchor_subject, anchor_pred) = anchor?;
    let subject_var = subject_var?;
    if anchor_subject != subject_var || subject_var == object_var {
        return None;
    }

    // Projection must be a non-empty subset of {subject_var, object_var}.
    let projected = query.output.projected_vars()?;
    if projected.is_empty()
        || projected
            .iter()
            .any(|v| *v != subject_var && *v != object_var)
    {
        return None;
    }

    let distinct = query.output.is_distinct();
    // DISTINCT with the order var projected away (`SELECT DISTINCT ?s ORDER BY
    // DESC(?o)`) has subtle projection/distinct semantics — defer to fallback.
    if distinct && !projected.contains(&object_var) {
        return None;
    }

    // Profitability gate for the `?s a <Class>` shape. The reverse-tail scan
    // walks the ordering predicate newest-first, testing each candidate's class,
    // until it has `offset + limit` survivors — so a *selective* class makes it
    // walk far more rows than the generic plan would by anchoring on the class
    // directly. When stats say so, defer to the generic plan. The bare shape
    // (no class) always wins, and missing stats fall back to the operator's
    // runtime scan budget. (Patterns beyond `?s <p> ?o [; ?s a <Class>]` were
    // already rejected above, so no other selective clause reaches here.)
    if let (Some(class), Some(stats)) = (&class_term, stats) {
        if !post_order_class_is_profitable(stats, &anchor_pred, class, offset.saturating_add(limit))
        {
            return None;
        }
    }

    Some(PostOrderDescLimitSpec {
        projected,
        subject_var,
        object_var,
        anchor_pred,
        class_term,
        distinct,
        limit,
        offset,
    })
}

/// Heuristic: is the reverse-POST tail scan cheaper than the generic plan's
/// option of anchoring on `<Class>`?
///
/// Estimates the rows the tail scan must inspect to collect `need` class
/// members — `need / survivor_fraction`, where `survivor_fraction` ≈
/// `class_count / ndv_subjects(anchor)` — and compares it to `class_count` (the
/// generic class-anchor scan). Returns `true` (profitable) when the tail scan is
/// no larger, or when stats are missing for either side (the operator's runtime
/// budget is then the backstop). A class with no recorded members is not
/// profitable (the tail scan would never fill `need`).
fn post_order_class_is_profitable(
    stats: &StatsView,
    anchor_pred: &Ref,
    class: &Term,
    need: usize,
) -> bool {
    let prop = match anchor_pred {
        Ref::Sid(s) => stats.get_property(s),
        Ref::Iri(i) => stats.get_property_by_iri(i),
        Ref::Var(_) => None,
    };
    let class_count = match class {
        Term::Sid(s) => stats.get_class_count(s),
        Term::Iri(i) => stats.get_class_count_by_iri(i),
        _ => None,
    };
    // Missing stats on either side → can't judge; let it run (runtime budget guards).
    let (Some(prop), Some(class_count)) = (prop, class_count) else {
        return true;
    };
    if class_count == 0 {
        return false; // no members ⇒ tail scan can never fill `need`
    }
    let ndv_subjects = prop.ndv_subjects.max(1) as f64;
    let survivor_fraction = (class_count as f64 / ndv_subjects).clamp(f64::MIN_POSITIVE, 1.0);
    let expected_inspect = need as f64 / survivor_fraction;
    // Tail scan inspects ~expected_inspect rows; the generic plan can anchor on
    // the class (~class_count rows). Prefer the tail scan only when it is the
    // smaller scan.
    expected_inspect <= class_count as f64
}

/// Detect a common benchmark shape:
/// - Same-subject star constraints with **constant IRI-ref objects**: `?s <p> <o>`
/// - One numeric predicate with `FILTER(?v > K)` used only as an existence constraint
/// - One label predicate whose object var is ORDER BY key
/// - SELECT DISTINCT of exactly `(?s, ?label)` plus `ORDER BY ?label LIMIT k`
fn detect_star_const_numeric_label_order_limit(query: &Query) -> Option<StarConstOrderTopKSpec> {
    if !query.output.is_distinct() || query.offset.is_some() || query.grouping.is_some() {
        return None;
    }
    let limit = query.limit?;
    if limit == 0 {
        return None;
    }
    if query.ordering.len() != 1 {
        return None;
    }
    let ob = &query.ordering[0];
    if ob.direction != SortDirection::Ascending {
        return None;
    }
    let label_var = ob.var;

    // Must select exactly (?s, ?label) in any order.
    let select_vars = query.output.projected_vars()?;
    if select_vars.len() != 2 || !select_vars.contains(&label_var) {
        return None;
    }

    // Only triples + a single FILTER.
    let mut triples: Vec<&TriplePattern> = Vec::new();
    let mut filters: Vec<&crate::ir::Expression> = Vec::new();
    for p in &query.patterns {
        match p {
            crate::ir::Pattern::Triple(tp) => triples.push(tp),
            crate::ir::Pattern::Filter(expr) => filters.push(expr),
            _ => return None,
        }
    }
    if triples.len() < 3 || filters.len() != 1 {
        return None;
    }

    // All triples share the same subject var.
    let mut subject_var: Option<VarId> = None;
    for tp in &triples {
        let Ref::Var(sv) = &tp.s else { return None };
        match subject_var {
            None => subject_var = Some(*sv),
            Some(x) if x != *sv => return None,
            _ => {}
        }
        if tp.dtc.is_some() {
            return None;
        }
        if !tp.p_bound() {
            return None;
        }
    }
    let subject_var = subject_var?;
    if label_var == subject_var || !select_vars.contains(&subject_var) {
        return None;
    }

    // Find the label triple: ?s <p_label> ?label where ?label is ORDER BY var.
    let mut label_pred: Option<Ref> = None;
    for tp in &triples {
        if matches!(&tp.o, Term::Var(v) if *v == label_var) {
            if label_pred.is_some() {
                return None;
            }
            label_pred = Some(tp.p.clone());
        }
    }
    let label_pred = label_pred?;

    // Extract numeric threshold from FILTER(?v > K) and find matching triple ?s <p_num> ?v.
    let (value_var, thr_value) = extract_simple_gt_threshold(filters[0])?;
    let mut numeric_pred: Option<Ref> = None;
    for tp in &triples {
        if matches!(&tp.o, Term::Var(v) if *v == value_var) {
            if numeric_pred.is_some() {
                return None;
            }
            numeric_pred = Some(tp.p.clone());
        }
    }
    let numeric_pred = numeric_pred?;
    // Numeric var must not be selected.
    if select_vars.contains(&value_var) {
        return None;
    }

    // All remaining triples must be constant IRI-ref object constraints: ?s <p> <oRef>
    let mut const_constraints: Vec<(Ref, Term)> = Vec::new();
    for tp in &triples {
        if tp.p == label_pred && matches!(&tp.o, Term::Var(v) if *v == label_var) {
            continue;
        }
        if tp.p == numeric_pred && matches!(&tp.o, Term::Var(v) if *v == value_var) {
            continue;
        }
        match &tp.o {
            Term::Sid(_) | Term::Iri(_) => const_constraints.push((tp.p.clone(), tp.o.clone())),
            _ => return None,
        }
    }
    if const_constraints.is_empty() {
        return None;
    }

    Some(StarConstOrderTopKSpec {
        subject_var,
        label_var,
        label_pred,
        const_constraints,
        numeric_pred,
        numeric_threshold: Term::Value(thr_value),
        limit,
    })
}

fn extract_simple_gt_threshold(
    expr: &crate::ir::Expression,
) -> Option<(VarId, fluree_db_core::FlakeValue)> {
    let (var, op, threshold) = extract_simple_numeric_compare_threshold(expr)?;
    if op != NumericCompareOp::Gt {
        return None;
    }
    Some((var, threshold))
}

fn extract_simple_numeric_compare_threshold(
    expr: &crate::ir::Expression,
) -> Option<(VarId, NumericCompareOp, fluree_db_core::FlakeValue)> {
    use crate::ir::{Expression, FlakeValue, Function};
    let Expression::Call { func, args } = expr else {
        return None;
    };
    if args.len() != 2 {
        return None;
    }
    // Long/Double, plus exact integer (BigInt) and decimal constants — the
    // numeric-compare fast paths now encode all of these into the matching
    // order-preserving key space, so `FILTER(?v > 0.1)` and `FILTER(?n > big)`
    // can take the pushdown rather than always deferring to the general scan.
    let const_to_flake = |c: &FlakeValue| match c {
        FlakeValue::Long(n) => Some(fluree_db_core::FlakeValue::Long(*n)),
        FlakeValue::Double(d) => Some(fluree_db_core::FlakeValue::Double(*d)),
        FlakeValue::Decimal(d) => Some(fluree_db_core::FlakeValue::Decimal(d.clone())),
        FlakeValue::BigInt(b) => Some(fluree_db_core::FlakeValue::BigInt(b.clone())),
        _ => None,
    };
    let direct_op = match *func {
        Function::Gt => NumericCompareOp::Gt,
        Function::Ge => NumericCompareOp::Ge,
        Function::Lt => NumericCompareOp::Lt,
        Function::Le => NumericCompareOp::Le,
        _ => return None,
    };
    let reverse_op = match direct_op {
        NumericCompareOp::Gt => NumericCompareOp::Lt,
        NumericCompareOp::Ge => NumericCompareOp::Le,
        NumericCompareOp::Lt => NumericCompareOp::Gt,
        NumericCompareOp::Le => NumericCompareOp::Ge,
    };

    match (&args[0], &args[1]) {
        (Expression::Var(v), Expression::Const(c)) => Some((*v, direct_op, const_to_flake(c)?)),
        (Expression::Const(c), Expression::Var(v)) => Some((*v, reverse_op, const_to_flake(c)?)),
        _ => None,
    }
}

#[derive(Clone)]
struct LabelRegexTypeSpec {
    subject_var: VarId,
    label_var: VarId,
    label_pred: Ref,
    class_term: Term,
    regex_pattern: Arc<str>,
    regex_flags: Arc<str>,
}

/// Detect:
/// `?s rdfs:label ?label . ?s rdf:type <Class> . FILTER regex(?label, "pat"[, "flags"])`
/// with plain SELECT of exactly `(?s, ?label)` (no ORDER BY/LIMIT/DISTINCT).
fn detect_label_regex_type(query: &Query) -> Option<LabelRegexTypeSpec> {
    if query.output.is_distinct()
        || query.limit.is_some()
        || query.offset.is_some()
        || !query.ordering.is_empty()
        || query.grouping.is_some()
    {
        return None;
    }

    let select = query.output.projected_vars()?;
    if select.len() != 2 {
        return None;
    }

    let mut triples: Vec<&TriplePattern> = Vec::new();
    let mut filters: Vec<&crate::ir::Expression> = Vec::new();
    for p in &query.patterns {
        match p {
            Pattern::Triple(tp) => triples.push(tp),
            Pattern::Filter(expr) => filters.push(expr),
            _ => return None,
        }
    }
    if triples.len() != 2 || filters.len() != 1 {
        return None;
    }

    // Determine subject var (must be same in both).
    let Ref::Var(sv0) = &triples[0].s else {
        return None;
    };
    let Ref::Var(sv1) = &triples[1].s else {
        return None;
    };
    if sv0 != sv1 {
        return None;
    }
    let subject_var = *sv0;
    if !select.contains(&subject_var) {
        return None;
    }

    // Find label triple (?s <p> ?label) and type triple (?s rdf:type <Class>).
    let mut label_pred: Option<Ref> = None;
    let mut label_var: Option<VarId> = None;
    let mut class_term: Option<Term> = None;
    for tp in &triples {
        if tp.dtc.is_some() || !tp.p_bound() {
            return None;
        }
        if matches!(&tp.o, Term::Var(_)) {
            // Candidate label triple.
            let Term::Var(lv) = &tp.o else { unreachable!() };
            if label_pred.is_some() {
                return None;
            }
            label_pred = Some(tp.p.clone());
            label_var = Some(*lv);
        } else if tp.p.is_rdf_type() {
            // Candidate type triple.
            class_term = Some(tp.o.clone());
        } else {
            return None;
        }
    }
    let (label_pred, label_var, class_term) = (label_pred?, label_var?, class_term?);
    if label_var == subject_var || !select.contains(&label_var) {
        return None;
    }

    // Filter must be regex(?label, "pat"[, "flags"]) with constant strings.
    let (pattern, flags) = extract_regex_const_pattern(filters[0], label_var)?;

    Some(LabelRegexTypeSpec {
        subject_var,
        label_var,
        label_pred,
        class_term,
        regex_pattern: pattern,
        regex_flags: flags,
    })
}

fn extract_regex_const_pattern(
    expr: &crate::ir::Expression,
    label_var: VarId,
) -> Option<(Arc<str>, Arc<str>)> {
    use crate::ir::{Expression, FlakeValue, Function};
    let Expression::Call { func, args } = expr else {
        return None;
    };
    if *func != Function::Regex {
        return None;
    }
    if args.len() != 2 && args.len() != 3 {
        return None;
    }
    if !matches!(&args[0], Expression::Var(v) if *v == label_var) {
        return None;
    }
    let Expression::Const(FlakeValue::String(pat)) = &args[1] else {
        return None;
    };
    let flags: Arc<str> = if args.len() == 3 {
        let Expression::Const(FlakeValue::String(f)) = &args[2] else {
            return None;
        };
        Arc::from(f.as_str())
    } else {
        Arc::from("")
    };
    Some((Arc::from(pat.as_str()), flags))
}

/// Returns the sole aggregate when the query is in the canonical implicit
/// single-aggregate fast-path shape:
/// - `Grouping::Implicit` with exactly one aggregate, no `having`, no
///   post-aggregation binds.
/// - No `order_by`, no `offset`, no `DISTINCT`, and `limit != Some(0)`.
///
/// Detectors that look for a specific aggregate function start here, then
/// inspect the spec's function/distinct/input_var fields.
fn implicit_single_aggregate(query: &Query) -> Option<&AggregateSpec> {
    let Some(Grouping::Implicit {
        aggregation: Aggregation { aggregates },
        having: None,
        binds,
    }) = &query.grouping
    else {
        return None;
    };
    if aggregates.len() != 1
        || !binds.is_empty()
        || !query.ordering.is_empty()
        || query.offset.is_some()
        || query.output.is_distinct()
        || query.limit == Some(0)
    {
        return None;
    }
    Some(aggregates.first())
}

/// Validate that a query has a single `COUNT(*)` aggregate with standard constraints.
///
/// Returns `Some(output_var)` if the query has:
/// - SELECT output (not CONSTRUCT/BOOLEAN/WILDCARD)
/// - Exactly one aggregate: `COUNT(*)` (`AggregateFn::CountAll`)
/// - No group_by, having, post-aggregation binds, order_by, offset, or DISTINCT
/// - LIMIT >= 1 (or no limit)
/// - SELECT vars == `[agg.output_var]`
pub(crate) fn detect_count_all_aggregate(query: &Query) -> Option<VarId> {
    let agg = implicit_single_aggregate(query)?;
    if !matches!(agg.function, AggregateFn::CountAll) {
        return None;
    }
    let select_vars = query.output.projected_vars()?;
    if select_vars.len() != 1 || select_vars[0] != agg.output_var {
        return None;
    }
    Some(agg.output_var)
}

/// Validate that a query has a single `COUNT(DISTINCT ?var)` aggregate with standard constraints.
///
/// Returns `Some((input_var, output_var))` if the query has:
/// - SELECT output (not CONSTRUCT/BOOLEAN/WILDCARD)
/// - Exactly one aggregate: `COUNT(DISTINCT ?var)`
/// - No group_by, having, post-aggregation binds, order_by, offset, or DISTINCT
/// - LIMIT >= 1 (or no limit)
/// - SELECT vars == `[agg.output_var]`
fn detect_count_distinct_aggregate(query: &Query) -> Option<(VarId, VarId)> {
    let agg = implicit_single_aggregate(query)?;
    let AggregateFn::CountDistinct(in_var) = agg.function else {
        return None;
    };
    let select_vars = query.output.projected_vars()?;
    if select_vars.len() != 1 || select_vars[0] != agg.output_var {
        return None;
    }
    Some((in_var, agg.output_var))
}

/// Validate that a query has a single `COUNT(*)` or `COUNT(?var)` aggregate.
///
/// Returns `Some((input_var, output_var))` where `input_var` is `None` for `COUNT(*)`.
/// Same standard constraints as [`detect_count_all_aggregate`].
fn detect_count_aggregate(query: &Query) -> Option<(Option<VarId>, VarId)> {
    let agg = implicit_single_aggregate(query)?;
    let input_var = match agg.function {
        AggregateFn::CountAll => None,
        AggregateFn::Count(v) => Some(v),
        _ => return None,
    };
    let select_vars = query.output.projected_vars()?;
    if select_vars.len() != 1 || select_vars[0] != agg.output_var {
        return None;
    }
    Some((input_var, agg.output_var))
}

fn detect_partitioned_group_by(query: &Query) -> bool {
    let Some(Grouping::Explicit { group_by, .. }) = &query.grouping else {
        return false;
    };
    if group_by.len() != 1 {
        return false;
    }
    let gb = *group_by.first();

    // Strict: only a single triple pattern plus order-preserving operators (FILTER/BIND).
    let mut triple: Option<&crate::ir::triple::TriplePattern> = None;
    for p in &query.patterns {
        match p {
            Pattern::Triple(tp) => {
                if triple.is_some() {
                    return false;
                }
                triple = Some(tp);
            }
            Pattern::Filter(_) | Pattern::Bind { .. } => {}
            _ => return false,
        }
    }
    let Some(tp) = triple else {
        return false;
    };

    // Must be ?s <p> ?o and group key must be either ?s or ?o.
    if !tp.p_bound() {
        return false;
    }
    let Ref::Var(sv) = &tp.s else {
        return false;
    };
    let Term::Var(ov) = &tp.o else {
        return false;
    };
    gb == *sv || gb == *ov
}

fn detect_predicate_group_by_object_count_topk(
    query: &Query,
) -> Option<(Ref, VarId, VarId, VarId, usize)> {
    if matches!(query.output, QueryOutput::Construct(_) | QueryOutput::Ask) {
        return None;
    }
    if query.patterns.len() != 1 {
        return None;
    }
    let Pattern::Triple(tp) = &query.patterns[0] else {
        return None;
    };
    let (s_var, pred, o_var) = validate_simple_triple(tp)?;

    // GROUP BY ?object with exactly one aggregate, no HAVING.
    let Some(Grouping::Explicit {
        group_by,
        aggregation: Some(Aggregation { aggregates }),
        having: None,
        binds,
    }) = &query.grouping
    else {
        return None;
    };
    if group_by.len() != 1 || *group_by.first() != o_var {
        return None;
    }
    if aggregates.len() != 1 {
        return None;
    }
    let agg = aggregates.first();
    match &agg.function {
        AggregateFn::CountAll => {}
        AggregateFn::Count(v) if *v == s_var => {}
        _ => return None,
    }
    if !binds.is_empty() {
        return None;
    }
    // ORDER BY DESC(?count) and LIMIT k required so we can do top-k directly.
    let limit = query.limit?;
    if query.ordering.len() != 1 {
        return None;
    }
    let ob = &query.ordering[0];
    if ob.var != agg.output_var || ob.direction != crate::sort::SortDirection::Descending {
        return None;
    }
    // The operator outputs the key and the count only: a projection of
    // anything else (a JSON-LD per-group list of the subjects) declines.
    let select_vars = query.output.projected_vars()?;
    if select_vars
        .iter()
        .any(|v| *v != o_var && *v != agg.output_var)
    {
        return None;
    }
    Some((pred, s_var, o_var, agg.output_var, limit))
}

/// Detect `GROUP BY ?o` top-k where WHERE is a same-subject star join:
/// `?s <p_group> ?o . ?s <p_filter1> ?x1 . ...`
///
/// The filter object vars must be pairwise distinct, as written: the operator
/// folds them as a product of per-subject counts, which is the join
/// multiplicity only when they range independently. Sharing one makes the
/// filters a join on it, whose multiplicity is their value intersection —
/// not expressible in the fold, so the shape declines.
///
/// Supports subject aggregates: MIN(?s), MAX(?s), SAMPLE(?s) in addition to COUNT.
#[allow(clippy::type_complexity)]
fn detect_group_by_object_star_topk(
    query: &Query,
) -> Option<(
    Ref,
    Vec<Ref>,
    Arc<[VarId]>,
    VarId,
    VarId,
    VarId,
    Option<VarId>,
    Option<VarId>,
    Option<VarId>,
    usize,
)> {
    let select_vars: Arc<[VarId]> = Arc::from(query.output.projected_vars()?.into_boxed_slice());
    let Some(Grouping::Explicit {
        group_by,
        aggregation: Some(Aggregation { aggregates }),
        having: None,
        binds,
    }) = &query.grouping
    else {
        return None;
    };
    if group_by.len() != 1 {
        return None;
    }
    let group_var = *group_by.first();
    if query.output.is_distinct() || !binds.is_empty() {
        return None;
    }
    if query.offset.is_some() {
        return None;
    }
    let limit = query.limit?;
    if query.ordering.len() != 1 {
        return None;
    }
    if query.patterns.len() < 2 {
        return None;
    }

    // All patterns must be triples with the same subject var.
    let mut subj_var: Option<VarId> = None;
    let mut group_tp: Option<&TriplePattern> = None;
    let mut filter_preds: Vec<Ref> = Vec::new();
    let mut filter_obj_vars: Vec<VarId> = Vec::new();
    for p in &query.patterns {
        let Pattern::Triple(tp) = p else {
            return None;
        };
        let (sv, pred, ov) = validate_simple_triple(tp)?;
        if subj_var.is_none() {
            subj_var = Some(sv);
        } else if subj_var != Some(sv) {
            return None;
        }
        if ov == group_var {
            if group_tp.is_some() {
                return None;
            }
            group_tp = Some(tp);
        } else {
            // Filter object vars must be pairwise distinct. The operator folds
            // filters as a product of per-subject counts, which is the join
            // multiplicity only when they range independently; two filters
            // sharing an object var join on it, and the true multiplicity is
            // the size of their value intersection. Distinct vars over the
            // same predicate stay eligible — that product is correct.
            if filter_obj_vars.contains(&ov) {
                return None;
            }
            filter_obj_vars.push(ov);
            filter_preds.push(pred);
        }
    }
    let subj_var = subj_var?;
    let group_tp = group_tp?;
    let group_pred = extract_bound_predicate(&group_tp.p)?;
    if filter_preds.is_empty() {
        return None;
    }

    // Aggregates: require COUNT (or COUNT(*)) and allow MIN/MAX/SAMPLE on ?s.
    let mut count_out: Option<VarId> = None;
    let mut min_out: Option<VarId> = None;
    let mut max_out: Option<VarId> = None;
    let mut sample_out: Option<VarId> = None;
    for agg in aggregates.iter() {
        match agg.function {
            AggregateFn::CountAll => {
                if count_out.is_some() {
                    return None;
                }
                count_out = Some(agg.output_var);
            }
            AggregateFn::Count(v) if v == subj_var => {
                if count_out.is_some() {
                    return None;
                }
                count_out = Some(agg.output_var);
            }
            AggregateFn::Min(v) if v == subj_var => {
                if min_out.is_some() {
                    return None;
                }
                min_out = Some(agg.output_var);
            }
            AggregateFn::Max(v) if v == subj_var => {
                if max_out.is_some() {
                    return None;
                }
                max_out = Some(agg.output_var);
            }
            AggregateFn::Sample(v) if v == subj_var => {
                if sample_out.is_some() {
                    return None;
                }
                sample_out = Some(agg.output_var);
            }
            _ => return None,
        }
    }
    let count_out = count_out?;

    // ORDER BY DESC(?count).
    let ob = &query.ordering[0];
    if ob.var != count_out || ob.direction != crate::sort::SortDirection::Descending {
        return None;
    }

    // SELECT vars must be exactly the group var + the aggregate output vars (in any order).
    let mut expected: Vec<VarId> = vec![group_var, count_out];
    if let Some(v) = min_out {
        expected.push(v);
    }
    if let Some(v) = max_out {
        expected.push(v);
    }
    if let Some(v) = sample_out {
        expected.push(v);
    }
    expected.sort_unstable();
    let mut actual: Vec<VarId> = select_vars.iter().copied().collect();
    actual.sort_unstable();
    if actual != expected {
        return None;
    }

    Some((
        group_pred,
        filter_preds,
        select_vars,
        subj_var,
        group_var,
        count_out,
        min_out,
        max_out,
        sample_out,
        limit,
    ))
}

fn detect_sum_strlen_group_concat_subquery(query: &Query) -> Option<(Ref, Arc<str>, VarId)> {
    use crate::ir::{Expression, Function, Pattern};

    // Outer aggregate must be SUM(?v) (where ?v is the STRLEN bind var).
    let outer_agg = implicit_single_aggregate(query)?;
    let strlen_var = match outer_agg.function {
        AggregateFn::Sum(input, InputSemantics::List) => input,
        _ => return None,
    };

    // Patterns: one Subquery + one Bind(strlen_var = STRLEN(?cat)).
    if query.patterns.len() != 2 {
        return None;
    }
    let mut subq: Option<&crate::ir::SubqueryPattern> = None;
    let mut bind: Option<(VarId, &Expression)> = None;
    for p in &query.patterns {
        match p {
            Pattern::Subquery(sq) => subq = Some(sq),
            Pattern::Bind { var, expr } => bind = Some((*var, expr)),
            _ => return None,
        }
    }
    let (Some(sq), Some((bind_var, bind_expr))) = (subq, bind) else {
        return None;
    };
    // The fused operator sums STRLEN(GROUP_CONCAT(..)) over EVERY group directly
    // and ignores the inner subquery's slice / distinct / ordering modifiers.
    // Only fire for the exact unmodified inner shape; otherwise an inner
    // DISTINCT (collapsing duplicate concatenations) or LIMIT/OFFSET (summing a
    // subset of groups) would change the answer. Falling back to the generic
    // pipeline keeps those modifiers honored. ORDER BY alone is sum-invariant,
    // but is declined too so the matched shape stays exact.
    if sq.distinct
        || sq.limit.is_some()
        || sq.offset.is_some()
        || !sq.ordering.is_empty()
        || !sq.order_binds.is_empty()
    {
        return None;
    }
    if bind_var != strlen_var {
        return None;
    }
    let Expression::Call { func, args } = bind_expr else {
        return None;
    };
    if *func != Function::Strlen || args.len() != 1 {
        return None;
    }
    let Expression::Var(cat_var) = &args[0] else {
        return None;
    };

    // Inner subquery must be GROUP BY ?s with GROUP_CONCAT(?o; sep) AS ?cat.
    // No post-aggregation binds and no HAVING — those would change the
    // shape that the outer SUM(STRLEN(?cat)) fast-path is keyed against.
    let Some(Grouping::Explicit {
        group_by: sq_group_by,
        aggregation: Some(Aggregation {
            aggregates: sq_aggregates,
        }),
        having: None,
        binds: sq_binds,
    }) = &sq.grouping
    else {
        return None;
    };
    if !sq_binds.is_empty() || sq_group_by.len() != 1 || sq_aggregates.len() != 1 {
        return None;
    }
    let inner_agg = sq_aggregates.first();
    let (sep, input_var) = match &inner_agg.function {
        AggregateFn::GroupConcat {
            separator,
            input,
            semantics: InputSemantics::List,
        } => (separator.as_str(), *input),
        _ => return None,
    };
    if inner_agg.output_var != *cat_var {
        return None;
    }

    // Inner WHERE must be a single triple: ?s <p> ?o (predicate bound).
    if sq.patterns.len() != 1 {
        return None;
    }
    let Pattern::Triple(tp) = &sq.patterns[0] else {
        return None;
    };
    let Ref::Var(s_var) = &tp.s else {
        return None;
    };
    let pred = match &tp.p {
        Ref::Sid(_) | Ref::Iri(_) => tp.p.clone(),
        _ => return None,
    };
    let Term::Var(o_var) = &tp.o else {
        return None;
    };
    // `?s <p> ?s` keeps only self-loops; the fused fold reads the whole predicate.
    if tp.dtc.is_some() || s_var == o_var {
        return None;
    }
    if *sq_group_by.first() != *s_var {
        return None;
    }
    if input_var != *o_var {
        return None;
    }

    // SELECT must be exactly the aggregate output var.
    let select_vars = query.output.projected_vars()?;
    if select_vars.len() != 1 || select_vars[0] != outer_agg.output_var {
        return None;
    }

    Some((pred, Arc::from(sep), outer_agg.output_var))
}

fn detect_predicate_object_count(
    query: &Query,
) -> Option<(Ref, VarId, crate::ir::triple::Term, VarId)> {
    // Expression ORDER BY needs the generic pipeline's order-bind stage; this
    // fast path sorts on `query.ordering` directly, so decline it.
    if !query.order_binds.is_empty() {
        return None;
    }
    let (input_var, out_var) = detect_count_aggregate(query)?;

    if query.patterns.len() != 1 {
        return None;
    }
    let Pattern::Triple(tp) = &query.patterns[0] else {
        return None;
    };

    // Must be ?s <p> <o> (subject var, predicate bound, object bound).
    let Ref::Var(s_var) = &tp.s else {
        return None;
    };
    let pred = extract_bound_predicate(&tp.p)?;
    if matches!(&tp.o, Term::Var(_)) {
        return None;
    }
    if tp.dtc.is_some() {
        return None;
    }

    // COUNT(?var) must reference ?s (the only var in this single-triple pattern).
    if let Some(v) = input_var {
        if v != *s_var {
            return None;
        }
    }

    Some((pred, *s_var, tp.o.clone(), out_var))
}

fn detect_predicate_count_rows(query: &Query) -> Option<(Ref, VarId)> {
    let (input_var, out_var) = detect_count_aggregate(query)?;

    if query.patterns.len() != 1 {
        return None;
    }
    let Pattern::Triple(tp) = &query.patterns[0] else {
        return None;
    };
    let (s_var, pred, o_var) = validate_simple_triple(tp)?;

    // COUNT(?var) must reference ?s or ?o (both always bound in a single triple).
    if let Some(v) = input_var {
        if v != s_var && v != o_var {
            return None;
        }
    }

    Some((pred, out_var))
}

/// Detect `COUNT(*)` / `COUNT(?s|?o)` of `?s rdf:type <Class> . ?s P ?o` — one leg
/// with a constant (class) object, the other a same-subject property with a variable
/// object. Returns `(type_pred, class_obj, property, out_var)`; the operator verifies
/// the constant-object leg is rdf:type and does the class-stat lookup. Exactly one
/// constant-object leg and one variable-object leg are required, so the variable-class
/// star (`?s rdf:type ?o1 . ?s P ?o2`) and pure-constant joins don't match.
/// `COUNT(DISTINCT …)` is rejected by `detect_count_aggregate`.
fn detect_class_property_count(query: &Query) -> Option<(Ref, Ref, Ref, VarId)> {
    let (input_var, out_var) = detect_count_aggregate(query)?;
    if query.patterns.len() != 2 {
        return None;
    }
    let (Pattern::Triple(t0), Pattern::Triple(t1)) = (&query.patterns[0], &query.patterns[1])
    else {
        return None;
    };
    for (cls_tp, prop_tp) in [(t0, t1), (t1, t0)] {
        // Class leg: ?s <type_pred> <ConstClass> (constant ref object).
        let Ref::Var(cs) = &cls_tp.s else { continue };
        if cls_tp.dtc.is_some() {
            continue;
        }
        let Some(type_pred) = extract_bound_predicate(&cls_tp.p) else {
            continue;
        };
        let class_obj = match &cls_tp.o {
            Term::Iri(i) => Ref::Iri(i.clone()),
            Term::Sid(s) => Ref::Sid(s.clone()),
            _ => continue, // not a constant class object
        };
        // Property leg: same subject, bound predicate, variable object.
        let Ref::Var(ps) = &prop_tp.s else { continue };
        if cs != ps || prop_tp.dtc.is_some() {
            continue;
        }
        let Some(property) = extract_bound_predicate(&prop_tp.p) else {
            continue;
        };
        let Term::Var(po) = &prop_tp.o else { continue };
        // `?s <prop> ?s` keeps only self-loops; the property count holds them all.
        if po == cs {
            continue;
        }
        // COUNT(?v): v must be the subject or the property's object (both bound).
        if let Some(v) = input_var {
            if v != *cs && v != *po {
                continue;
            }
        }
        return Some((type_pred, class_obj, property, out_var));
    }
    None
}

fn detect_predicate_count_rows_lang_filter(query: &Query) -> Option<(Ref, String, VarId)> {
    let (input_var, out_var) = detect_count_aggregate(query)?;

    if query.patterns.len() != 2 {
        return None;
    }
    let (tp, filter) = match (&query.patterns[0], &query.patterns[1]) {
        (Pattern::Triple(tp), Pattern::Filter(expr)) => (tp, expr),
        _ => return None,
    };
    let (s_var, pred, o_var) = validate_simple_triple(tp)?;

    // COUNT(?var) must reference ?s or ?o (both always bound in a single triple).
    if let Some(v) = input_var {
        if v != s_var && v != o_var {
            return None;
        }
    }

    let tag = lang_tag_equality(filter, o_var)?;
    Some((pred, tag.to_string(), out_var))
}

fn detect_predicate_count_distinct_object(query: &Query) -> Option<(Ref, VarId)> {
    let (in_var, out_var) = detect_count_distinct_aggregate(query)?;

    if query.patterns.len() != 1 {
        return None;
    }
    let Pattern::Triple(tp) = &query.patterns[0] else {
        return None;
    };
    let (_s_var, pred, o_var) = validate_simple_triple(tp)?;

    // COUNT(DISTINCT ?o) must reference the object var.
    if in_var != o_var {
        return None;
    }

    Some((pred, out_var))
}

fn detect_predicate_minmax_string(query: &Query) -> Option<(Ref, MinMaxMode, VarId)> {
    // Must be a single implicit aggregate with no grouping/having/binds/etc.
    let agg = implicit_single_aggregate(query)?;
    // WHERE must be a single triple.
    if query.patterns.len() != 1 {
        return None;
    }
    let Pattern::Triple(tp) = &query.patterns[0] else {
        return None;
    };
    let (_s_var, pred, o_var) = validate_simple_triple(tp)?;

    // Aggregate must be MIN(?o) or MAX(?o).
    let mode = match agg.function {
        AggregateFn::Min(v) if v == o_var => MinMaxMode::Min,
        AggregateFn::Max(v) if v == o_var => MinMaxMode::Max,
        _ => return None,
    };

    // SELECT must be exactly the aggregate output var.
    let select_vars = query.output.projected_vars()?;
    if select_vars.len() != 1 || select_vars[0] != agg.output_var {
        return None;
    }

    Some((pred, mode, agg.output_var))
}

fn detect_predicate_avg_numeric(query: &Query) -> Option<(Ref, VarId)> {
    let agg = implicit_single_aggregate(query)?;
    if query.patterns.len() != 1 {
        return None;
    }
    let Pattern::Triple(tp) = &query.patterns[0] else {
        return None;
    };
    let (_s_var, pred, o_var) = validate_simple_triple(tp)?;
    let AggregateFn::Avg(input, InputSemantics::List) = agg.function else {
        return None;
    };
    if input != o_var {
        return None;
    }
    let select_vars = query.output.projected_vars()?;
    if select_vars.len() != 1 || select_vars[0] != agg.output_var {
        return None;
    }
    Some((pred, agg.output_var))
}

fn detect_count_rows_with_encoded_filters(
    query: &Query,
) -> Option<(
    crate::ir::triple::TriplePattern,
    Vec<crate::ir::Expression>,
    VarId,
)> {
    // Must be single COUNT aggregate, no grouping/having/binds/etc.
    let agg = implicit_single_aggregate(query)?;
    if !matches!(agg.function, AggregateFn::Count(_) | AggregateFn::CountAll) {
        return None;
    }

    // WHERE must be: one triple + one or more FILTER(...) patterns, and nothing else.
    if query.patterns.len() < 2 {
        return None;
    }
    let mut triple: Option<&crate::ir::triple::TriplePattern> = None;
    let mut filters: Vec<&crate::ir::Expression> = Vec::new();
    for p in &query.patterns {
        match p {
            // A second triple is a join the single scan cannot count.
            Pattern::Triple(tp) => {
                if triple.replace(tp).is_some() {
                    return None;
                }
            }
            Pattern::Filter(expr) => filters.push(expr),
            _ => return None,
        }
    }
    let tp = triple?;
    if filters.is_empty() {
        return None;
    }

    let (s_var, _pred, o_var) = validate_simple_triple(tp)?;

    // COUNT(?s) or COUNT(*) only.
    if matches!(agg.function, AggregateFn::Count(v) if v != s_var) {
        return None;
    }

    // All FILTERs must be compilable as encoded prefilters.
    let is_s =
        |e: &crate::ir::Expression| matches!(e, crate::ir::Expression::Var(v) if *v == s_var);
    let is_o =
        |e: &crate::ir::Expression| matches!(e, crate::ir::Expression::Var(v) if *v == o_var);
    for expr in &filters {
        match expr {
            crate::ir::Expression::Call { func, args }
                if *func == crate::ir::Function::IsBlank
                    && args.len() == 1
                    && matches!(&args[0], crate::ir::Expression::Var(v) if *v == o_var) =>
            {
                continue;
            }
            crate::ir::Expression::Call { func, args } if args.len() == 2 => {
                if matches!(func, crate::ir::Function::Eq | crate::ir::Function::Ne)
                    && ((is_s(&args[0]) && is_o(&args[1])) || (is_o(&args[0]) && is_s(&args[1])))
                {
                    continue;
                }
                if lang_tag_equality(expr, o_var).is_some() {
                    continue;
                }
                return None;
            }
            _ => return None,
        }
    }

    // SELECT must be exactly the count output var.
    let select_vars = query.output.projected_vars()?;
    if select_vars.len() != 1 || select_vars[0] != agg.output_var {
        return None;
    }

    Some((
        tp.clone(),
        filters.into_iter().cloned().collect(),
        agg.output_var,
    ))
}

fn detect_predicate_count_rows_numeric_compare(
    query: &Query,
) -> Option<(Ref, NumericCompareOp, fluree_db_core::FlakeValue, VarId)> {
    let agg = implicit_single_aggregate(query)?;
    if query.patterns.len() != 2 {
        return None;
    }
    if !matches!(agg.function, AggregateFn::Count(_) | AggregateFn::CountAll) {
        return None;
    }

    let (tp, filter) = match (&query.patterns[0], &query.patterns[1]) {
        (Pattern::Triple(tp), Pattern::Filter(expr)) => (tp, expr),
        (Pattern::Filter(expr), Pattern::Triple(tp)) => (tp, expr),
        _ => return None,
    };

    let (s_var, pred, o_var) = validate_simple_triple(tp)?;
    if matches!(agg.function, AggregateFn::Count(v) if v != s_var) {
        return None;
    }

    let (filter_var, compare, threshold) = extract_simple_numeric_compare_threshold(filter)?;
    if filter_var != o_var {
        return None;
    }

    let select_vars = query.output.projected_vars()?;
    if select_vars.len() != 1 || select_vars[0] != agg.output_var {
        return None;
    }

    Some((pred, compare, threshold, agg.output_var))
}

fn detect_string_prefix_count_all(query: &Query) -> Option<(Ref, Arc<str>, VarId)> {
    let out_var = detect_count_all_aggregate(query)?;
    if query.patterns.len() != 2 {
        return None;
    }

    let (tp, filter) = match (&query.patterns[0], &query.patterns[1]) {
        (Pattern::Triple(tp), Pattern::Filter(expr)) => (tp, expr),
        (Pattern::Filter(expr), Pattern::Triple(tp)) => (tp, expr),
        _ => return None,
    };

    let (_s_var, pred, o_var) = validate_simple_triple(tp)?;
    let prefix = extract_string_prefix_filter(filter, o_var)?;
    Some((pred, prefix, out_var))
}

fn detect_string_prefix_sum_strstarts(query: &Query) -> Option<(Ref, Arc<str>, VarId)> {
    use crate::ir::{Expression, FlakeValue, Function};

    let agg = implicit_single_aggregate(query)?;
    let AggregateFn::Sum(sum_input, InputSemantics::List) = agg.function else {
        return None;
    };
    let select_vars = query.output.projected_vars()?;
    if select_vars.len() != 1 || select_vars[0] != agg.output_var {
        return None;
    }

    if query.patterns.len() != 2 {
        return None;
    }
    let (tp, bind_var, bind_expr) = match (&query.patterns[0], &query.patterns[1]) {
        (Pattern::Triple(tp), Pattern::Bind { var, expr }) => (tp, *var, expr),
        _ => return None,
    };
    let (_s_var, pred, o_var) = validate_simple_triple(tp)?;
    if sum_input != bind_var {
        return None;
    }

    let Expression::Call {
        func: Function::XsdInteger,
        args,
    } = bind_expr
    else {
        return None;
    };
    if args.len() != 1 {
        return None;
    }
    let Expression::Call {
        func: Function::StrStarts,
        args,
    } = &args[0]
    else {
        return None;
    };
    if args.len() != 2 {
        return None;
    }
    if !matches!(&args[0], Expression::Var(v) if *v == o_var) {
        return None;
    }
    let Expression::Const(FlakeValue::String(prefix)) = &args[1] else {
        return None;
    };
    if prefix.is_empty() {
        return None;
    }

    Some((pred, Arc::from(prefix.as_str()), agg.output_var))
}

/// `COUNT(*)` / `COUNT(?s)` over one triple with a `REGEX(?o, const[, const])`
/// or `CONTAINS(?o, const)` filter — the per-distinct-string fold shapes.
fn detect_predicate_count_string_match(query: &Query) -> Option<(Ref, StringFoldAgg, VarId)> {
    use crate::ir::{Expression, FlakeValue, Function};

    let agg = implicit_single_aggregate(query)?;
    if query.patterns.len() != 2 {
        return None;
    }
    if !matches!(agg.function, AggregateFn::Count(_) | AggregateFn::CountAll) {
        return None;
    }

    let (tp, filter) = match (&query.patterns[0], &query.patterns[1]) {
        (Pattern::Triple(tp), Pattern::Filter(expr)) => (tp, expr),
        (Pattern::Filter(expr), Pattern::Triple(tp)) => (tp, expr),
        _ => return None,
    };
    let (s_var, pred, o_var) = validate_simple_triple(tp)?;
    if matches!(agg.function, AggregateFn::Count(v) if v != s_var) {
        return None;
    }
    let select_vars = query.output.projected_vars()?;
    if select_vars.len() != 1 || select_vars[0] != agg.output_var {
        return None;
    }

    let Expression::Call { func, args } = filter else {
        return None;
    };
    if !matches!(&args[0], Expression::Var(v) if *v == o_var) {
        return None;
    }
    let Some(Expression::Const(FlakeValue::String(needle))) = args.get(1) else {
        return None;
    };
    let fold = match func {
        Function::Regex => {
            let flags: Arc<str> = match args.get(2) {
                None => Arc::from(""),
                Some(Expression::Const(FlakeValue::String(f))) => Arc::from(f.as_str()),
                Some(_) => return None,
            };
            if args.len() > 3 {
                return None;
            }
            StringFoldAgg::CountRegex {
                pattern: Arc::from(needle.as_str()),
                flags,
            }
        }
        Function::Contains if args.len() == 2 => StringFoldAgg::CountContains {
            needle: Arc::from(needle.as_str()),
        },
        _ => return None,
    };
    Some((pred, fold, agg.output_var))
}

/// `SUM(f(?o))` over one triple for the string functions the fold supports —
/// lowered to a pre-aggregation BIND of the expression plus `SUM(?synthetic)`:
/// `STRLEN(?o)`, `STRLEN(STRBEFORE/STRAFTER(?o, const))`, and
/// `xsd:integer(STRENDS(?o, const))`.
fn detect_predicate_sum_string_fn(query: &Query) -> Option<(Ref, StringFoldAgg, VarId)> {
    use crate::ir::{Expression, FlakeValue, Function};

    let agg = implicit_single_aggregate(query)?;
    let AggregateFn::Sum(sum_input, InputSemantics::List) = agg.function else {
        return None;
    };
    let select_vars = query.output.projected_vars()?;
    if select_vars.len() != 1 || select_vars[0] != agg.output_var {
        return None;
    }

    if query.patterns.len() != 2 {
        return None;
    }
    let (tp, bind_var, bind_expr) = match (&query.patterns[0], &query.patterns[1]) {
        (Pattern::Triple(tp), Pattern::Bind { var, expr }) => (tp, *var, expr),
        _ => return None,
    };
    let (_s_var, pred, o_var) = validate_simple_triple(tp)?;
    if sum_input != bind_var {
        return None;
    }

    // Matches `f(Var(o), Const(needle))` for a given function.
    let var_const_args = |func: Function, args: &[Expression]| -> Option<Arc<str>> {
        let Expression::Call { func: f, args } = &args[0] else {
            return None;
        };
        if *f != func || args.len() != 2 {
            return None;
        }
        if !matches!(&args[0], Expression::Var(v) if *v == o_var) {
            return None;
        }
        let Expression::Const(FlakeValue::String(needle)) = &args[1] else {
            return None;
        };
        Some(Arc::from(needle.as_str()))
    };

    let Expression::Call { func, args } = bind_expr else {
        return None;
    };
    let fold = match func {
        Function::Strlen if args.len() == 1 => match &args[0] {
            Expression::Var(v) if *v == o_var => StringFoldAgg::SumStrlen,
            Expression::Call { .. } => {
                if let Some(needle) = var_const_args(Function::StrBefore, args) {
                    StringFoldAgg::SumStrlenBefore { needle }
                } else {
                    let needle = var_const_args(Function::StrAfter, args)?;
                    StringFoldAgg::SumStrlenAfter { needle }
                }
            }
            _ => return None,
        },
        Function::XsdInteger if args.len() == 1 => {
            let needle = var_const_args(Function::StrEnds, args)?;
            StringFoldAgg::SumStrEnds { needle }
        }
        _ => return None,
    };
    Some((pred, fold, agg.output_var))
}

fn extract_string_prefix_filter(
    expr: &crate::ir::Expression,
    object_var: VarId,
) -> Option<Arc<str>> {
    use crate::ir::{Expression, FlakeValue, Function};

    let is_object_var = |expr: &Expression| matches!(expr, Expression::Var(v) if *v == object_var);

    match expr {
        Expression::Call { func, args } if *func == Function::Regex => {
            if args.len() != 2 && args.len() != 3 {
                return None;
            }
            if !is_object_var(&args[0]) {
                return None;
            }
            let Expression::Const(FlakeValue::String(pattern)) = &args[1] else {
                return None;
            };
            if args.len() == 3 {
                let Expression::Const(FlakeValue::String(flags)) = &args[2] else {
                    return None;
                };
                if !flags.is_empty() {
                    return None;
                }
            }
            anchored_literal_regex_prefix(pattern)
        }
        Expression::Call { func, args } if *func == Function::StrStarts && args.len() == 2 => {
            if !is_object_var(&args[0]) {
                return None;
            }
            let Expression::Const(FlakeValue::String(prefix)) = &args[1] else {
                return None;
            };
            if prefix.is_empty() {
                return None;
            }
            Some(Arc::from(prefix.as_str()))
        }
        _ => None,
    }
}

fn anchored_literal_regex_prefix(pattern: &str) -> Option<Arc<str>> {
    let prefix = pattern.strip_prefix('^')?;
    if prefix.is_empty() {
        return None;
    }
    if prefix.bytes().any(|b| {
        matches!(
            b,
            b'.' | b'+'
                | b'*'
                | b'?'
                | b'('
                | b')'
                | b'['
                | b']'
                | b'{'
                | b'}'
                | b'|'
                | b'\\'
                | b'^'
                | b'$'
        )
    }) {
        return None;
    }
    Some(Arc::from(prefix))
}

/// Detect if this is a stats fast-path query: `SELECT ?p (COUNT(?x) as ?c) WHERE { ?s ?p ?o } GROUP BY ?p`
///
/// Returns `Some((predicate_var, count_output_var))` if the query matches the pattern.
/// `query`'s one triple pattern, and whether SPARQL's view of RDF lists
/// answers it (`crate::list_view`) — then the only list view in the query.
fn single_triple(query: &Query) -> Option<(&TriplePattern, bool)> {
    match query.patterns.as_slice() {
        [Pattern::Triple(tp)] => Some((tp, false)),
        [Pattern::ListView(lv)]
            if !crate::list_view::modifiers_have_list_view(&query.grouping, &query.order_binds) =>
        {
            Some((&lv.triple, true))
        }
        _ => None,
    }
}

/// The predicate and count variables of a per-predicate `COUNT` over
/// `?s ?p ?o`, and whether the list view answers the pattern.
fn detect_stats_count_by_predicate(query: &Query) -> Option<(VarId, VarId, bool)> {
    // Expression ORDER BY needs the generic pipeline's order-bind stage; this
    // fast path sorts on `query.ordering` directly (a synthetic, unbound sort
    // var would be silently dropped), so decline it.
    if !query.order_binds.is_empty() {
        return None;
    }
    // OFFSET is applied twice when this operator declines at open() time and
    // its fallback runs: the fallback tree already applies the full modifier
    // stack, and the dispatch below wraps modifiers (including OFFSET) around
    // this operator again. Sort/project/distinct/limit are idempotent under
    // that re-wrapping; OFFSET is not. Decline and let the generic pipeline
    // handle it.
    if query.offset.is_some() {
        return None;
    }
    // Must have stats available (checked by caller)
    // Must have exactly one triple pattern with all variables
    let (tp, lists) = single_triple(query)?;

    // All three positions must be variables
    let Ref::Var(s_var) = &tp.s else {
        return None;
    };
    let Ref::Var(p_var) = &tp.p else {
        return None;
    };
    let Term::Var(o_var) = &tp.o else {
        return None;
    };
    // A repeated variable is an equality join the directory counts never apply.
    if s_var == p_var || s_var == o_var || p_var == o_var {
        return None;
    }

    // GROUP BY must be exactly the predicate variable, with a single COUNT
    // aggregate, no HAVING.
    let Some(Grouping::Explicit {
        group_by,
        aggregation: Some(Aggregation { aggregates }),
        having: None,
        binds,
    }) = &query.grouping
    else {
        return None;
    };
    if group_by.len() != 1 || *group_by.first() != *p_var {
        return None;
    }
    if aggregates.len() != 1 {
        return None;
    }
    let agg = aggregates.first();
    let AggregateFn::Count(input_var) = agg.function else {
        return None;
    };
    // COUNT input must be a non-predicate variable (subject or object)
    if input_var != *s_var && input_var != *o_var {
        return None;
    }

    // No post-aggregation binds (for simplicity)
    if !binds.is_empty() {
        return None;
    }
    // The operator outputs the predicate and the count only: a projection of
    // anything else (a JSON-LD per-group list) declines.
    let select_vars = query.output.projected_vars()?;
    if select_vars
        .iter()
        .any(|v| *v != *p_var && *v != agg.output_var)
    {
        return None;
    }

    tracing::debug!(
        predicate_var = ?p_var,
        count_var = ?agg.output_var,
        "detected stats count-by-predicate fast-path"
    );

    Some((*p_var, agg.output_var, lists))
}

fn detect_fused_scan_sum_i64(query: &Query) -> Option<(Ref, SumExprI64, VarId)> {
    // Must be single aggregate, no grouping/having/binds/etc.
    let agg = implicit_single_aggregate(query)?;

    // SELECT must be exactly the aggregate output var.
    let select_vars = query.output.projected_vars()?;
    if select_vars.len() != 1 || select_vars[0] != agg.output_var {
        return None;
    }
    let AggregateFn::Sum(sum_input, InputSemantics::List) = agg.function else {
        return None;
    };

    match query.patterns.as_slice() {
        [Pattern::Triple(tp)] => {
            // Via the shared helper: the scan sums the predicate's whole object
            // column, so it is entitled to the pattern only when the subject is
            // a free variable distinct from the object (and there is no
            // datatype constraint to honour).
            let (_s_var, pred, o_var) = validate_simple_triple(tp)?;
            if sum_input != o_var {
                return None;
            }
            Some((pred, SumExprI64::Identity, agg.output_var))
        }
        [Pattern::Triple(tp), Pattern::Bind { var, expr }] => {
            let (_s_var, pred, o_var) = validate_simple_triple(tp)?;

            // Bind must define the aggregate input var, and SUM must use it.
            if sum_input != *var {
                return None;
            }

            let scalar = match expr {
                crate::ir::Expression::Call { func, args }
                    if args.len() == 1
                        && matches!(&args[0], crate::ir::Expression::Var(v) if *v == o_var) =>
                {
                    match func {
                        crate::ir::Function::Year => {
                            SumExprI64::DateComponent(DateComponentFn::Year)
                        }
                        crate::ir::Function::Month => {
                            SumExprI64::DateComponent(DateComponentFn::Month)
                        }
                        crate::ir::Function::Day => SumExprI64::DateComponent(DateComponentFn::Day),
                        crate::ir::Function::Abs => SumExprI64::NumericUnary(NumericUnaryFn::Abs),
                        crate::ir::Function::Ceil => SumExprI64::NumericUnary(NumericUnaryFn::Ceil),
                        crate::ir::Function::Floor => {
                            SumExprI64::NumericUnary(NumericUnaryFn::Floor)
                        }
                        crate::ir::Function::Round => {
                            SumExprI64::NumericUnary(NumericUnaryFn::Round)
                        }
                        _ => return None,
                    }
                }
                crate::ir::Expression::Call { func, args }
                    if *func == crate::ir::Function::Add
                        && args.len() == 2
                        && matches!(&args[0], crate::ir::Expression::Var(v) if *v == o_var)
                        && matches!(&args[1], crate::ir::Expression::Var(v) if *v == o_var) =>
                {
                    SumExprI64::AddSelf
                }
                _ => return None,
            };

            Some((pred, scalar, agg.output_var))
        }
        _ => None,
    }
}

/// Detect `SELECT (SUM(?o <cmp> K) AS ?sum) WHERE { ?s <p> ?o }`, lowered as
/// `Triple + Bind(Gt/Ge/Lt/Le(?o, const)) + SUM(synthetic_var, List)`.
///
/// `SUM` of a boolean comparison is `COUNT` of the matching rows, which the
/// directory-skipping numeric-compare count answers far faster than the general
/// decode+eval+materialize aggregate pipeline. Restricted to `InputSemantics::List`
/// (non-DISTINCT) because `SUM(DISTINCT ?o>0)` sums the distinct set {0,1}, not a
/// row count. Empty-input (`SUM`=Unbound vs `COUNT`=0) is handled by the operator,
/// which defers to the fallback when the predicate feeds no rows.
fn detect_sum_numeric_compare_as_count(
    query: &Query,
) -> Option<(Ref, NumericCompareOp, fluree_db_core::FlakeValue, VarId)> {
    let agg = implicit_single_aggregate(query)?;
    let select_vars = query.output.projected_vars()?;
    if select_vars.len() != 1 || select_vars[0] != agg.output_var {
        return None;
    }
    let AggregateFn::Sum(sum_input, InputSemantics::List) = agg.function else {
        return None;
    };
    let [Pattern::Triple(tp), Pattern::Bind { var, expr }] = query.patterns.as_slice() else {
        return None;
    };
    if sum_input != *var {
        return None;
    }
    // Same contract as `detect_fused_scan_sum_i64`: the directory-skipping
    // count spans the whole predicate, so a constant subject (or a repeated
    // variable) would silently widen the question to the whole ledger.
    let (_s_var, pred, o_var) = validate_simple_triple(tp)?;
    let (cmp_var, op, threshold) = extract_simple_numeric_compare_threshold(expr)?;
    if cmp_var != o_var {
        return None;
    }
    Some((pred, op, threshold, agg.output_var))
}

fn detect_exists_join_count_distinct_object(query: &Query) -> Option<(Ref, Ref, VarId)> {
    let (in_var, out_var) = detect_count_distinct_aggregate(query)?;

    // WHERE must be exactly two triples: ?s <p1> ?o1 . ?s <p2> ?o2 .
    if query.patterns.len() != 2 {
        return None;
    }
    let Pattern::Triple(a) = &query.patterns[0] else {
        return None;
    };
    let Pattern::Triple(b) = &query.patterns[1] else {
        return None;
    };

    let (sv_a, pred_a, ov_a) = validate_simple_triple(a)?;
    let (sv_b, pred_b, ov_b) = validate_simple_triple(b)?;
    if sv_a != sv_b {
        return None;
    }

    // One of the object vars must be the COUNT DISTINCT input. Accept either
    // triple order so callers don't miss the fused fast path just because the
    // existence predicate appears before the counted predicate in the query.
    if ov_a == in_var {
        Some((pred_a, pred_b, out_var))
    } else if ov_b == in_var {
        Some((pred_b, pred_a, out_var))
    } else {
        None
    }
}

fn detect_count_blank_node_subjects(query: &Query) -> Option<VarId> {
    let (input_var, out_var) = detect_count_aggregate(query)?;

    // Pattern shape: one Triple + one Filter(ISBLANK(?s)) in canonical order.
    if query.patterns.len() != 2 {
        return None;
    }
    let (tp, filter) = match (&query.patterns[0], &query.patterns[1]) {
        (Pattern::Triple(tp), Pattern::Filter(expr)) => (tp, expr),
        _ => return None,
    };
    let Ref::Var(sv) = &tp.s else { return None };
    let Ref::Var(pv) = &tp.p else { return None };
    let Term::Var(ov) = &tp.o else { return None };
    if tp.dtc.is_some() {
        return None;
    }
    // Same contract as `validate_simple_triple`, restated here because this
    // detector admits a variable predicate: the blank-node subject count reads
    // whole-permutation metadata and cannot honour a repeated variable.
    if sv == pv || sv == ov || pv == ov {
        return None;
    }

    // COUNT(?var) must reference ?s.
    if let Some(v) = input_var {
        if v != *sv {
            return None;
        }
    }

    let crate::ir::Expression::Call { func, args } = filter else {
        return None;
    };
    if *func != crate::ir::Function::IsBlank || args.len() != 1 {
        return None;
    }
    if !matches!(&args[0], crate::ir::Expression::Var(v) if *v == *sv) {
        return None;
    }

    Some(out_var)
}

fn detect_count_literal_objects(query: &Query) -> Option<VarId> {
    let (input_var, out_var) = detect_count_aggregate(query)?;

    // Pattern shape: one Triple + one Filter(ISLITERAL(?o)) in canonical order.
    if query.patterns.len() != 2 {
        return None;
    }
    let (tp, filter) = match (&query.patterns[0], &query.patterns[1]) {
        (Pattern::Triple(tp), Pattern::Filter(expr)) => (tp, expr),
        _ => return None,
    };
    let Ref::Var(sv) = &tp.s else { return None };
    let Ref::Var(pv) = &tp.p else { return None };
    let Term::Var(ov) = &tp.o else { return None };
    if tp.dtc.is_some() {
        return None;
    }
    // As `detect_count_blank_node_subjects`: the count reads whole-permutation
    // metadata and cannot honour a repeated variable.
    if sv == pv || sv == ov || pv == ov {
        return None;
    }

    // COUNT(?var) must reference ?o.
    if let Some(v) = input_var {
        if v != *ov {
            return None;
        }
    }

    let crate::ir::Expression::Call { func, args } = filter else {
        return None;
    };
    if *func != crate::ir::Function::IsLiteral || args.len() != 1 {
        return None;
    }
    if !matches!(&args[0], crate::ir::Expression::Var(v) if *v == *ov) {
        return None;
    }

    Some(out_var)
}

/// Detect `SELECT (COUNT(DISTINCT ?v) AS ?c) WHERE { ?s ?p ?o }` and resolve
/// which triple position `?v` binds. All three positions must be variables (the
/// fast paths read whole-permutation metadata), matching the prior three
/// separate detectors exactly, and all three must be *distinct* — a repeated
/// variable is an equality join over the triple that whole-permutation metadata
/// cannot answer, so it belongs to the general pipeline
/// (see `validate_simple_triple`, which this detector cannot use because it
/// admits a variable predicate).
fn detect_count_distinct_position(query: &Query) -> Option<(DistinctPosition, VarId)> {
    let (in_var, out_var) = detect_count_distinct_aggregate(query)?;

    // Pattern shape: exactly one triple with all vars.
    if query.patterns.len() != 1 {
        return None;
    }
    let Pattern::Triple(tp) = &query.patterns[0] else {
        return None;
    };
    let Ref::Var(sv) = &tp.s else { return None };
    let Ref::Var(pv) = &tp.p else { return None };
    let Term::Var(ov) = &tp.o else { return None };
    if tp.dtc.is_some() {
        return None;
    }
    if sv == pv || sv == ov || pv == ov {
        return None;
    }

    let position = if in_var == *sv {
        DistinctPosition::Subjects
    } else if in_var == *pv {
        DistinctPosition::Predicates
    } else if in_var == *ov {
        DistinctPosition::Objects
    } else {
        return None;
    };

    Some((position, out_var))
}

/// Detect `SELECT (COUNT(*) AS ?c) WHERE { ?s ?p ?o }`, answered from the
/// whole-permutation triple count. All three positions must be distinct
/// variables — `{ ?x ?p ?x }` counts self-loops, not triples.
/// The output variable of a `COUNT` over `?s ?p ?o`, and whether the list
/// view answers the pattern.
fn detect_count_triples(query: &Query) -> Option<(VarId, bool)> {
    let (input_var, out_var) = detect_count_aggregate(query)?;

    // Pattern shape: exactly one triple with all vars.
    let (tp, lists) = single_triple(query)?;
    let Ref::Var(sv) = &tp.s else { return None };
    let Ref::Var(pv) = &tp.p else { return None };
    let Term::Var(ov) = &tp.o else { return None };
    if tp.dtc.is_some() {
        return None;
    }
    if sv == pv || sv == ov || pv == ov {
        return None;
    }

    // COUNT(?var) must reference one of the triple's vars; all are always bound.
    if let Some(v) = input_var {
        if v != *sv && v != *pv && v != *ov {
            return None;
        }
    }

    Some((out_var, lists))
}

fn detect_transitive_path_plus_count_all(query: &Query) -> Option<(Ref, Ref, VarId)> {
    let out_var = detect_count_all_aggregate(query)?;
    if query.patterns.len() != 2 {
        return None;
    }
    let Pattern::Triple(t1) = &query.patterns[0] else {
        return None;
    };
    let Pattern::PropertyPath(pp) = &query.patterns[1] else {
        return None;
    };

    // ?s <p1> ?x
    let (s, p1, x1) = validate_simple_triple(t1)?;

    // ?x <p2>+ ?o
    let Ref::Var(x2) = &pp.subject else {
        return None;
    };
    if *x2 != x1 {
        return None;
    }
    if pp.modifier != PathModifier::OneOrMore {
        return None;
    }
    let Ref::Var(o) = &pp.object else {
        return None;
    };
    // The reachability count never compares the path's end to `?s` or `?x`.
    if *o == s || *o == x1 {
        return None;
    }

    // Single-predicate only — an alternation path falls back to the operator.
    Some((p1, Ref::Sid(pp.single_predicate()?.clone()), out_var))
}

fn detect_property_path_plus_fixed_subject_count_all(
    query: &Query,
) -> Option<(fluree_db_core::Sid, Ref, VarId)> {
    let out_var = detect_count_all_aggregate(query)?;
    if query.patterns.len() != 1 {
        return None;
    }
    let Pattern::PropertyPath(pp) = &query.patterns[0] else {
        return None;
    };
    if pp.modifier != PathModifier::OneOrMore {
        return None;
    }
    if !pp.subject.is_bound() {
        return None;
    }
    let Ref::Var(_o) = &pp.object else {
        return None;
    };
    Some((pp.single_predicate()?.clone(), pp.subject.clone(), out_var))
}

fn detect_union_star_count_all(
    query: &Query,
) -> Option<(Vec<Ref>, Vec<Ref>, UnionCountMode, VarId)> {
    use crate::ir::{Expression, Function};
    let out_var = detect_count_all_aggregate(query)?;

    // Find exactly one UNION pattern.
    let mut union: Option<&Vec<Vec<Pattern>>> = None;
    let mut other: Vec<&Pattern> = Vec::new();
    for p in &query.patterns {
        match p {
            Pattern::Union(branches) => {
                if union.is_some() {
                    return None;
                }
                union = Some(branches);
            }
            _ => other.push(p),
        }
    }
    let branches = union?;
    if branches.len() < 2 {
        return None;
    }

    // Each branch must be exactly one triple: ?s <p> ?o1 (same ?s and same ?o1 across branches).
    let mut subj: Option<VarId> = None;
    let mut obj: Option<VarId> = None;
    let mut union_preds: Vec<Ref> = Vec::with_capacity(branches.len());
    for b in branches {
        if b.len() != 1 {
            return None;
        }
        let Pattern::Triple(tp) = &b[0] else {
            return None;
        };
        let (s, pred, o) = validate_simple_triple(tp)?;
        match subj {
            None => subj = Some(s),
            Some(x) if x != s => return None,
            _ => {}
        }
        match obj {
            None => obj = Some(o),
            Some(x) if x != o => return None,
            _ => {}
        }
        union_preds.push(pred);
    }
    let subj = subj?;
    let obj = obj?;

    // Optional FILTER(?s = ?o1) (either arg order).
    let mut mode = UnionCountMode::AllRows;
    let mut extra_preds: Vec<Ref> = Vec::new();

    for p in other {
        match p {
            Pattern::Filter(expr) => {
                let Expression::Call { func, args } = expr else {
                    return None;
                };
                if *func != Function::Eq || args.len() != 2 {
                    return None;
                }
                let is_s_o = |a: &Expression, b: &Expression| {
                    matches!(a, Expression::Var(v) if *v == subj)
                        && matches!(b, Expression::Var(v) if *v == obj)
                };
                if !(is_s_o(&args[0], &args[1]) || is_s_o(&args[1], &args[0])) {
                    return None;
                }
                mode = UnionCountMode::SubjectEqObject;
            }
            Pattern::Triple(tp) => {
                // Extra required same-subject star predicate(s): ?s <p> ?o2
                let (s, pred, o2) = validate_simple_triple(tp)?;
                if s != subj {
                    return None;
                }
                if o2 == subj || o2 == obj {
                    return None;
                }
                extra_preds.push(pred);
            }
            _ => return None,
        }
    }

    tracing::debug!(
        union_pred_count = union_preds.len(),
        extra_pred_count = extra_preds.len(),
        ?mode,
        "detected UNION-star COUNT(*) fast-path"
    );
    Some((union_preds, extra_preds, mode, out_var))
}

/// Global fast-path kill switch.
///
/// When set (programmatically via [`set_fast_paths_disabled`] or via the
/// `FLUREE_DISABLE_QUERY_FAST_PATHS` env var), the planner skips every
/// `detect_*` shape recognizer — the fused chain *and* the history-gated
/// non-fused paths — and always builds the generic operator pipeline.
///
/// This exists for the differential correctness harness
/// (`crates/fluree-db-api/tests/it_differential_fastpath.rs`), which runs the same
/// query with fast paths on and off and asserts identical results, and as
/// an operational escape hatch when triaging a suspected fast-path bug.
/// It is NOT a tuning knob: runtime operator-internal optimizations
/// (cursor selection, fixed-predicate batched joins) are unaffected. The
/// wildcard-predicate join, independent-scan replay and independent-join count
/// lanes also honor this switch for differential tests.
static FAST_PATHS_DISABLED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Disable (or re-enable) planner fast paths process-wide. Test/triage use.
///
/// Env-override footgun: [`fast_paths_disabled`] OR's this flag with the
/// `FLUREE_DISABLE_QUERY_FAST_PATHS` env var (read once per process), so when
/// that env var is set `set_fast_paths_disabled(false)` CANNOT re-enable fast
/// paths. A harness that toggles fast paths on and off to compare their results
/// (the differential harness) must run with the env var UNSET — otherwise its
/// fast-paths-on phase silently runs generically and every fast-vs-generic
/// assertion passes vacuously. That harness guards against this at startup.
pub fn set_fast_paths_disabled(disabled: bool) {
    FAST_PATHS_DISABLED.store(disabled, std::sync::atomic::Ordering::Relaxed);
}

/// True when planner fast paths are disabled, either programmatically or
/// via `FLUREE_DISABLE_QUERY_FAST_PATHS` (read once per process).
pub fn fast_paths_disabled() -> bool {
    static ENV: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    FAST_PATHS_DISABLED.load(std::sync::atomic::Ordering::Relaxed)
        || *ENV.get_or_init(|| std::env::var_os("FLUREE_DISABLE_QUERY_FAST_PATHS").is_some())
}

/// The row goal planning takes at a query root: the rows a small, unordered
/// prefix needs ([`PlanningContext::row_goal`]). Explain computes it the same
/// way, so the order it reports is the one execution plans.
pub fn root_row_goal(query: &Query, stats: Option<&StatsView>) -> Option<usize> {
    // A small, unordered prefix benefits from streaming joins even when
    // DISTINCT or FILTER prevents forwarding a source row budget. Restrict
    // this startup hint to a simple join block; aggregates, sorting and
    // compound patterns keep their existing throughput-oriented plans. An
    // OPTIONAL keeps every row of the block it extends, so the block's first
    // rows are still the answer's; its own inner plan is not given the goal.
    // Recompute at every query root so a subquery cannot inherit the hint.
    let row_goal = if query.grouping.is_none()
        && query.ordering.is_empty()
        && query.order_binds.is_empty()
        && query.post_values.is_none()
        && query.patterns.iter().all(|p| {
            matches!(
                p,
                Pattern::Triple(_)
                    | Pattern::Filter(_)
                    | Pattern::Bind { .. }
                    | Pattern::Values { .. }
                    | Pattern::Optional(_)
            )
        }) {
        query
            .limit
            .map(|limit| limit.saturating_add(query.offset.unwrap_or(0)))
    } else {
        None
    };
    // DISTINCT may exhaust a large join before producing the requested prefix.
    // When every projected variable has a known domain and its estimated product
    // is smaller than the goal, retain throughput planning. Sketch estimates only
    // change the plan: they never bound how many rows execution may produce.
    row_goal.filter(|&goal| {
        if !query.output.is_distinct() {
            return true;
        }
        // An OPTIONAL gathers its required rows up to its seed cap before the
        // first probe unless a `LIMIT` budget reaches it, and DISTINCT absorbs
        // that budget: the block's first rows cannot come out early, so it
        // keeps the plan that drains it fastest.
        if query
            .patterns
            .iter()
            .any(|p| matches!(p, Pattern::Optional(_)))
        {
            return false;
        }
        let (Some(stats), Some(vars)) = (stats, query.output.projected_vars()) else {
            return true;
        };
        crate::planner::estimate_projected_distinct_rows(&query.patterns, &vars, stats)
            .is_none_or(|rows| rows >= goal as f64)
    })
}

/// Build the complete operator tree for a query
///
/// Constructs operators in the order:
/// WHERE patterns → GROUP BY → Aggregates → HAVING → ORDER BY → PROJECT → DISTINCT → OFFSET → LIMIT
pub fn build_operator_tree(
    query: &Query,
    stats: Option<Arc<StatsView>>,
    planning: &PlanningContext,
) -> Result<BoxedOperator> {
    let row_goal = root_row_goal(query, stats.as_deref());
    // A graph-source scan may emit rows in any order (as its file reads finish)
    // only when nothing in the query takes a prefix of an answer: a page cut
    // from an unordered answer must hold the same rows on every execution.
    // Decided once, here at the root, and fail closed: a prefix taken at any
    // depth, or any path that plans without passing through here, keeps every
    // scan deterministic. A prefix taken by the caller after the query (the
    // browse crawl's subject pages, a byte-budgeted response a client resumes
    // with OFFSET) sets `ExecutionContext::deterministic_scans` instead.
    let scan_order = if query_takes_prefix(query) {
        crate::r2rml::ScanOrder::Deterministic
    } else {
        crate::r2rml::ScanOrder::Any
    };
    let planning = &planning
        .with_unmatched_optional(query.unmatched_optional)
        .with_row_goal(row_goal)
        .with_scan_order(scan_order);
    // Convert single-triple OPTIONALs whose fresh var is error-rejected by a
    // same-group filter into required triples (well-formed left-join
    // simplification), so equality/range pushdown and selectivity estimation
    // see them. Canonical source: Cypher property accessors under a WHERE
    // (`MATCH (n:User) WITH n WHERE n.id = $id` — a label scan without this).
    // Runs first so the later folds and the planner operate on the
    // simplified shape.
    if crate::optional_filter_fold::has_optional_filter_candidate(query) {
        let mut simplified = query.clone();
        crate::optional_filter_fold::fold_optional_filters(&mut simplified);
        return build_operator_tree_folds(&simplified, stats, planning);
    }
    build_operator_tree_folds(query, stats, planning)
}

/// Whether `query` answers with a prefix of some unordered answer, so the
/// order its scans emit rows in decides which rows it answers: a LIMIT or
/// OFFSET anywhere ([`query_has_slice`]), or a `selectOne`, which keeps the
/// first row when the result is formatted.
pub(crate) fn query_takes_prefix(query: &Query) -> bool {
    query_has_slice(query) || query.output.is_select_one()
}

/// Whether a LIMIT or OFFSET appears anywhere in `query`: on the query itself,
/// or on a sub-SELECT at any depth, including inside an `EXISTS` in a filter,
/// bind or modifier expression.
pub(crate) fn query_has_slice(query: &Query) -> bool {
    query.limit.is_some()
        || query.offset.is_some()
        || patterns_have_slice(&query.patterns)
        || modifiers_have_slice(&query.grouping, &query.order_binds)
}

fn modifiers_have_slice(grouping: &Option<Grouping>, order_binds: &[(VarId, Expression)]) -> bool {
    order_binds.iter().any(|(_, e)| expression_has_slice(e))
        || grouping.as_ref().is_some_and(|g| {
            g.having().is_some_and(expression_has_slice)
                || g.binds().any(|(_, e)| expression_has_slice(e))
        })
}

fn expression_has_slice(expr: &Expression) -> bool {
    let mut found = false;
    expr.for_each_embedded_patterns(&mut |patterns| found |= patterns_have_slice(patterns));
    found
}

/// Exhaustive over `Pattern`, so a new container variant must decide here
/// whether it can hold a slice.
fn patterns_have_slice(patterns: &[Pattern]) -> bool {
    patterns.iter().any(|p| match p {
        Pattern::Subquery(sq) => {
            sq.limit.is_some()
                || sq.offset.is_some()
                || patterns_have_slice(&sq.patterns)
                || modifiers_have_slice(&sq.grouping, &sq.order_binds)
        }
        Pattern::Filter(expr) | Pattern::Bind { expr, .. } | Pattern::Unwind { list: expr, .. } => {
            expression_has_slice(expr)
        }
        Pattern::Optional(inner)
        | Pattern::Minus(inner)
        | Pattern::Exists(inner)
        | Pattern::NotExists(inner) => patterns_have_slice(inner),
        Pattern::Union(branches) => branches.iter().any(|b| patterns_have_slice(b)),
        Pattern::Graph { patterns, .. } | Pattern::DefaultGraphSource { patterns } => {
            patterns_have_slice(patterns)
        }
        Pattern::Service(sp) => patterns_have_slice(&sp.patterns),
        Pattern::Lookup(block) => patterns_have_slice(&block.patterns),
        Pattern::EdgeAnnotation { body, .. } => patterns_have_slice(body),
        Pattern::Triple(_)
        | Pattern::TermComponents(_)
        | Pattern::ListView(_)
        | Pattern::PropertyPath(_)
        | Pattern::ShortestPath(_)
        | Pattern::Values { .. }
        | Pattern::IndexSearch(_)
        | Pattern::VectorSearch(_)
        | Pattern::R2rml(_)
        | Pattern::GeoSearch(_)
        | Pattern::S2Search(_) => false,
    })
}

fn build_operator_tree_folds(
    query: &Query,
    stats: Option<Arc<StatsView>>,
    planning: &PlanningContext,
) -> Result<BoxedOperator> {
    // Fold `FILTER(?x = ?y)` equijoins into variable unification before planning,
    // so the rewrite feeds the stats-driven reorder, count planner, and index
    // fast paths (rather than running as a cross-product + filter). Only clone
    // the IR when there is actually something to fold. Recurses into subqueries.
    if stats.is_some() && crate::filter_fold::has_equijoin_filter(query) {
        let mut folded = query.clone();
        crate::filter_fold::fold_equijoin_filters(&mut folded, stats.as_deref());
        return build_operator_tree_inner(&folded, stats, true, planning);
    }
    // Rewrite `avg` over an anti-join complement into a difference of aggregates
    // (universe total minus the per-key WITH aggregate), eliminating the
    // feature x product cross-product. Clone only when a candidate is present.
    if crate::aggregate_complement_fold::has_aggregate_complement_candidate(query) {
        let mut rewritten = query.clone();
        crate::aggregate_complement_fold::fold_aggregate_complements(&mut rewritten, planning);
        return build_operator_tree_inner(&rewritten, stats, true, planning);
    }
    build_operator_tree_inner(query, stats, true, planning)
}

/// Whether the query's output form cannot observe WHERE-output row
/// multiplicity, and so licenses the same WHERE-level dedup a
/// `SELECT DISTINCT` does.
///
/// `QueryOutput::restriction()` returns `None` for every non-`Select` output,
/// so without this the license reads false for all of them and a fan-out join
/// under a CONSTRUCT or an ASK builds its full cartesian product for a
/// consumer that provably cannot tell the difference. Two output forms
/// qualify, each on its own argument:
///
/// **CONSTRUCT/DESCRIBE** — the result is an RDF **graph**, not a solution
/// bag: several solutions instantiating the template to the same `(s, p, o)`
/// contribute one triple (SPARQL 1.1 §16.2). Every output path enforces that
/// or refuses the query outright — the JSON-LD serializer and RDF/XML both
/// call `Graph::canonicalize()` (`format/construct.rs`, `format/rdf_xml.rs`),
/// streaming JSON excludes CONSTRUCT from its eligibility check, and TSV/CSV,
/// SPARQL-Results XML and the streaming endpoint all reject it. So duplicate
/// solutions are erased before anyone can see them, and materializing them is
/// pure cost. (`every_output_format_collapses_or_rejects_construct` in
/// `it_query_construct.rs` is the gate that keeps this enumeration honest: a
/// new `OutputFormat` variant fails compilation there until it is classified,
/// and the classification is asserted behaviorally, not taken on faith.)
///
/// Two CONSTRUCT shapes are excluded, and both exclusions are load-bearing:
///
/// * **A template blank node.** `bnode_vars` variables are minted fresh per
///   *solution* and shared only within a row (see [`ConstructTemplate`]), so
///   distinct solutions produce distinct triples and collapsing them changes
///   the graph. Empty for every JSON-LD/FQL construct and every DESCRIBE, so
///   this keeps the license for the whole non-SPARQL graph surface.
/// * **A slice.** `LIMIT`/`OFFSET` cut the solution sequence *before* the
///   template is instantiated, so collapsing rows first changes which
///   solutions survive and therefore which triples get built.
///
/// **ASK** — the result is a boolean: every formatter either reads
/// solution-sequence *emptiness* and nothing else (`format_ask`,
/// `sparql_xml::format`) or rejects ASK outright (TSV/CSV, the streaming
/// endpoint), so N duplicate rows and 1 row are indistinguishable. `LIMIT`
/// does not weaken this — a limit of any value preserves emptiness (`LIMIT 0`
/// is empty on both sides of the dedup) — and the license must tolerate it,
/// because both surfaces already plan ASK with `LIMIT 1` (`lower_ask` in
/// `fluree-db-sparql`, the `"ask"` branch of the JSON-LD parser). `OFFSET`
/// does weaken it — it counts rows off the front, so `OFFSET 5` over six
/// duplicates is non-empty while its deduped form is empty — and is excluded.
/// Both surfaces attach one (SPARQL `ASK … OFFSET n`, JSON-LD `"offset"`).
fn result_is_multiplicity_blind(query: &Query) -> bool {
    match &query.output {
        QueryOutput::Construct(template) => {
            template.bnode_vars.is_empty() && query.limit.is_none() && query.offset.is_none()
        }
        QueryOutput::Ask => query.offset.is_none(),
        QueryOutput::Select { .. } => false,
    }
}

/// The query with the reified-edge components nothing reads removed (see
/// `elide_unread_term_binds`), or `None` when it has none to drop.
fn elide_unread_term_binds_in_query(query: &Query) -> Option<Query> {
    let deps = compute_variable_deps(query);
    let required = deps.as_ref().map(|d| d.required_where_vars.as_slice());
    let needed: HashSet<VarId> = match required {
        Some(req) => req.iter().copied().collect(),
        None => {
            let mut counts: HashMap<VarId, usize> = HashMap::new();
            let mut vars: HashSet<VarId> = HashSet::new();
            collect_var_stats(&query.patterns, &mut counts, &mut vars);
            vars.extend(counts.keys().copied());
            vars
        }
    };
    let patterns = crate::execute::where_plan::elide_unread_term_binds(
        &query.patterns,
        &needed,
        required,
        &HashSet::new(),
    )?;
    let mut query = query.clone();
    query.patterns = patterns;
    Some(query)
}

fn build_operator_tree_inner(
    query: &Query,
    stats: Option<Arc<StatsView>>,
    enable_fused_fast_paths: bool,
    planning: &PlanningContext,
) -> Result<BoxedOperator> {
    // Global kill switch (differential harness / triage): force the generic
    // pipeline for the fused chain and the non-fused history-gated paths
    // below alike.
    let fast_paths_globally_disabled = fast_paths_disabled();
    let enable_fused_fast_paths = enable_fused_fast_paths && !fast_paths_globally_disabled;
    // A pattern answered in SPARQL's view of RDF lists counts list triples
    // that no stored row is (`crate::list_view`); every fast path reads the
    // stored rows, members included, so none applies.
    let list_view = crate::list_view::query_has_list_view(query);
    // Lanes that correct for the list view's triples, when it answers the
    // query's only pattern, run under the setting the view does not clear.
    let enable_list_corrected_fast_paths = enable_fused_fast_paths;
    let enable_fused_fast_paths = enable_fused_fast_paths && !list_view;
    // A trailing VALUES clause (`query.post_values`) joins after the WHERE
    // tree, below grouping. Every fast path reads `query.patterns` alone, so
    // one would answer as if the VALUES were absent (`COUNT(*) … VALUES ?a
    // { "Net" }` counted every row). None of them applies.
    let trailing_values = query.post_values.is_some();
    let enable_fused_fast_paths = enable_fused_fast_paths && !trailing_values;
    // EXPLAIN seed (PR-1): record whether the kill switch suppressed the fused
    // fast-path chain at this gate. TODO(PR-3): per-detector verdicts, not one
    // aggregate chain stamp.
    stamp_fast_path(
        "fused_chain",
        if fast_paths_globally_disabled {
            FastPathOutcome::Fallback(FastPathFallback::KillSwitch)
        } else {
            FastPathOutcome::Proceed
        },
    );

    // Phase 5 of the planner-mode refactor: fast paths emit current-state
    // bindings (no `op` channel, no retract events) and don't consult the
    // history sidecar. In `History` mode they're semantically wrong, so the
    // planner declines to construct them at all — this collapses the
    // optimistic-then-fallback pattern in each operator's `open()` into a
    // single planner-time decision.
    let enable_fused_fast_paths = enable_fused_fast_paths && !planning.is_history();

    // A `>= 2`-member default union is a set (SPARQL §13.2), not a bag. The
    // fused count/aggregate fast paths short-circuit to per-member cardinalities
    // (and some build count-only scans with a pruned emit mask), so they would
    // over-count a triple shared across members. Decline them and let the
    // general pipeline run over the deduplicating `DatasetOperator`.
    //
    // The fused paths also read one graph's index (`binary_g_id`'s), so they
    // are planned only for a default graph of exactly one graph
    // (`ScopeKind::One`, which implies `!multi_default_graph`): their runtime
    // gates check the same definition, and a default graph of none (`FROM
    // NAMED` alone) has no index to read either.
    let enable_fused_fast_paths =
        enable_fused_fast_paths && planning.index_scope_kind == ScopeKind::One;

    // Drop the reified-edge positions nothing reads before any fast path
    // looks at the pattern list, so a `COUNT(*)` over `<< ?s ?p ?o >>` is the
    // plain two-triple join the count planner handles.
    let elided_query;
    let query = match elide_unread_term_binds_in_query(query) {
        Some(q) => {
            elided_query = q;
            &elided_query
        }
        None => query,
    };

    // Expression-based ORDER BY (`query.order_binds`) is materialized only by the
    // generic pipeline's dedicated post-grouping bind stage. No fast path runs
    // that stage, so any fast path that returns early would sort on a synthetic
    // ORDER BY variable that was never bound (silently dropping the sort). Force
    // the generic path whenever order binds are present. (The history-gated
    // count fast paths below are guarded inside their detectors for the same
    // reason.)
    let enable_fused_fast_paths = enable_fused_fast_paths && query.order_binds.is_empty();

    if enable_fused_fast_paths {
        tracing::debug!(
            patterns = ?query.patterns,
            grouping = ?query.grouping,
            "operator_tree: considering fused fast paths"
        );
    }

    // Fast-path: `SELECT (SUM(?o <cmp> K) AS ?sum) WHERE { ?s <p> ?o }`.
    //
    // SUM of a boolean comparison == COUNT of matching rows, answered by the
    // directory-skipping numeric-compare count instead of the general
    // decode+eval+materialize aggregate pipeline. Placed before the generic
    // SUM-i64 fast path (which declines the comparison shape).
    if enable_fused_fast_paths {
        if let Some((pred, compare, threshold, out_var)) =
            detect_sum_numeric_compare_as_count(query)
        {
            let fallback = build_operator_tree_inner(query, stats.clone(), false, planning)?;
            return Ok(Box::new(sum_compare_as_count_operator(
                pred,
                compare,
                threshold,
                out_var,
                Some(fallback),
            )));
        }
    }

    // Fast-path: `SELECT (SUM(DAY(?o)) AS ?sum) WHERE { ?s <p> ?o }` and friends.
    //
    // These are lowered as: Triple + Bind(expr) + SUM(synthetic_var).
    // This operator scans the predicate's POST range and aggregates directly from encoded values.
    if enable_fused_fast_paths {
        if let Some((pred, scalar, out_var)) = detect_fused_scan_sum_i64(query) {
            // Build fallback operator tree without this fast path to preserve correctness in
            // pre-index / history / policy contexts.
            let fallback = build_operator_tree_inner(query, stats.clone(), false, planning)?;
            return Ok(Box::new(predicate_scalar_agg_operator(
                ScalarAggKind::Sum(scalar),
                pred,
                out_var,
                Some(fallback),
            )));
        }
    }

    // Fast-path: `SELECT (AVG(?o) AS ?avg) WHERE { ?s <p> ?o }`
    // for homogeneous numeric predicates, scanning only POST `o_key` values.
    if enable_fused_fast_paths {
        if let Some((pred, out_var)) = detect_predicate_avg_numeric(query) {
            let fallback = build_operator_tree_inner(query, stats.clone(), false, planning)?;
            return Ok(Box::new(predicate_scalar_agg_operator(
                ScalarAggKind::AvgNumeric,
                pred,
                out_var,
                Some(fallback),
            )));
        }
    }

    // Fast-path: `SELECT (COUNT(DISTINCT ?o) AS ?c) WHERE { ?s <p> ?o }`
    // by scanning POST and counting distinct encoded object IDs.
    if enable_fused_fast_paths {
        if let Some((pred, out_var)) = detect_predicate_count_distinct_object(query) {
            let fallback = build_operator_tree_inner(query, stats.clone(), false, planning)?;
            return Ok(Box::new(predicate_scalar_agg_operator(
                ScalarAggKind::CountDistinctObject,
                pred,
                out_var,
                Some(fallback),
            )));
        }
    }

    // Fast-path: `SELECT (MIN(?o) AS ?min) WHERE { ?s <p> ?o }` and MAX(...)
    // when the object is string-dict-backed. This inspects only POST leaflet directory keys.
    if enable_fused_fast_paths {
        if let Some((pred, mode, out_var)) = detect_predicate_minmax_string(query) {
            let fallback = build_operator_tree_inner(query, stats.clone(), false, planning)?;
            return Ok(Box::new(predicate_min_max_string_operator(
                pred,
                mode,
                out_var,
                Some(fallback),
            )));
        }
    }

    // Fast-path: whole-graph scalar aggregates over a distinct-subject
    // subquery, the Cypher `MATCH (n) RETURN count(n), count(n.age), …`
    // lowering. Multi-aggregate: each output column folds from index
    // directories / a predicate-scoped scan. See `fast_whole_graph_agg`.
    if enable_fused_fast_paths {
        if let Some(plan) = detect_whole_graph_scalar_aggs(query) {
            let fallback = build_operator_tree_inner(query, stats.clone(), false, planning)?;
            return Ok(Box::new(whole_graph_scalar_aggs_operator(
                plan,
                Some(fallback),
            )));
        }
    }

    // Fast-path: `COUNT(*)` over one triple with an anchored string-prefix filter.
    if enable_fused_fast_paths {
        if let Some((pred, prefix, out_var)) = detect_string_prefix_count_all(query) {
            let fallback = build_operator_tree_inner(query, stats.clone(), false, planning)?;
            return Ok(Box::new(string_prefix_count_all_operator(
                pred,
                prefix,
                out_var,
                Some(fallback),
            )));
        }
    }

    // Fast-path: `SUM(xsd:integer(STRSTARTS(?o, "...")))` over one triple.
    if enable_fused_fast_paths {
        if let Some((pred, prefix, out_var)) = detect_string_prefix_sum_strstarts(query) {
            let fallback = build_operator_tree_inner(query, stats.clone(), false, planning)?;
            return Ok(Box::new(string_prefix_sum_strstarts_operator(
                pred,
                prefix,
                out_var,
                Some(fallback),
            )));
        }
    }

    // Fast-path: per-distinct-string folds over one triple — COUNT(*) with a
    // REGEX/CONTAINS filter on ?o, and SUM of STRLEN / STRLEN∘STRBEFORE /
    // STRLEN∘STRAFTER / xsd:integer∘STRENDS of ?o. Placed after the
    // string-prefix paths so anchored-prefix patterns keep the range shortcut.
    if enable_fused_fast_paths {
        if let Some((pred, agg, out_var)) = detect_predicate_count_string_match(query)
            .or_else(|| detect_predicate_sum_string_fn(query))
        {
            let fallback = build_operator_tree_inner(query, stats.clone(), false, planning)?;
            return Ok(Box::new(predicate_string_fold_operator(
                pred,
                agg,
                out_var,
                Some(fallback),
            )));
        }
    }

    // Fast-path: `COUNT(?s)` / `COUNT(*)` on a single predicate with FILTERs that
    // can be pushed down to encoded pre-filters in `BinaryScanOperator`:
    // - FILTER(?s = ?o)
    // - FILTER(?s != ?o)
    // - FILTER(LANG(?o) = "en")
    //
    // We build a scan that emits no bindings (empty schema) and counts rows.
    if enable_fused_fast_paths {
        if let Some((pred, lang_tag, out_var)) = detect_predicate_count_rows_lang_filter(query) {
            let fallback = build_operator_tree_inner(query, stats.clone(), false, planning)?;
            return Ok(Box::new(count_rows_lang_filter_operator(
                pred,
                lang_tag,
                out_var,
                Some(fallback),
            )));
        }
    }

    if enable_fused_fast_paths {
        if let Some((pred, compare, threshold, out_var)) =
            detect_predicate_count_rows_numeric_compare(query)
        {
            let fallback = build_operator_tree_inner(query, stats.clone(), false, planning)?;
            return Ok(Box::new(count_rows_numeric_compare_operator(
                pred,
                compare,
                threshold,
                out_var,
                Some(fallback),
            )));
        }
    }

    if enable_fused_fast_paths {
        if let Some((tp, filters, out_var)) = detect_count_rows_with_encoded_filters(query) {
            let fallback = build_operator_tree_inner(query, stats.clone(), false, planning)?;
            let inline_ops: Vec<InlineOperator> = filters
                .into_iter()
                .map(|expr| InlineOperator::Filter(PreparedBoolExpression::new(expr)))
                .collect();
            let emit = EmitMask {
                s: false,
                p: false,
                o: false,
            };
            let scan: BoxedOperator = Box::new(crate::dataset_operator::DatasetOperator::scan(
                tp.clone(),
                None,
                inline_ops.clone(),
                emit,
                None,
                planning.mode(),
            ));
            // Serial scan-count → general aggregate pipeline (the correct path for
            // overlay/time-travel/policy). This is the fast path's fallback.
            let scan_count: BoxedOperator =
                Box::new(CountRowsOperator::new(scan, out_var, Some(fallback)));
            // At HEAD, count the rows passing the encoded pre-filters in parallel
            // across leaf chunks (no per-row binding materialization); otherwise, or
            // if a filter can't be pushed to encoded columns, fall back to the scan.
            return Ok(Box::new(
                crate::fast_count::count_rows_encoded_filters_operator(
                    tp,
                    inline_ops,
                    out_var,
                    Some(scan_count),
                ),
            ));
        }
    }

    // Fast-path: a grouped query over one SQL-source block runs as one grouped
    // statement. Takes precedence over the fused aggregate below for SQL
    // sources; its fallback is that fused operator when the shape admits (so
    // an Iceberg source keeps its lane), else the generic pipeline.
    if enable_fused_fast_paths {
        if let Some(plan) = crate::r2rml::sql_lane::detect_sql_block_aggregate(query) {
            let mut fallback_query = query.clone();
            fallback_query.ordering = Vec::new();
            fallback_query.order_binds = Vec::new();
            fallback_query.limit = None;
            fallback_query.offset = None;
            // The HAVING above reads every aggregate, including one lifted
            // out of it that the projection drops: the fallback must keep
            // them all, as the lane's own operator does.
            if let (Some(g), Some(projected)) =
                (query.grouping.as_ref(), query.output.projected_vars())
            {
                let outs: Vec<VarId> = g
                    .group_by_vars()
                    .chain(g.aggregates().map(|a| a.output_var))
                    .collect();
                if outs.iter().any(|v| !projected.contains(v)) {
                    fallback_query.output = QueryOutput::select_all(outs);
                }
            }
            let generic =
                build_operator_tree_inner(&fallback_query, stats.clone(), false, planning)?;
            let fallback: BoxedOperator = match crate::r2rml::detect_fused_r2rml_aggregate(query) {
                Some(fused) => Box::new(
                    crate::r2rml::FusedR2rmlAggregateOperator::new(fused, generic)
                        .with_scan_order(planning.scan_order),
                ),
                None => generic,
            };
            let mut op: BoxedOperator = Box::new(
                crate::r2rml::sql_lane::SqlAggregateOperator::new(plan, fallback),
            );
            if let Some(having) = query.grouping.as_ref().and_then(|g| g.having()) {
                op = Box::new(crate::having::HavingOperator::new(
                    op,
                    having.clone(),
                    *planning,
                ));
            }
            if !query.ordering.is_empty() {
                op = Box::new(crate::sort::SortOperator::new(op, query.ordering.clone()));
            }
            if let Some(offset) = query.offset {
                op = Box::new(OffsetOperator::new(op, offset));
            }
            if let Some(limit) = query.limit {
                op = Box::new(LimitOperator::new(op, limit));
            }
            return Ok(op);
        }
    }

    // Fast-path: a single R2RML graph-source scan feeding a simple COUNT
    // aggregate — fold straight from column batches instead of materializing an
    // RDF binding per table row. Falls back to the normal pipeline at open if
    // its column-resolution gates fail.
    if enable_fused_fast_paths {
        if let Some(plan) = crate::r2rml::detect_fused_r2rml_aggregate(query) {
            // Build the fallback with ORDER BY / OFFSET / LIMIT stripped: those
            // wrap the operator below, so the fallback (which the operator streams
            // when its column-resolution gates fail) must not apply them too —
            // a doubled OFFSET would otherwise skip twice as many rows.
            let mut fallback_query = query.clone();
            fallback_query.ordering = Vec::new();
            fallback_query.order_binds = Vec::new();
            fallback_query.limit = None;
            fallback_query.offset = None;
            let fallback =
                build_operator_tree_inner(&fallback_query, stats.clone(), false, planning)?;
            let mut op: BoxedOperator = Box::new(
                crate::r2rml::FusedR2rmlAggregateOperator::new(plan, fallback)
                    .with_scan_order(planning.scan_order),
            );
            // PR-6: HAVING filters the grouped rows before ORDER BY (SPARQL order:
            // WHERE → GROUP → HAVING → ORDER → LIMIT). The fused op emits exactly
            // the projected group + aggregate vars (detect's projection check
            // rejects any HAVING referencing an unprojected aggregate), so the
            // HAVING expression sees only variables in the fused output — no
            // output trim is needed.
            if let Some(having) = query.grouping.as_ref().and_then(|g| g.having()) {
                op = Box::new(crate::having::HavingOperator::new(
                    op,
                    having.clone(),
                    *planning,
                ));
            }
            // The fused operator emits the final grouped result; apply ORDER BY /
            // OFFSET / LIMIT on top with the engine's own operators (exact
            // semantics on the small grouped output).
            if !query.ordering.is_empty() {
                op = Box::new(crate::sort::SortOperator::new(op, query.ordering.clone()));
            }
            if let Some(offset) = query.offset {
                op = Box::new(OffsetOperator::new(op, offset));
            }
            if let Some(limit) = query.limit {
                op = Box::new(LimitOperator::new(op, limit));
            }
            return Ok(op);
        }
    }

    // Fast-path: `SELECT (COUNT(?x) AS ?c) WHERE { ?s <p> ?o }` (and COUNT(*))
    // answered from PSOT leaflet directory row counts (no scan / no decoding).
    if enable_fused_fast_paths {
        if let Some((pred, out_var)) = detect_predicate_count_rows(query) {
            let fallback = build_operator_tree_inner(query, stats.clone(), false, planning)?;
            return Ok(Box::new(count_rows_operator(pred, out_var, Some(fallback))));
        }
    }

    // Fast-path: `COUNT(*)` of `?s rdf:type <Class> . ?s P ?o` — the P-flake count on
    // instances of one bound class, from per-(class,property) stats. Before the count
    // planner, which would otherwise run it as a real class-instances ⋈ P join.
    if enable_fused_fast_paths {
        if let Some((type_pred, class_obj, property, out_var)) = detect_class_property_count(query)
        {
            let fallback = build_operator_tree_inner(query, stats.clone(), false, planning)?;
            return Ok(Box::new(crate::fast_count::class_property_count_operator(
                type_pred,
                class_obj,
                property,
                out_var,
                Some(fallback),
            )));
        }
    }

    // Count-only plan: generic join-aware count planner that handles star joins, chains,
    // and modifier combinations (OPTIONAL, MINUS, EXISTS, object-chain patterns).
    // Fires after trivial metadata-only counts but before the remaining specialized fast paths.
    if enable_fused_fast_paths {
        if let Some(plan) = crate::count_plan::try_build_count_plan(query) {
            let fallback = build_operator_tree_inner(query, stats.clone(), false, planning)?;
            return Ok(crate::count_plan_exec::count_plan_operator(
                plan,
                Some(fallback),
            ));
        }
    }

    // (The 2-pattern multicolumn join `?s p1 ?o . ?s p2 ?o` COUNT(*) is now handled
    // by the generic count planner above — see `count_plan::try_build_multicolumn_join`.)

    // Fast-path: `COUNT(DISTINCT ?o1)` with an existence-only same-subject join.
    if enable_fused_fast_paths {
        if let Some((count_pred, exists_pred, out_var)) =
            detect_exists_join_count_distinct_object(query)
        {
            let fallback = build_operator_tree_inner(query, stats.clone(), false, planning)?;
            return Ok(Box::new(exists_join_count_distinct_object_operator(
                count_pred,
                exists_pred,
                out_var,
                Some(fallback),
            )));
        }
    }

    // Fast-path: `SELECT (COUNT(?s) AS ?c) WHERE { ?s ?p ?o FILTER ISBLANK(?s) }`
    // answered from SPOT leaflet metadata by scanning the blank-node SubjectId range.
    if enable_fused_fast_paths {
        if let Some(out_var) = detect_count_blank_node_subjects(query) {
            let fallback = build_operator_tree_inner(query, stats.clone(), false, planning)?;
            return Ok(Box::new(count_blank_node_subjects_operator(
                out_var,
                Some(fallback),
            )));
        }
    }

    // Fast-path: `SELECT (COUNT(?o) AS ?c) WHERE { ?s ?p ?o FILTER ISLITERAL(?o) }`
    // answered from PSOT leaflet metadata by counting non-node-ref `o_type` rows.
    if enable_fused_fast_paths {
        if let Some(out_var) = detect_count_literal_objects(query) {
            let fallback = build_operator_tree_inner(query, stats.clone(), false, planning)?;
            return Ok(Box::new(count_literal_objects_operator(
                out_var,
                Some(fallback),
            )));
        }
    }

    // Fast-path: `SELECT (COUNT(DISTINCT ?s|?p|?o) AS ?c) WHERE { ?s ?p ?o }`
    // answered metadata-only: subjects from SPOT `lead_group_count` + boundary
    // correction, predicates from PSOT `p_const` transitions, objects from OPST
    // `lead_group_count` + boundary correction. The object variant is mutually
    // exclusive with every detector between here and its old position, so folding
    // it into this block does not change which fast path fires.
    if enable_fused_fast_paths {
        if let Some((position, out_var)) = detect_count_distinct_position(query) {
            let fallback = build_operator_tree_inner(query, stats.clone(), false, planning)?;
            return Ok(Box::new(count_distinct_position_operator(
                position,
                out_var,
                Some(fallback),
            )));
        }
    }

    // Fast-path: `SELECT (COUNT(?s) AS ?c) WHERE { ?s ?p ?o }`
    // answered metadata-only by summing leaf row_count across a branch manifest.
    if enable_list_corrected_fast_paths {
        if let Some((out_var, lists)) = detect_count_triples(query) {
            if enable_fused_fast_paths || lists {
                let fallback = build_operator_tree_inner(query, stats.clone(), false, planning)?;
                return Ok(Box::new(count_triples_operator(
                    out_var,
                    lists,
                    Some(fallback),
                )));
            }
        }
    }

    // `?a <p1> ?b . OPTIONAL { ?b <p2> ?c . ?c <p3> ?d }` COUNT(*) is now handled
    // by the generic count planner above (CountPlanRoot::OptionalChainHead).

    // Fast-path: `SELECT (COUNT(*) AS ?c) WHERE { <S> <p>+ ?o }`
    // Avoids repeated range scans by building adjacency once and traversing.
    if enable_fused_fast_paths {
        if let Some((pred_sid, subject, out_var)) =
            detect_property_path_plus_fixed_subject_count_all(query)
        {
            let fallback = build_operator_tree_inner(query, stats.clone(), false, planning)?;
            return Ok(Box::new(property_path_plus_count_all_operator(
                pred_sid,
                subject,
                out_var,
                Some(fallback),
            )));
        }
    }

    // Fast-path: UNION-of-triples optionally constrained by same-subject star joins and/or FILTER(?s = ?o).
    if enable_fused_fast_paths {
        if let Some((union_preds, extra_preds, mode, out_var)) = detect_union_star_count_all(query)
        {
            let fallback = build_operator_tree_inner(query, stats.clone(), false, planning)?;
            return Ok(Box::new(UnionStarCountAllOperator::new(
                union_preds,
                extra_preds,
                mode,
                out_var,
                Some(fallback),
            )));
        }
    }

    // Fast-path: `SELECT (COUNT(*) AS ?c) WHERE { ?s <p1> ?x . ?x <p2>+ ?o }`
    // Avoids closure materialization by counting reachability.
    if enable_fused_fast_paths {
        if let Some((p1, p2, out_var)) = detect_transitive_path_plus_count_all(query) {
            let fallback = build_operator_tree_inner(query, stats.clone(), false, planning)?;
            return Ok(Box::new(transitive_path_plus_count_all_operator(
                p1,
                p2,
                out_var,
                Some(fallback),
            )));
        }
    }

    // Fast-path: constant-object star constraints + numeric existence filter + label ORDER BY + LIMIT.
    if enable_fused_fast_paths {
        if let Some(spec) = detect_star_const_numeric_label_order_limit(query) {
            let fallback = build_operator_tree_inner(query, stats.clone(), false, planning)?;
            let threshold = match spec.numeric_threshold {
                Term::Value(v) => v,
                _ => return Ok(fallback),
            };
            return Ok(star_const_ordered_limit_operator(
                spec.subject_var,
                spec.label_var,
                spec.label_pred,
                spec.const_constraints,
                spec.numeric_pred,
                threshold,
                spec.limit,
                Some(fallback),
            ));
        }
    }

    // Fast-path: `ORDER BY DESC(?o) LIMIT k` over a single bound predicate's
    // object (optionally `?s a <Class>`), served by a bounded reverse scan of
    // the POST index tail instead of a full-drain top-k sort.
    if enable_fused_fast_paths {
        if let Some(spec) = detect_post_order_desc_limit(query, stats.as_deref()) {
            let fallback = build_operator_tree_inner(query, stats.clone(), false, planning)?;
            return Ok(post_order_desc_limit_operator(
                spec.projected,
                spec.subject_var,
                spec.object_var,
                spec.anchor_pred,
                spec.class_term,
                spec.distinct,
                spec.limit,
                spec.offset,
                Some(fallback),
            ));
        }
    }

    // Fast-path: flat-rank vector scoring (`bind ?score dotProduct(?vec, C)`
    // over a single vector predicate, optional threshold/order/limit), served
    // by a direct scan of the packed f32 vector arena instead of driving
    // every row through scan → bind → filter → sort.
    if enable_fused_fast_paths {
        if let Some(spec) = crate::fast_vector_topk::detect_vector_topk(query) {
            let fallback = build_operator_tree_inner(query, stats.clone(), false, planning)?;
            return Ok(crate::fast_vector_topk::vector_topk_operator(
                spec,
                Some(fallback),
            ));
        }
    }

    // Fast-path: label scan + regex filter + rdf:type membership check.
    if enable_fused_fast_paths {
        if let Some(spec) = detect_label_regex_type(query) {
            let fallback = build_operator_tree_inner(query, stats.clone(), false, planning)?;
            return Ok(label_regex_type_operator(
                spec.subject_var,
                spec.label_var,
                spec.label_pred,
                spec.class_term,
                spec.regex_pattern,
                spec.regex_flags,
                Some(fallback),
            ));
        }
    }

    // Fast-path: `?s <p_group> ?o GROUP BY ?o` top-k with same-subject star constraints:
    // `?s <p_group> ?o . ?s <p_filter1> ?x1 . ...`
    //
    // Avoids join materialization and generic group-by for common benchmark shapes.
    if enable_fused_fast_paths {
        if let Some((
            group_pred,
            filter_preds,
            select_schema,
            _s_var,
            o_var,
            count_var,
            min_var,
            max_var,
            sample_var,
            limit,
        )) = detect_group_by_object_star_topk(query)
        {
            let fallback = build_operator_tree_inner(query, stats.clone(), false, planning)?;
            return Ok(Box::new(GroupByObjectStarTopKOperator::new(
                group_pred,
                filter_preds,
                o_var,
                count_var,
                min_var,
                max_var,
                sample_var,
                limit,
                select_schema,
                Some(fallback),
            )));
        }
    }

    // The two count lanes below read stored rows, so neither answers a
    // pattern the request reads as RDF lists (`crate::list_view`, the Graph
    // Store `GET`), and neither detector accepts one. Over a default graph of several
    // graphs (or of none) the union site says why it stood down where the
    // query is its shape apart from the view; the kill switch, where it is on,
    // is the reason given. The one-graph sites stay silent, as main's do.
    if list_view
        && !planning.is_history()
        && !trailing_values
        && matches!(
            planning.index_scope_kind,
            ScopeKind::Union | ScopeKind::Empty
        )
    {
        let stored = query.with_patterns(crate::list_view::without_list_view(&query.patterns));
        let reason = if fast_paths_globally_disabled {
            FastPathFallback::KillSwitch
        } else {
            FastPathFallback::ListView
        };
        if detect_predicate_group_by_object_count_topk(&stored).is_some() {
            stamp_fast_path(
                crate::fast_group_count_firsts::GROUP_BY_OBJECT_COUNT_TOPK_UNION_SITE,
                FastPathOutcome::Fallback(reason),
            );
        }
        if detect_predicate_object_count(&stored).is_some() {
            stamp_fast_path(
                crate::fast_group_count_firsts::PREDICATE_OBJECT_COUNT_UNION_SITE,
                FastPathOutcome::Fallback(reason),
            );
        }
    }

    // Fast-path: `?s <p> ?o GROUP BY ?o COUNT(?s)` top-k using leaflet FIRST headers.
    //
    // This avoids decoding leaflets for long (p,o) runs that span leaflet boundaries.
    // Skipped in `History` mode for the same reason as the fused fast paths above:
    // the path emits current-state counts and ignores retracts.
    //
    // Over a default graph of several graphs (or of none) the operator groups
    // the union, which answers to the kill switch: under it, the union site
    // says so here, since no operator is built to say it at open.
    if fast_paths_globally_disabled
        && !planning.is_history()
        && !trailing_values
        && !list_view
        && matches!(
            planning.index_scope_kind,
            ScopeKind::Union | ScopeKind::Empty
        )
        && detect_predicate_group_by_object_count_topk(query).is_some()
    {
        stamp_fast_path(
            crate::fast_group_count_firsts::GROUP_BY_OBJECT_COUNT_TOPK_UNION_SITE,
            FastPathOutcome::Fallback(FastPathFallback::KillSwitch),
        );
    }
    if !planning.is_history() && !fast_paths_globally_disabled && !trailing_values && !list_view {
        if let Some((pred, s_var, o_var, count_var, limit)) =
            detect_predicate_group_by_object_count_topk(query)
        {
            stamp_fast_path("group_by_object_count_topk", FastPathOutcome::Proceed);
            // Keep the best `LIMIT + OFFSET` groups, then skip `OFFSET` of them.
            let offset = query.offset.unwrap_or(0);
            let topk: BoxedOperator = Box::new(PredicateGroupCountFirstsOperator::new(
                s_var,
                o_var,
                count_var,
                pred,
                limit.saturating_add(offset),
                planning.mode(),
            ));
            return Ok(if offset > 0 {
                Box::new(OffsetOperator::new(topk, offset))
            } else {
                topk
            });
        }
    }

    // Fast-path: SUM(STRLEN(GROUP_CONCAT(...))) over a single predicate.
    if enable_fused_fast_paths {
        if let Some((pred, sep, out_var)) = detect_sum_strlen_group_concat_subquery(query) {
            let fallback = build_operator_tree_inner(query, stats.clone(), false, planning)?;
            return Ok(Box::new(sum_strlen_group_concat_operator(
                pred,
                sep,
                out_var,
                Some(fallback),
            )));
        }
    }

    // Fast-path: `SELECT (COUNT(?s) AS ?c) WHERE { ?s <p> <o> }` using leaflet FIRST headers.
    // Skipped in `History` mode (current-state count semantics).
    //
    // Over a default graph of several graphs (or of none) the operator counts
    // the union, which answers to the kill switch: under it, the union site
    // says so here, since no operator is built to say it at open.
    if fast_paths_globally_disabled
        && !planning.is_history()
        && !trailing_values
        && !list_view
        && matches!(
            planning.index_scope_kind,
            ScopeKind::Union | ScopeKind::Empty
        )
        && detect_predicate_object_count(query).is_some()
    {
        stamp_fast_path(
            crate::fast_group_count_firsts::PREDICATE_OBJECT_COUNT_UNION_SITE,
            FastPathOutcome::Fallback(FastPathFallback::KillSwitch),
        );
    }
    if !planning.is_history() && !fast_paths_globally_disabled && !trailing_values && !list_view {
        if let Some((pred, s_var, obj, count_var)) = detect_predicate_object_count(query) {
            stamp_fast_path("predicate_object_count", FastPathOutcome::Proceed);
            let mut operator: BoxedOperator = Box::new(PredicateObjectCountFirstsOperator::new(
                pred,
                s_var,
                obj,
                count_var,
                planning.mode(),
            ));

            // ORDER BY
            if !query.ordering.is_empty() {
                operator = Box::new(SortOperator::new(operator, query.ordering.clone()));
            }

            // PROJECT
            if let Some(vars) = query.output.projected_vars() {
                if !vars.is_empty() {
                    operator = Box::new(ProjectOperator::new(operator, vars.to_vec()));
                }
            }

            // DISTINCT
            if query.output.is_distinct() {
                operator = Box::new(DistinctOperator::new(operator));
            }

            // OFFSET
            if let Some(offset) = query.offset {
                if offset > 0 {
                    operator = Box::new(OffsetOperator::new(operator, offset));
                }
            }

            // LIMIT
            if let Some(limit) = query.limit {
                operator = Box::new(LimitOperator::new(operator, limit));
            }

            return Ok(operator);
        }
    }

    // Fast-path: per-predicate count answered from POST leaf-directory metadata
    // (exact — see stats_query.rs for why the old IndexStats numbers were wrong
    // answers, differential harness FD-3). Skipped in `History` mode (directory
    // rows are current-state only) and under the kill switch. `stats.is_some()`
    // both keeps the probe to plausibly-indexed ledgers AND is the re-entry
    // guard — the fallback below recurses with `stats = None`, so a false here on
    // that recursion stops this fast path re-wrapping itself. The operator's
    // open()-time gate (a scope of one graph whose index is current) is the
    // real guard, declining to the generic fallback under overlay novelty,
    // time-travel, a non-root policy, or multi-ledger.
    //
    // Over a default graph of several graphs, or of none, the count reads the
    // union of the members (`count_by_predicate_union_operator`), which stamps
    // only its own site and only at open(), so a site that proceeded is one
    // that answered. It answers to the kill switch by stamping that site; the
    // one-graph operator keeps its plan-time switch unchanged.
    let union_scope = matches!(
        planning.index_scope_kind,
        ScopeKind::Union | ScopeKind::Empty
    );
    if fast_paths_globally_disabled
        && union_scope
        && !planning.is_history()
        && !trailing_values
        && stats.is_some()
        && detect_stats_count_by_predicate(query).is_some()
    {
        stamp_fast_path(
            STATS_COUNT_BY_PREDICATE_UNION_SITE,
            FastPathOutcome::Fallback(FastPathFallback::KillSwitch),
        );
    }
    if !planning.is_history()
        && !fast_paths_globally_disabled
        && !trailing_values
        && stats.is_some()
    {
        // The count over several graphs reads stored rows, and does not
        // answer for the view of RDF lists: it stands down for the
        // general plan, saying so. Over one graph, the list census corrects
        // the stored counts where the view answers the query's one pattern.
        let detected = match detect_stats_count_by_predicate(query) {
            Some(_) if union_scope && list_view => {
                stamp_fast_path(
                    STATS_COUNT_BY_PREDICATE_UNION_SITE,
                    FastPathOutcome::Fallback(FastPathFallback::ListView),
                );
                None
            }
            detected => detected.filter(|(_, _, lists)| *lists || !list_view),
        };
        if let Some((pred_var, count_var, lists)) = detected {
            // EXPLAIN seed (PR-1): planned here; the FastPathOperator below
            // stamps the runtime Proceed/Fallback(GateDeclined) at open().
            if !union_scope {
                stamp_fast_path("stats_count_by_predicate", FastPathOutcome::Proceed);
            }
            // Build the fallback: the same query as a generic GROUP BY,
            // producing the operator's internal `[pred, count]` schema (output
            // forced to those two vars; ORDER BY / LIMIT / OFFSET stripped,
            // since those wrap the operator below). Recurse with stats=None so
            // this fast path isn't re-entered. The operator streams from this
            // fallback whenever the directory-count gate declines (overlay,
            // time-travel, policy, multi-ledger) — which also keeps a non-root
            // policy's restricted predicates from leaking through stale counts.
            let mut fallback_query = query.clone();
            fallback_query.output = QueryOutput::select_all(vec![pred_var, count_var]);
            fallback_query.ordering = Vec::new();
            fallback_query.order_binds = Vec::new();
            fallback_query.limit = None;
            fallback_query.offset = None;
            let fallback = build_operator_tree_inner(
                &fallback_query,
                None,
                enable_fused_fast_paths,
                planning,
            )?;

            let mut operator: BoxedOperator = if union_scope {
                Box::new(count_by_predicate_union_operator(
                    pred_var,
                    count_var,
                    Some(fallback),
                ))
            } else {
                Box::new(stats_count_by_predicate_operator(
                    pred_var,
                    count_var,
                    lists,
                    Some(fallback),
                ))
            };

            // ORDER BY (on predicate or count)
            if !query.ordering.is_empty() {
                operator = Box::new(SortOperator::new(operator, query.ordering.clone()));
            }

            // PROJECT (select specific columns)
            if let Some(vars) = query.output.projected_vars() {
                if !vars.is_empty() {
                    operator = Box::new(ProjectOperator::new(operator, vars.to_vec()));
                }
            }

            // DISTINCT
            if query.output.is_distinct() {
                operator = Box::new(crate::distinct::DistinctOperator::new(operator));
            }

            // OFFSET: unreachable. detect_stats_count_by_predicate declines any
            // query with `offset.is_some()` (~:1690) — OFFSET is not idempotent
            // when the fallback re-applies the full modifier stack — so it is
            // always None here. Asserted rather than wrapped so the next reader
            // need not re-derive the double-OFFSET analysis.
            debug_assert!(
                query.offset.is_none(),
                "stats-count dispatch reached with OFFSET set; the detector must decline it"
            );

            // LIMIT
            if let Some(limit) = query.limit {
                operator = Box::new(LimitOperator::new(operator, limit));
            }

            return Ok(operator);
        }
    }

    // Compute per-operator downstream dependency sets for trimming.
    // Done before building WHERE operators so we can push projection into the WHERE clause.
    let variable_deps = compute_variable_deps(query);

    // Build WHERE clause operators with projection pushdown
    let required_where_vars = variable_deps
        .as_ref()
        .map(|d| d.required_where_vars.as_slice());
    // needed-vars for WHERE planning: derived from variable_deps when available,
    // otherwise treat all WHERE-bound vars as needed (wildcard/boolean/construct cases).
    let mut needed_where_vars: HashSet<VarId> = HashSet::new();
    if let Some(req) = required_where_vars {
        needed_where_vars.extend(req.iter().copied());
    } else if matches!(query.output, QueryOutput::Ask)
        && query.grouping.is_none()
        && query.ordering.is_empty()
        && query.order_binds.is_empty()
        && query.post_values.is_none()
        && result_is_multiplicity_blind(query)
    {
        // A licensed, modifier-free ASK reads nothing but solution-sequence
        // emptiness, so no variable is "needed after WHERE" — the same
        // empty-set a constant-template CONSTRUCT gets via
        // `compute_variable_deps`. `referenced_vars()` still reports `None`
        // for ASK (its conservative all-vars answer stays right for every
        // other consumer of variable deps); this narrows only the WHERE
        // planner's needed set, which `compute_where_var_stats` treats as the
        // protected set. With it empty, `property_join_needed_vars` can demote
        // an unread fan-out object var to an existence-only constraint — join
        // and FILTER variables stay protected through `var_counts` (their
        // reference count exceeds one). Any solution modifier that could read
        // a variable (grouping, ordering, post-VALUES) or observe multiplicity
        // (OFFSET, via the license check) falls through to the conservative
        // all-vars default.
    } else {
        let mut counts: HashMap<VarId, usize> = HashMap::new();
        let mut vars: HashSet<VarId> = HashSet::new();
        collect_var_stats(&query.patterns, &mut counts, &mut vars);
        vars.extend(counts.keys().copied());
        needed_where_vars = vars;
    }

    // The WHERE planner takes the GROUP BY keys as a hint (it can stream-group
    // a sorted scan). The remainder of the grouping phase (aggregates, HAVING,
    // post-binds) is consumed by the shared `apply_solution_modifiers` tail.
    let group_by_vec: Vec<VarId> = query
        .grouping
        .iter()
        .flat_map(Grouping::group_by_vars)
        .collect();

    // WHERE-level early dedup (project away dead vars, collapse duplicate rows
    // between joins) is sound only when downstream cannot observe row
    // multiplicity. With a grouping phase there are two consumers to clear:
    // every aggregate must be duplicate-insensitive (COUNT/SUM/AVG/… DISTINCT,
    // or MIN/MAX/SAMPLE), AND nothing may read a non-key variable raw. A
    // non-key variable surviving the grouping stage comes out as a per-group
    // LIST (the JSON-LD grouped projection), which observes multiplicity —
    // note `aggregates()` is empty for a dedup-only `GROUP BY ?g`, where the
    // aggregate check alone is vacuously true. An outer SELECT DISTINCT does
    // NOT license dedup — it dedups result rows *after* aggregation, so a
    // plain COUNT under it still observes pre-aggregation multiplicity.
    // Without grouping, SELECT DISTINCT is the license for a SELECT — and
    // CONSTRUCT/DESCRIBE and ASK each carry their own, because their results
    // (an RDF graph; a boolean) are not solution bags. See
    // `result_is_multiplicity_blind`.
    let where_dedup_safe = match query.grouping.as_ref() {
        Some(g) => {
            let aggregates_ok = g
                .aggregates()
                .all(|spec| spec.function.duplicate_insensitive());
            // `required_aggregate_vars` is what the grouping stage's OUTPUT must
            // carry, so it already folds in projection, HAVING, post-binds and
            // ORDER BY. Anything in it that is not a GROUP BY key or an
            // aggregate output passes through raw as a grouped list.
            let keys: HashSet<VarId> = g.group_by_vars().collect();
            let agg_outputs: HashSet<VarId> = g.aggregates().map(|s| s.output_var).collect();
            let no_raw_passthrough = variable_deps.as_ref().is_some_and(|d| {
                d.required_aggregate_vars
                    .iter()
                    .all(|v| keys.contains(v) || agg_outputs.contains(v))
            });
            aggregates_ok && no_raw_passthrough
        }
        None => query.output.is_distinct() || result_is_multiplicity_blind(query),
    };

    let mut operator = build_where_operators_with_needed(
        &query.patterns,
        stats,
        &needed_where_vars,
        &group_by_vec,
        where_dedup_safe,
        required_where_vars,
        planning,
    )?;

    // Apply post-query VALUES clause after the WHERE tree is fully built.
    // This is kept separate from `patterns` so the WHERE-clause planner cannot
    // reorder it relative to OPTIONAL/UNION (which would change semantics).
    if let Some(post_values) = &query.post_values {
        operator = Box::new(crate::values::ValuesOperator::new(
            operator,
            post_values.vars.clone(),
            post_values.rows.clone(),
        ));
        // The level's generated binds read the VALUES variables: they run
        // after the join, in order, as trailing WHERE binds would.
        for (var, expr) in &post_values.then {
            operator = Box::new(
                crate::bind::BindOperator::new(operator, *var, expr.clone(), vec![])
                    .with_planning(*planning),
            );
        }
    }

    // The solution-modifier tail (grouping → HAVING → post-binds → order-binds
    // → sort/validate → PROJECT → DISTINCT → OFFSET → LIMIT) is shared with the
    // per-row correlated-subquery pipeline (`SubqueryOperator`) via
    // `apply_solution_modifiers`, so both inherit identical modifier semantics.
    // Only the WHERE build and outermost-only concerns (post-VALUES) stay here.
    let projected = query.output.projected_vars();
    let ordering = bindable_sort_keys(
        &query.ordering,
        projected.as_deref(),
        query.grouping.as_ref(),
        &query.order_binds,
        &query.patterns,
        query.post_values.as_ref(),
    );
    // The grouped count over several graphs (or none) never sees a list-view
    // triple's rows, which its scan does not carry alone; say so where the
    // query is the lane's shape.
    if list_view
        && matches!(
            planning.index_scope_kind,
            ScopeKind::Union | ScopeKind::Empty
        )
    {
        crate::union_group_count::stamp_list_view_decline(query);
    }
    apply_solution_modifiers(
        operator,
        query.grouping.as_ref(),
        &query.order_binds,
        &ordering,
        projected.as_deref(),
        query.output.ungrouped_projection(),
        query.output.is_distinct(),
        query.offset,
        query.limit,
        detect_partitioned_group_by(query),
        variable_deps.as_ref(),
        planning,
    )
}

/// The ORDER BY keys some stage of a query level can bind: its WHERE
/// (`patterns`, a trailing VALUES), its grouping (keys, aggregate outputs,
/// binds), its ORDER BY expressions, or a seed through its projection. A key
/// none of them binds is unbound in every solution, so it orders nothing
/// (an unbound key sorts the same in every row, SPARQL 1.1 §15.1): it is
/// dropped, and `ORDER BY ?nosuch` returns the solutions unordered by it
/// instead of failing the plan. A key some stage binds is kept, so a plan that
/// loses one still fails the sort validation in [`apply_solution_modifiers`].
///
/// Borrows `ordering` unchanged in the usual case, where every key is
/// projected, grouped or an ORDER BY expression: the WHERE is walked only for
/// a key that is none of these.
pub(crate) fn bindable_sort_keys<'a>(
    ordering: &'a [SortSpec],
    select: Option<&[VarId]>,
    grouping: Option<&Grouping>,
    order_binds: &[(VarId, Expression)],
    patterns: &[Pattern],
    post_values: Option<&crate::ir::PostValues>,
) -> std::borrow::Cow<'a, [SortSpec]> {
    use std::borrow::Cow;
    let staged = |v: VarId| {
        select.is_some_and(|s| s.contains(&v))
            || order_binds.iter().any(|(out, _)| *out == v)
            || grouping.is_some_and(|g| {
                g.group_by_vars().any(|k| k == v)
                    || g.aggregates().any(|spec| spec.output_var == v)
                    || g.binds().any(|(out, _)| *out == v)
            })
    };
    if ordering.iter().all(|spec| staged(spec.var)) {
        return Cow::Borrowed(ordering);
    }
    let produced: HashSet<VarId> = crate::ir::pattern::produced_vars_of(patterns)
        .into_iter()
        .chain(
            post_values
                .into_iter()
                .flat_map(crate::ir::PostValues::produced_vars),
        )
        .collect();
    let bindable = |v: VarId| staged(v) || produced.contains(&v);
    if ordering.iter().all(|spec| bindable(spec.var)) {
        return Cow::Borrowed(ordering);
    }
    Cow::Owned(
        ordering
            .iter()
            .filter(|spec| bindable(spec.var))
            .cloned()
            .collect(),
    )
}

/// A grouping-stage plan error about one variable, typed so callers holding
/// the query's registry name the variable (`QueryError::name_variables`).
fn grouping_var_error(var: VarId, stage: crate::ir::ReadStage) -> QueryError {
    QueryError::UngroupedRead(crate::ir::UngroupedRead { var, stage })
}

/// Apply the SPARQL solution-modifier tail to an already-built WHERE operator.
///
/// Shared by the top-level query pipeline (`build_operator_tree_inner`) and the
/// per-row correlated-subquery pipeline (`SubqueryOperator`). Runs, in order:
/// GROUP BY + aggregation, HAVING, post-aggregation binds, expression/aggregate
/// ORDER-BY binds, sort-var validation, ORDER BY (with safe top-k and the
/// project-distinct-before-sort optimization), PROJECT, DISTINCT, OFFSET, LIMIT.
///
/// `operator` is the WHERE output (seeded or not). `select_vars` is the plain
/// projected-variable list (`None` = no projection, e.g. wildcard). Outermost-
/// only concerns (output formatting, CONSTRUCT/ASK, post-VALUES) stay in the
/// caller. `variable_deps` drives projection trimming; pass `None` to skip it.
/// `partitioned` is the streaming-GroupAggregate partition hint (callers that
/// don't benefit pass `false`).
///
/// `ungrouped` says whether the projection may read a variable the grouping
/// does not produce (as a per-group list): only a JSON-LD top-level query may.
/// Every other post-grouping read of such a variable — HAVING, the grouping's
/// binds, ORDER BY, and the projection under
/// [`UngroupedProjection::Reject`] — fails the plan here, in every build
/// ([`Grouping::first_ungrouped_read`]). A sub-query passes `Reject`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn apply_solution_modifiers(
    mut operator: BoxedOperator,
    grouping: Option<&Grouping>,
    order_binds: &[(VarId, Expression)],
    ordering: &[SortSpec],
    select_vars: Option<&[VarId]>,
    ungrouped: UngroupedProjection,
    distinct: bool,
    offset: Option<usize>,
    limit: Option<usize>,
    partitioned: bool,
    variable_deps: Option<&VariableDeps>,
    planning: &PlanningContext,
) -> Result<BoxedOperator> {
    // The partitioned hint promises the child stream arrives grouped by the
    // GROUP BY key (comparator-adjacent), which only current-mode scans
    // honor. A history plan's scan emits the *event stream* in collection
    // order — persisted sidecar + base rows first, then novelty appended
    // (`BinaryHistoryScanOperator::collect_history_flakes`) — so one key's
    // rows are not adjacent once any part of the range is index-served, and
    // the adjacency-based streaming lane would emit one group per key *run*
    // (e.g. `GROUP BY ?s COUNT(*)` splitting every subject into per-source
    // groups of 1). Demote here, next to the consumer, so no caller can
    // reintroduce the unsound combination.
    //
    // A default graph of several graphs breaks the promise too: each member's
    // scan arrives sorted by the key, but `DatasetOperator` drains the members
    // one after another, so one key's rows come in one run per member. The
    // operator also checks its scope at open, by the same definition
    // (`planning.index_scope_kind` here, `ExecutionContext::scope_kind`
    // there).
    let partitioned =
        partitioned && !planning.is_history() && planning.index_scope_kind == ScopeKind::One;
    // Flatten the grouping phase's data for consumption below. The variant
    // distinction has already done its structural work at the IR boundary; the
    // tail treats both variants uniformly. Cloning is cheap — both vectors are
    // short and this is one-shot setup, not per-row work.
    let group_by_vec: Vec<VarId> = grouping
        .into_iter()
        .flat_map(Grouping::group_by_vars)
        .collect();
    let mut aggregates_vec: Vec<AggregateSpec> = grouping
        .map(|g| g.aggregates().cloned().collect())
        .unwrap_or_default();
    let post_binds_vec: Vec<(VarId, Expression)> = grouping
        .map(|g| g.binds().cloned().collect())
        .unwrap_or_default();
    let having_expr: Option<&Expression> = grouping.and_then(Grouping::having);

    let needs_grouping = !group_by_vec.is_empty() || !aggregates_vec.is_empty();

    // SPARQL 1.1 §11.4 (GROUP BY) / §18.5: a GROUP BY variable — or, in an
    // ungrouped query, a SELECT variable — that the WHERE never binds is legal.
    // It is simply unbound: every solution shares the same unbound value, so
    // they collapse into one group on that key, and the variable is reported
    // unbound. Materialize such variables as Unbound columns (an identity
    // `BIND(?v AS ?v)` over the absent var evaluates to Unbound) so grouping and
    // projection treat them as unbound instead of failing the schema lookup.
    // Aggregate INPUT variables are intentionally NOT padded here — a missing
    // aggregate input stays an error.
    let mut where_schema_vec: Vec<VarId> = operator.schema().to_vec();
    {
        let mut want: Vec<VarId> = group_by_vec.clone();
        if !needs_grouping {
            if let Some(sv) = select_vars {
                want.extend_from_slice(sv);
            }
        }
        for v in want {
            if !where_schema_vec.contains(&v) {
                operator = Box::new(crate::bind::BindOperator::new(
                    operator,
                    v,
                    Expression::Var(v),
                    Vec::new(),
                ));
                where_schema_vec.push(v);
            }
        }
    }
    // SPARQL 1.1 §18.5.1 lets an aggregate read a variable that is also a GROUP BY
    // key: `SELECT ?k (COUNT(?k) AS ?n) … GROUP BY ?k` answers, per group, the
    // number of solutions in which `?k` is bound.
    //
    // The traditional grouping path cannot compute that as written.
    // `GroupByOperator::build_output_row` puts the *scalar* key value in group-key
    // columns and only wraps non-key columns as `Binding::Grouped`, and
    // `AggregateFn::apply` returns its input unchanged when it isn't `Grouped` —
    // so an aggregate pointed at a key column would answer with the key term
    // itself. So copy each aggregated key into a fresh non-key column before
    // grouping and point the aggregate at the copy. `Expression::Var(k)`
    // reproduces the key's unbound-ness, so an OPTIONAL-bound key keeps
    // `COUNT(?k)` and `COUNT(*)` differing exactly where the spec says they
    // should. The streaming path reads the copy as an ordinary upstream column,
    // so one rewrite serves both operators.
    let group_by_set: HashSet<VarId> = group_by_vec.iter().copied().collect();
    let mut aliased_deps: Option<VariableDeps> = None;
    if aggregates_vec.iter().any(|s| {
        s.function
            .input_var()
            .is_some_and(|v| group_by_set.contains(&v))
    }) {
        // Mint copies above every id any stage from here on can name. WHERE-internal
        // variables that never reached this schema are already consumed, so they
        // cannot be confused with a copy.
        let mut named: Vec<VarId> = where_schema_vec.clone();
        named.extend(group_by_vec.iter().copied());
        for spec in &aggregates_vec {
            named.push(spec.output_var);
            named.extend(spec.function.input_var());
        }
        for (var, expr) in post_binds_vec.iter().chain(order_binds.iter()) {
            named.push(*var);
            named.extend(expr.referenced_vars());
        }
        if let Some(expr) = having_expr {
            named.extend(expr.referenced_vars());
        }
        named.extend(ordering.iter().map(|s| s.var));
        named.extend(select_vars.into_iter().flatten().copied());
        if let Some(deps) = variable_deps {
            named.extend(deps.required_where_vars.iter().copied());
            named.extend(deps.required_groupby_vars.iter().copied());
            named.extend(deps.required_aggregate_vars.iter().copied());
            named.extend(deps.required_having_vars.iter().copied());
            named.extend(deps.required_sort_vars.iter().copied());
            named.extend(deps.required_bind_vars.iter().flatten().copied());
        }
        let mut next_id = named
            .iter()
            .map(|v| v.0)
            .max()
            .map_or(0, |m| m.saturating_add(1));

        // One copy per distinct key, however many aggregates read it.
        let mut copies: Vec<(VarId, VarId)> = Vec::new();
        for spec in &mut aggregates_vec {
            let Some(input_var) = spec.function.input_var() else {
                continue;
            };
            if !group_by_set.contains(&input_var) {
                continue;
            }
            let copy = match copies.iter().find(|(key, _)| *key == input_var) {
                Some((_, copy)) => *copy,
                None => {
                    let copy = VarId(next_id);
                    next_id = next_id.saturating_add(1);
                    copies.push((input_var, copy));
                    copy
                }
            };
            spec.function.substitute_var(input_var, copy);
        }

        for (key, copy) in &copies {
            operator = Box::new(crate::bind::BindOperator::new(
                operator,
                *copy,
                Expression::Var(*key),
                Vec::new(),
            ));
            where_schema_vec.push(*copy);
        }

        // `variable_deps` was computed from the pre-rewrite IR, so it does not
        // know the copies exist. Without this, `GroupByOperator`'s projection
        // trimming drops the very column the aggregate now reads.
        if let Some(deps) = variable_deps {
            let mut deps = deps.clone();
            deps.required_groupby_vars
                .extend(copies.iter().map(|(_, copy)| *copy));
            aliased_deps = Some(deps);
        }
    }
    let variable_deps = aliased_deps.as_ref().or(variable_deps);

    // Get the schema after WHERE (before grouping), including any unbound pads.
    let where_schema: Arc<[VarId]> = Arc::from(where_schema_vec.into_boxed_slice());

    // After grouping, a variable the WHERE binds but the grouping neither keys,
    // aggregates nor binds is a per-group list. Only a JSON-LD top-level
    // projection may read one; any other read (HAVING, a SELECT expression, an
    // ORDER BY key or expression, a projection under `Reject`) fails the plan,
    // in every build — a sub-query can never return such a list. The error
    // carries the variable's id; callers holding the query's registry name it
    // (`QueryError::name_variables`).
    if let Some(g) = grouping {
        if let Some(read) =
            g.first_ungrouped_read(&where_schema, order_binds, ordering, select_vars, ungrouped)
        {
            return Err(QueryError::UngroupedRead(read));
        }
    }
    // With no per-group list allowed out, the grouping carries only what its own
    // stages read: keys and aggregate inputs into the aggregation, keys and
    // aggregate outputs out of it. Dependency trimming already does this when it
    // applies; a sub-query (no dependency sets) used to carry every WHERE column
    // through the traditional lane as a list.
    let reject_trim = ungrouped == UngroupedProjection::Reject && variable_deps.is_none();
    let groupby_trim: Option<Vec<VarId>> = reject_trim.then(|| {
        let mut vars = group_by_vec.clone();
        for spec in &aggregates_vec {
            match &spec.function {
                AggregateFn::CountDistinctAll(visible) => vars.extend(visible.iter().copied()),
                other => vars.extend(other.input_var()),
            }
        }
        vars
    });
    let aggregate_trim: Option<Vec<VarId>> = reject_trim.then(|| {
        let mut vars = group_by_vec.clone();
        vars.extend(aggregates_vec.iter().map(|spec| spec.output_var));
        vars
    });

    // GROUP BY + Aggregates
    // We use streaming GroupAggregateOperator when all aggregates are streamable
    // (COUNT, SUM, AVG, MIN, MAX). This is O(groups) memory instead of O(rows).
    if needs_grouping {
        // Validate group vars exist in where schema
        for var in &group_by_vec {
            if !where_schema.contains(var) {
                return Err(QueryError::VariableNotFound(format!(
                    "GROUP BY variable {var:?} not found in query schema"
                )));
            }
        }

        // Validate aggregates. No key-reading check here: the copy-before-group
        // rewrite above has already moved every such aggregate off its key
        // column, so the hazard it used to guard is unreachable.
        let current_schema = operator.schema();
        let mut seen_output_vars: HashSet<VarId> = HashSet::new();

        for spec in &aggregates_vec {
            if let Some(input_var) = spec.function.input_var() {
                if !current_schema.contains(&input_var) {
                    return Err(grouping_var_error(
                        input_var,
                        crate::ir::ReadStage::UnboundAggregateInput,
                    ));
                }
                if spec.output_var != input_var && current_schema.contains(&spec.output_var) {
                    return Err(grouping_var_error(
                        spec.output_var,
                        crate::ir::ReadStage::BoundAggregateOutput,
                    ));
                }
            } else if current_schema.contains(&spec.output_var) {
                return Err(grouping_var_error(
                    spec.output_var,
                    crate::ir::ReadStage::BoundAggregateOutput,
                ));
            }
            if !seen_output_vars.insert(spec.output_var) {
                return Err(grouping_var_error(
                    spec.output_var,
                    crate::ir::ReadStage::RepeatedAggregateOutput,
                ));
            }
        }

        // Try streaming path: GroupAggregateOperator replaces both GroupBy + Aggregate
        // when all aggregates are streamable (COUNT, SUM, AVG, MIN, MAX).
        let streaming_specs: Vec<StreamingAggSpec> = aggregates_vec
            .iter()
            .map(|spec| {
                let input_col = spec
                    .function
                    .input_var()
                    .and_then(|v| current_schema.iter().position(|&sv| sv == v));
                StreamingAggSpec {
                    function: spec.function.clone(),
                    input_col,
                    output_var: spec.output_var,
                }
            })
            .collect();

        // The streaming GroupAggregateOperator only outputs GROUP BY keys + aggregate outputs.
        // If a JSON-LD top-level SELECT projects a *grouped* variable (non-key,
        // non-aggregate), the traditional GroupByOperator path must run so it
        // becomes a `Binding::Grouped(Vec<Binding>)` list. Every other surface
        // rejected that projection above. Post-aggregation bind outputs (e.g.
        // `(count(a)+count(b)) AS total`) are NOT grouped passthroughs — they are
        // computed by a downstream BindOperator — so they never force the
        // traditional path.
        let select_needs_grouped_vars = ungrouped == UngroupedProjection::PerGroupList
            && select_vars.is_some_and(|vars| {
                vars.iter().any(|v| {
                    where_schema.contains(v)
                        && !group_by_vec.contains(v)
                        && !aggregates_vec.iter().any(|a| a.output_var == *v)
                        && !post_binds_vec.iter().any(|(out, _)| out == v)
                })
            });

        let use_streaming = !aggregates_vec.is_empty()
            && GroupAggregateOperator::all_streamable(&streaming_specs)
            && !select_needs_grouped_vars;

        if use_streaming {
            // COUNT(DISTINCT) already deduplicates its input within each group.
            // A DISTINCT directly below it repeats that work across the full
            // group/input tuple. Remove only this terminal wrapper: earlier
            // dedup between joins still limits fan-out. Mixed aggregates and
            // grouped-list output retain their original multiplicities.
            if aggregates_vec.iter().all(|spec| {
                matches!(
                    spec.function,
                    AggregateFn::CountDistinct(_) | AggregateFn::CountDistinctAll(_)
                )
            }) {
                if let Some(input) = operator.take_distinct_input() {
                    operator = input;
                    tracing::debug!("elided terminal DISTINCT before distinct counts");
                }
            }
            // Streaming path: O(groups) memory
            tracing::debug!(
                group_by_count = group_by_vec.len(),
                agg_count = streaming_specs.len(),
                partitioned,
                "using streaming GroupAggregateOperator"
            );
            // GroupAggregateOperator replaces both GroupBy and Aggregate,
            // so use required_aggregate_vars (what the combined output must contain).
            operator = Box::new(
                GroupAggregateOperator::new(
                    operator,
                    group_by_vec.clone(),
                    streaming_specs,
                    None, // graph_view - will be set from context if needed
                    partitioned,
                )
                .with_out_schema(
                    variable_deps
                        .as_ref()
                        .map(|d| d.required_aggregate_vars.as_slice()),
                ),
            );
        } else {
            // Traditional path: GroupByOperator + AggregateOperator
            operator = Box::new(
                GroupByOperator::new(operator, group_by_vec.clone()).with_out_schema(
                    variable_deps
                        .as_ref()
                        .map(|d| d.required_groupby_vars.as_slice())
                        .or(groupby_trim.as_deref()),
                ),
            );
            if !aggregates_vec.is_empty() {
                operator = Box::new(
                    AggregateOperator::new(operator, aggregates_vec.clone()).with_out_schema(
                        variable_deps
                            .as_ref()
                            .map(|d| d.required_aggregate_vars.as_slice())
                            .or(aggregate_trim.as_deref()),
                    ),
                );
            }
        }
    }

    // Post-aggregation BINDs (e.g., SELECT (CEIL(?avg) AS ?ceil)): the ones
    // HAVING reads run before it, the rest after it
    // (`Grouping::binds_before_having`), each once per group.
    let before_having: Vec<bool> = grouping
        .map(Grouping::binds_before_having)
        .unwrap_or_default();
    let apply_binds = |mut operator: BoxedOperator, before: bool| -> BoxedOperator {
        for (i, (var, expr)) in post_binds_vec.iter().enumerate() {
            if before_having.get(i).copied().unwrap_or(false) != before {
                continue;
            }
            operator = Box::new(
                crate::bind::BindOperator::new(operator, *var, expr.clone(), vec![])
                    .with_planning(*planning)
                    .with_out_schema(
                        variable_deps
                            .as_ref()
                            .and_then(|d| d.required_bind_vars.get(i))
                            .map(std::vec::Vec::as_slice),
                    ),
            );
        }
        operator
    };
    operator = apply_binds(operator, true);

    // HAVING (filter on aggregated results)
    if let Some(expr) = having_expr {
        operator = Box::new(
            HavingOperator::new(operator, expr.clone(), *planning).with_out_schema(
                variable_deps
                    .as_ref()
                    .map(|d| d.required_having_vars.as_slice()),
            ),
        );
    }

    operator = apply_binds(operator, false);

    // Expression-based ORDER BY binds (e.g. `ORDER BY DESC(?a / ?b)`).
    //
    // Evaluated once per solution as a dedicated stage AFTER
    // grouping/aggregation/HAVING/post-binds and BEFORE the sort, so the sort
    // keys can reference GROUP BY keys, aggregate outputs, and SELECT post-binds.
    // For ungrouped queries this is simply a post-WHERE stage. This placement is
    // what makes expression ORDER BY work uniformly across no-grouping,
    // dedup-only GROUP BY (no aggregation stage), and aggregating queries.
    // Under grouping, an order-key expression reads only keys, aggregate
    // outputs and bind outputs: `first_ungrouped_read` rejected the plan above
    // otherwise.
    if !order_binds.is_empty() {
        for (var, expr) in order_binds {
            operator = Box::new(
                crate::bind::BindOperator::new(operator, *var, expr.clone(), vec![])
                    .with_planning(*planning),
            );
        }
    }

    // Get the schema after grouping/aggregation/binds (for validation)
    let post_group_schema: Arc<[VarId]> = Arc::from(operator.schema().to_vec().into_boxed_slice());

    // ORDER BY, PROJECT, DISTINCT, OFFSET, LIMIT
    //
    // SPARQL algebra conversion order is: ORDER BY → PROJECT → DISTINCT → SLICE.
    //
    // Generic optimization for DISTINCT SELECT queries:
    // If ORDER BY references ONLY projected variables, we can safely perform
    // PROJECT + DISTINCT before ORDER BY. This can drastically reduce sort input
    // size (and allow top-k truncation) while preserving semantics:
    // duplicates eliminated by DISTINCT have identical sort keys, so removing
    // them before sorting does not change the ordered set of unique solutions.
    let can_project_distinct_before_sort = distinct
        && !ordering.is_empty()
        && select_vars
            .is_some_and(|vars| !vars.is_empty() && ordering.iter().all(|s| vars.contains(&s.var)));

    // Validate SELECT vars (when present) exist in the post-group schema. An
    // ungrouped query padded its unbound SELECT vars above, so a miss here is
    // a grouped projection of a variable nothing binds: a client error, typed
    // so the API names the variable.
    if let Some(vars) = select_vars {
        if let Some(var) = vars.iter().find(|var| !post_group_schema.contains(var)) {
            return Err(QueryError::UngroupedRead(crate::ir::UngroupedRead {
                var: *var,
                stage: crate::ir::ReadStage::UnboundProjection,
            }));
        }
    }

    // Validate ORDER BY vars exist in the post-group schema. (A sort key
    // reading a per-group list was rejected by `first_ungrouped_read` above.)
    for spec in ordering {
        if !post_group_schema.contains(&spec.var) {
            return Err(QueryError::VariableNotFound(format!(
                "Sort variable {:?} not found in query schema",
                spec.var
            )));
        }
    }

    if can_project_distinct_before_sort {
        let distinct_vars: Vec<VarId> = match select_vars {
            Some(vars) => vars.to_vec(),
            None => operator.schema().to_vec(),
        };
        operator.set_distinct(&distinct_vars);
        // PROJECT
        if let Some(vars) = select_vars {
            operator = Box::new(ProjectOperator::new(operator, vars.to_vec()));
        }
        // DISTINCT (pre-sort)
        operator = Box::new(DistinctOperator::new(operator));

        // ORDER BY (post-distinct, projected vars only)
        let k = match (limit, offset) {
            (Some(limit), Some(offset)) => limit.saturating_add(offset),
            (Some(limit), None) => limit,
            _ => 0,
        };
        let can_topk = limit.is_some();
        // Deliberately NO scan-side `set_topk` here, unlike the sibling branch
        // below: the DISTINCT sits BELOW the sort on this path, so k scan rows can
        // dedup to FEWER than k. Pruning the scan to its top-k by sort key would
        // drop rows that dedup would have made room for, under-producing DISTINCT
        // results — so the push-down is unsound here even though `k`/`can_topk` are
        // computed identically to the sibling. This `SortOperator`'s own
        // post-DISTINCT top-k stays sound; only the scan-side prune is declined
        // (mirror of the ASC-declines note in the `else` branch below).
        let mut sort_op = if can_topk {
            SortOperator::new_topk(operator, ordering.to_vec(), k)
        } else {
            SortOperator::new(operator, ordering.to_vec())
        };
        sort_op = sort_op.with_out_schema(
            variable_deps
                .as_ref()
                .map(|d| d.required_sort_vars.as_slice()),
        );
        operator = Box::new(sort_op);
    } else {
        // ORDER BY (before projection - may reference vars not in SELECT)
        if !ordering.is_empty() {
            // Safe top-k: ORDER BY + (OFFSET o) + LIMIT l can keep only (o + l) rows.
            //
            // This is safe when DISTINCT is not in play because slicing happens after sorting.
            let can_topk = limit.is_some() && !distinct;
            let k = match (limit, offset) {
                (Some(limit), Some(offset)) => limit.saturating_add(offset),
                (Some(limit), None) => limit,
                _ => 0,
            };
            // PR-5 / item 8 (F-AUD-6): offer the ORDER BY + k to the
            // row-preserving source below. The R2RML scan uses the primary key
            // to read only the files that can hold the top-k (a superset under
            // ties; this `SortOperator` remains the authority for the exact
            // compound order + LIMIT), and applies its own FLUREE_R2RML_TOPK_ASC
            // gate in `set_topk`. The SQL pushdown lane answers exactly k rows,
            // so it pushes the LIMIT only when it can order on every key.
            if can_topk {
                operator.set_topk(ordering, k);
            }
            let mut sort_op = if can_topk {
                SortOperator::new_topk(operator, ordering.to_vec(), k)
            } else {
                SortOperator::new(operator, ordering.to_vec())
            };
            sort_op = sort_op.with_out_schema(
                variable_deps
                    .as_ref()
                    .map(|d| d.required_sort_vars.as_slice()),
            );
            operator = Box::new(sort_op);
        }

        if distinct {
            // Reaches a source only when nothing but row-preserving operators
            // sit between (a Sort above swallows it).
            let distinct_vars: Vec<VarId> = match select_vars {
                Some(vars) if !vars.is_empty() => vars.to_vec(),
                _ => operator.schema().to_vec(),
            };
            operator.set_distinct(&distinct_vars);
        }

        // PROJECT
        if let Some(vars) = select_vars {
            if !vars.is_empty() {
                operator = Box::new(ProjectOperator::new(operator, vars.to_vec()));
            }
        }

        // DISTINCT (after projection)
        if distinct {
            operator = Box::new(DistinctOperator::new(operator));
        }
    }

    // OFFSET
    if let Some(offset) = offset {
        if offset > 0 {
            operator = Box::new(OffsetOperator::new(operator, offset));
        }
    }

    // LIMIT
    if let Some(limit) = limit {
        operator = Box::new(LimitOperator::new(operator, limit));
    }

    Ok(operator)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ir::triple::{Ref, Term, TriplePattern};
    use crate::ir::Pattern;
    use crate::ir::ReasoningConfig;
    use crate::ir::{Query, QueryOutput};
    use crate::sort::SortSpec;
    use fluree_db_core::Sid;
    use fluree_graph_json_ld::ParsedContext;

    #[tokio::test]
    async fn distinct_counts_remove_only_the_terminal_distinct() {
        use crate::binding::{Batch, Binding};
        use crate::context::ExecutionContext;
        use crate::seed::BatchSeedOperator;
        use crate::var_registry::VarRegistry;
        use fluree_db_core::{FlakeValue, LedgerSnapshot};

        fn distincts(node: &crate::plan_node::PlanNode) -> usize {
            usize::from(node.op == "DistinctOperator")
                + node
                    .children
                    .iter()
                    .map(|c| distincts(&c.node))
                    .sum::<usize>()
        }

        let value = VarId(0);
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let ctx = ExecutionContext::new(&snapshot, &vars);
        for planning in [PlanningContext::current(), PlanningContext::history()] {
            for (functions, removes) in [
                (vec![AggregateFn::CountDistinct(value)], true),
                (vec![AggregateFn::CountDistinctAll(vec![value])], true),
                (vec![AggregateFn::CountAll], false),
                (vec![AggregateFn::Count(value)], false),
                (
                    vec![AggregateFn::CountDistinct(value), AggregateFn::CountAll],
                    false,
                ),
            ] {
                // If removal leaks through LIMIT, [1,1,2] LIMIT 2 collapses
                // to one value. The inner DISTINCT must first produce [1,2].
                for limited in [false, true] {
                    let batch = Batch::new(
                        Arc::from(vec![value].into_boxed_slice()),
                        vec![vec![1, 1, 2]
                            .into_iter()
                            .map(|n| Binding::lit(FlakeValue::Long(n), Sid::xsd_integer()))
                            .collect()],
                    )
                    .unwrap();
                    let mut input: BoxedOperator = Box::new(DistinctOperator::new(Box::new(
                        BatchSeedOperator::from_batch(batch),
                    )));
                    if limited {
                        input = Box::new(DistinctOperator::new(Box::new(LimitOperator::new(
                            input, 2,
                        ))));
                    }
                    let outputs: Vec<VarId> =
                        (1..=functions.len()).map(|i| VarId(i as u16)).collect();
                    let grouping = Grouping::assemble(
                        vec![],
                        functions
                            .iter()
                            .cloned()
                            .zip(&outputs)
                            .map(|(function, &output_var)| AggregateSpec {
                                function,
                                output_var,
                            })
                            .collect(),
                        vec![],
                        None,
                    )
                    .expect("valid grouping");
                    let mut op = apply_solution_modifiers(
                        input,
                        grouping.as_ref(),
                        &[],
                        &[],
                        Some(&outputs),
                        UngroupedProjection::Reject,
                        false,
                        None,
                        None,
                        false,
                        None,
                        &planning,
                    )
                    .unwrap();
                    assert_eq!(
                        distincts(&op.describe()),
                        usize::from(!removes) + usize::from(limited)
                    );
                    op.open(&ctx).await.unwrap();
                    let batch = op.next_batch(&ctx).await.unwrap().unwrap();
                    assert_eq!(batch.len(), 1);
                    for col in 0..outputs.len() {
                        assert_eq!(
                            batch.get_by_col(0, col),
                            &Binding::lit(FlakeValue::Long(2), Sid::xsd_integer()),
                        );
                    }
                    assert!(op.next_batch(&ctx).await.unwrap().is_none());
                    op.close();
                }
            }
        }
    }

    #[tokio::test]
    async fn distinct_count_with_grouped_list_keeps_terminal_distinct() {
        use crate::binding::{Batch, Binding};
        use crate::context::ExecutionContext;
        use crate::seed::BatchSeedOperator;
        use crate::var_registry::VarRegistry;
        use fluree_db_core::{FlakeValue, LedgerSnapshot};

        let value = VarId(0);
        let count = VarId(1);
        let one = Binding::lit(FlakeValue::Long(1), Sid::xsd_integer());
        let two = Binding::lit(FlakeValue::Long(2), Sid::xsd_integer());
        let batch = Batch::new(
            Arc::from(vec![value].into_boxed_slice()),
            vec![vec![one.clone(), one.clone(), two.clone()]],
        )
        .unwrap();
        let input = Box::new(DistinctOperator::new(Box::new(
            BatchSeedOperator::from_batch(batch),
        )));
        let grouping = Grouping::assemble(
            vec![],
            vec![AggregateSpec {
                function: AggregateFn::CountDistinct(value),
                output_var: count,
            }],
            vec![],
            None,
        )
        .expect("valid grouping");
        // The per-group list of `value` is a JSON-LD top-level projection.
        let mut op = apply_solution_modifiers(
            input,
            grouping.as_ref(),
            &[],
            &[],
            Some(&[value, count]),
            UngroupedProjection::PerGroupList,
            false,
            None,
            None,
            false,
            None,
            &PlanningContext::current(),
        )
        .unwrap();
        let plan = serde_json::to_string(&op.describe()).unwrap();
        assert!(
            plan.contains("GroupByOperator") && plan.contains("DistinctOperator"),
            "{plan}"
        );
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let ctx = ExecutionContext::new(&snapshot, &vars);
        op.open(&ctx).await.unwrap();
        let batch = op.next_batch(&ctx).await.unwrap().unwrap();
        assert_eq!(
            batch.get_by_col(0, 0),
            &Binding::Grouped(vec![one, two.clone()])
        );
        assert_eq!(batch.get_by_col(0, 1), &two);
        op.close();
    }

    /// The plan-time check holds without dependency sets (the sub-query
    /// pipeline passes none): HAVING, a grouping bind, ORDER BY and a `Reject`
    /// projection may not read a WHERE variable the grouping does not produce.
    /// A `PerGroupList` projection (JSON-LD top level) may.
    #[test]
    fn solution_modifiers_reject_ungrouped_reads_without_dependency_sets() {
        use crate::binding::{Batch, Binding};
        use crate::seed::BatchSeedOperator;
        use fluree_db_core::FlakeValue;

        let (key, other, n, bound) = (VarId(0), VarId(1), VarId(2), VarId(3));
        let lit = |i| Binding::lit(FlakeValue::Long(i), Sid::xsd_integer());
        let input = || -> BoxedOperator {
            let batch = Batch::new(
                Arc::from(vec![key, other].into_boxed_slice()),
                vec![vec![lit(1), lit(1)], vec![lit(2), lit(3)]],
            )
            .unwrap();
            Box::new(BatchSeedOperator::from_batch(batch))
        };
        let count = || AggregateSpec {
            function: AggregateFn::Count(other),
            output_var: n,
        };
        let plan = |grouping: &Grouping,
                    ordering: &[SortSpec],
                    select: &[VarId],
                    ungrouped: UngroupedProjection| {
            apply_solution_modifiers(
                input(),
                Some(grouping),
                &[],
                ordering,
                Some(select),
                ungrouped,
                false,
                None,
                None,
                false,
                None,
                &PlanningContext::current(),
            )
            .err()
            .map(|e| e.to_string())
        };
        let group = |having: Option<Expression>, binds: Vec<(VarId, Expression)>| {
            Grouping::assemble(vec![key], vec![count()], binds, having)
                .expect("valid grouping")
                .expect("a grouping")
        };

        let having = group(Some(Expression::Var(other)), vec![]);
        let err = plan(&having, &[], &[key, n], UngroupedProjection::Reject);
        assert!(
            err.as_deref()
                .is_some_and(|e| e.contains("HAVING reads variable VarId(1)")),
            "{err:?}"
        );
        let bind = group(None, vec![(bound, Expression::Var(other))]);
        let err = plan(&bind, &[], &[key, bound], UngroupedProjection::Reject);
        assert!(
            err.as_deref().is_some_and(
                |e| e.contains("the SELECT expression for VarId(3) reads variable VarId(1)")
            ),
            "{err:?}"
        );
        let plain = group(None, vec![]);
        let err = plan(
            &plain,
            &[SortSpec::asc(other)],
            &[key, n],
            UngroupedProjection::Reject,
        );
        assert!(
            err.as_deref()
                .is_some_and(|e| e.contains("ORDER BY variable VarId(1)")),
            "{err:?}"
        );
        let err = plan(&plain, &[], &[key, other], UngroupedProjection::Reject);
        assert!(
            err.as_deref()
                .is_some_and(|e| e.contains("projected variable VarId(1)")),
            "{err:?}"
        );
        assert_eq!(
            plan(
                &plain,
                &[],
                &[key, other],
                UngroupedProjection::PerGroupList
            ),
            None
        );
        // Keys, aggregate outputs and bind outputs are what grouping produces.
        let fine = group(
            Some(Expression::Var(n)),
            vec![(bound, Expression::Var(key))],
        );
        assert_eq!(
            plan(
                &fine,
                &[SortSpec::asc(bound)],
                &[key, n, bound],
                UngroupedProjection::Reject
            ),
            None
        );
    }

    /// PR-5: the scan-side top-k directive offered to the child must carry
    /// `k = LIMIT + OFFSET`, not `LIMIT` — the scan has to retain enough rows for
    /// the OFFSET the sort above then skips, or `ORDER BY DESC … LIMIT k OFFSET m`
    /// would silently drop the rows at positions `k+1..=k+m`. This locks the
    /// single-owner `+offset` arithmetic against a future edit that moves or
    /// duplicates it. (A pure `ORDER BY DESC LIMIT` with no residual filter still
    /// pushes topk, so this arithmetic is live even though q046 has offset 0.)
    #[test]
    fn topk_directive_carries_limit_plus_offset() {
        use crate::binding::Batch;
        use crate::context::ExecutionContext;
        use crate::error::Result as QResult;
        use crate::operator::{BoxedOperator, Operator};
        use std::sync::{Arc, Mutex};

        struct RecordingTopkOp {
            schema: Vec<VarId>,
            recorded: Arc<Mutex<Option<(VarId, usize, bool)>>>,
        }
        #[async_trait::async_trait]
        impl Operator for RecordingTopkOp {
            fn schema(&self) -> &[VarId] {
                &self.schema
            }
            async fn open(&mut self, _ctx: &ExecutionContext<'_>) -> QResult<()> {
                Ok(())
            }
            async fn next_batch(&mut self, _ctx: &ExecutionContext<'_>) -> QResult<Option<Batch>> {
                Ok(None)
            }
            fn close(&mut self) {}
            fn set_topk(&mut self, ordering: &[crate::sort::SortSpec], k: usize) {
                let primary = &ordering[0];
                *self.recorded.lock().unwrap() = Some((
                    primary.var,
                    k,
                    matches!(primary.direction, crate::sort::SortDirection::Ascending),
                ));
            }
        }

        let recorded = Arc::new(Mutex::new(None));
        let op: BoxedOperator = Box::new(RecordingTopkOp {
            schema: vec![VarId(0), VarId(1)],
            recorded: Arc::clone(&recorded),
        });
        let planning = crate::temporal_mode::PlanningContext::current();
        // ORDER BY DESC(?1) LIMIT 10 OFFSET 5.
        let _tree = apply_solution_modifiers(
            op,
            None,
            &[],
            &[SortSpec::desc(VarId(1))],
            None,
            UngroupedProjection::Reject,
            false,
            Some(5),
            Some(10),
            false,
            None,
            &planning,
        )
        .expect("apply_solution_modifiers");
        assert_eq!(
            *recorded.lock().unwrap(),
            Some((VarId(1), 15, false)),
            "k must be LIMIT(10) + OFFSET(5) = 15, so the scan retains the offset rows the sort then skips; DESC ⇒ ascending=false"
        );
    }

    /// Item 8 (F-AUD-6): an ASC `ORDER BY … LIMIT` offers a top-k directive too,
    /// carrying `ascending = true` (the scan/provider then gates on the column
    /// being required). Mirrors the DESC test above.
    #[test]
    fn topk_directive_ascending_carries_direction() {
        use crate::binding::Batch;
        use crate::context::ExecutionContext;
        use crate::error::Result as QResult;
        use crate::operator::{BoxedOperator, Operator};
        use std::sync::{Arc, Mutex};

        struct RecordingTopkOp {
            schema: Vec<VarId>,
            recorded: Arc<Mutex<Option<(VarId, usize, bool)>>>,
        }
        #[async_trait::async_trait]
        impl Operator for RecordingTopkOp {
            fn schema(&self) -> &[VarId] {
                &self.schema
            }
            async fn open(&mut self, _ctx: &ExecutionContext<'_>) -> QResult<()> {
                Ok(())
            }
            async fn next_batch(&mut self, _ctx: &ExecutionContext<'_>) -> QResult<Option<Batch>> {
                Ok(None)
            }
            fn close(&mut self) {}
            fn set_topk(&mut self, ordering: &[crate::sort::SortSpec], k: usize) {
                let primary = &ordering[0];
                *self.recorded.lock().unwrap() = Some((
                    primary.var,
                    k,
                    matches!(primary.direction, crate::sort::SortDirection::Ascending),
                ));
            }
        }

        let recorded = Arc::new(Mutex::new(None));
        let op: BoxedOperator = Box::new(RecordingTopkOp {
            schema: vec![VarId(0), VarId(1)],
            recorded: Arc::clone(&recorded),
        });
        let planning = crate::temporal_mode::PlanningContext::current();
        // ORDER BY ASC(?1) LIMIT 10.
        let _tree = apply_solution_modifiers(
            op,
            None,
            &[],
            &[SortSpec::asc(VarId(1))],
            None,
            UngroupedProjection::Reject,
            false,
            None,
            Some(10),
            false,
            None,
            &planning,
        )
        .expect("apply_solution_modifiers");
        assert_eq!(
            *recorded.lock().unwrap(),
            Some((VarId(1), 10, true)),
            "ASC ⇒ ascending=true (switch default-on); provider re-gates on required column"
        );
    }

    fn make_pattern(s_var: VarId, p_name: &str, o_var: VarId) -> TriplePattern {
        TriplePattern::new(
            Ref::Var(s_var),
            Ref::Sid(Sid::new(100, p_name)),
            Term::Var(o_var),
        )
    }

    fn make_simple_query(select: Vec<VarId>, patterns: Vec<Pattern>) -> Query {
        let output = if select.is_empty() {
            QueryOutput::wildcard()
        } else {
            QueryOutput::select_all(select)
        };
        Query {
            context: ParsedContext::default(),
            orig_context: None,
            output,
            patterns,
            reasoning: ReasoningConfig::default(),
            grouping: None,
            ordering: Vec::new(),
            order_binds: Vec::new(),
            limit: None,
            offset: None,
            post_values: None,
            include_system_facts: false,
            union_default_graph: None,
            cypher_vocab: None,
            unmatched_optional: Default::default(),
            rdf_list_view: false,
        }
    }

    // --- CONSTRUCT's and ASK's WHERE-dedup license (#1700 follow-up) ---------

    /// `CONSTRUCT { ?s <flag> "y" } WHERE { … }` with the given template
    /// blank-node vars and slice.
    fn construct_query(
        bnode_vars: HashSet<VarId>,
        limit: Option<usize>,
        offset: Option<usize>,
    ) -> Query {
        use crate::ir::ConstructTemplate;
        let template_tp = TriplePattern::new(
            Ref::Var(VarId(0)),
            Ref::Sid(Sid::new(100, "flag")),
            Term::Var(VarId(1)),
        );
        let mut q = make_simple_query(Vec::new(), Vec::new());
        q.output = QueryOutput::Construct(ConstructTemplate::with_bnode_vars(
            vec![template_tp],
            bnode_vars,
        ));
        q.limit = limit;
        q.offset = offset;
        q
    }

    /// A blank-free, unsliced CONSTRUCT result is an RDF graph whose serializers
    /// canonicalize, so duplicate solutions are unobservable and the WHERE stage
    /// may collapse them. Without this the license reads false for every
    /// CONSTRUCT (`restriction()` is `None` for non-`Select` outputs) and a
    /// fan-out join builds its full cartesian product only to have it
    /// canonicalized back down. To be precise about what that buys: losing this
    /// license makes the #1700 correctness fix ~6.2x more expensive for
    /// blank-free CONSTRUCT (0.1464s on the pre-fix planner → 0.9026s at 120k
    /// pairs, byte-identical output); with it, CONSTRUCT stays flat vs the
    /// pre-fix planner (0.1380s). It recovers cost the fix would otherwise
    /// introduce — it is not a speedup over what shipped before.
    #[test]
    fn construct_licenses_where_dedup_when_blank_free_and_unsliced() {
        assert!(result_is_multiplicity_blind(&construct_query(
            HashSet::new(),
            None,
            None
        )));
    }

    /// A template blank node is minted fresh per *solution*, so distinct
    /// solutions yield distinct triples and collapsing them changes the graph.
    #[test]
    fn construct_declines_where_dedup_with_a_template_blank_node() {
        let bnodes: HashSet<VarId> = [VarId(1)].into_iter().collect();
        assert!(!result_is_multiplicity_blind(&construct_query(
            bnodes, None, None
        )));
    }

    /// `LIMIT`/`OFFSET` slice the solution sequence *before* the template is
    /// instantiated, so collapsing rows first changes which solutions survive
    /// and therefore which triples get built.
    #[test]
    fn construct_declines_where_dedup_when_sliced() {
        assert!(!result_is_multiplicity_blind(&construct_query(
            HashSet::new(),
            Some(10),
            None
        )));
        assert!(!result_is_multiplicity_blind(&construct_query(
            HashSet::new(),
            None,
            Some(10)
        )));
    }

    /// The license never reaches a SELECT: a plain SELECT keeps `is_distinct()`
    /// as its only license, so this cannot leak into the bag-semantics surface
    /// that #1700 was about.
    #[test]
    fn select_never_gets_the_output_form_license() {
        let q = make_simple_query(vec![VarId(0)], Vec::new());
        assert!(!result_is_multiplicity_blind(&q));
    }

    /// An `ASK` query with the given slice. Both real surfaces lower ASK with
    /// `LIMIT 1` and no offset (`lower_ask` in `fluree-db-sparql`; the JSON-LD
    /// parser's `"ask"` branch), so `Some(1)/None` below is the shape the
    /// planner actually sees.
    fn ask_query(limit: Option<usize>, offset: Option<usize>) -> Query {
        let mut q = make_simple_query(Vec::new(), Vec::new());
        q.output = QueryOutput::Ask;
        q.limit = limit;
        q.offset = offset;
        q
    }

    /// ASK is a boolean read off solution-sequence emptiness, so no formatter
    /// can observe row multiplicity and the license holds — including under the
    /// `LIMIT 1` both surfaces always attach, since a limit of any value
    /// preserves emptiness.
    #[test]
    fn ask_licenses_where_dedup_including_under_its_own_limit() {
        assert!(result_is_multiplicity_blind(&ask_query(None, None)));
        assert!(result_is_multiplicity_blind(&ask_query(Some(1), None)));
        assert!(result_is_multiplicity_blind(&ask_query(Some(0), None)));
    }

    /// `OFFSET` counts rows off the front of the sequence, so it is the one
    /// modifier through which an ASK *can* observe multiplicity: `OFFSET 5`
    /// over six duplicate rows is non-empty, its deduped form is empty. No
    /// surface currently lowers an ASK with an offset; the guard is for
    /// programmatically built IR.
    #[test]
    fn ask_declines_where_dedup_with_an_offset() {
        assert!(!result_is_multiplicity_blind(&ask_query(None, Some(5))));
        assert!(!result_is_multiplicity_blind(&ask_query(Some(1), Some(5))));
    }

    /// End-to-end through `build_operator_tree`: an ASK over the #1700 fan-out
    /// star must get the pruned, existence-only plan — the object var stays out
    /// of the WHERE schema. This pins the wiring (`where_dedup_safe` →
    /// `property_join_needed_vars`), not just the predicate above; revert the
    /// `Ask` arm of `result_is_multiplicity_blind` and this fails with the
    /// object var back in the schema.
    #[test]
    fn ask_over_a_fanout_star_plans_the_existence_only_join() {
        let mut q = ask_query(Some(1), None);
        q.patterns = vec![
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
        ];
        let planning = crate::temporal_mode::PlanningContext::current();
        let op = build_operator_tree(&q, None, &planning).expect("plan ASK fan-out star");
        assert_eq!(
            op.schema(),
            &[VarId(0)],
            "ASK licenses WHERE-level dedup, so the fan-out object var must be \
             demoted to an existence-only constraint; schema was {:?}",
            op.schema()
        );
    }

    /// The offset guard, through the same wiring: an offset makes the ASK
    /// multiplicity-observable, so the object var must survive.
    #[test]
    fn ask_with_offset_keeps_the_fanout_object_var() {
        let mut q = ask_query(Some(1), Some(5));
        q.patterns = vec![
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
        ];
        let planning = crate::temporal_mode::PlanningContext::current();
        let op = build_operator_tree(&q, None, &planning).expect("plan ASK with offset");
        assert!(
            op.schema().contains(&VarId(1)),
            "an ASK with an OFFSET can observe row multiplicity, so the object \
             var must stay; schema was {:?}",
            op.schema()
        );
    }

    #[test]
    fn detect_stats_count_by_predicate_declines_expression_order_by() {
        // The count-by-predicate fast path sorts on `query.ordering` directly,
        // so it must decline when `order_binds` are present (the synthetic sort
        // var is only bound by the generic pipeline's order-bind stage).
        let s = VarId(0);
        let p = VarId(1);
        let o = VarId(2);
        let c = VarId(3);
        let order_key = VarId(4);

        let make = |order_binds: Vec<(VarId, Expression)>, ordering: Vec<SortSpec>| Query {
            context: ParsedContext::default(),
            orig_context: None,
            output: QueryOutput::select_all(vec![p, c]),
            patterns: vec![Pattern::Triple(TriplePattern::new(
                Ref::Var(s),
                Ref::Var(p),
                Term::Var(o),
            ))],
            reasoning: ReasoningConfig::default(),
            include_system_facts: false,
            union_default_graph: None,
            cypher_vocab: None,
            unmatched_optional: Default::default(),
            rdf_list_view: false,
            grouping: Grouping::assemble(
                vec![p],
                vec![AggregateSpec {
                    function: AggregateFn::Count(s),
                    output_var: c,
                }],
                vec![],
                None,
            )
            .expect("valid grouping"),
            ordering,
            order_binds,
            limit: None,
            offset: None,
            post_values: None,
        };

        // Bare-variable ORDER BY (no order binds): fast path applies.
        let plain = make(Vec::new(), vec![SortSpec::asc(c)]);
        assert_eq!(detect_stats_count_by_predicate(&plain), Some((p, c, false)));

        // Expression ORDER BY (order binds present): must decline.
        let with_expr = make(
            vec![(order_key, Expression::Const(crate::ir::FlakeValue::Long(0)))],
            vec![SortSpec::asc(order_key)],
        );
        assert!(detect_stats_count_by_predicate(&with_expr).is_none());
    }

    #[test]
    fn test_detect_star_const_numeric_label_order_limit() {
        let s = VarId(0);
        let label = VarId(1);
        let v = VarId(2);

        let p_label = Ref::Sid(Sid::new(100, "label"));
        let p_num = Ref::Sid(Sid::new(100, "num"));
        let p_c1 = Ref::Sid(Sid::new(100, "c1"));
        let p_c2 = Ref::Sid(Sid::new(100, "c2"));

        let patterns = vec![
            Pattern::Triple(TriplePattern::new(
                Ref::Var(s),
                p_label.clone(),
                Term::Var(label),
            )),
            Pattern::Triple(TriplePattern::new(
                Ref::Var(s),
                p_c1.clone(),
                Term::Sid(Sid::new(100, "o1")),
            )),
            Pattern::Triple(TriplePattern::new(
                Ref::Var(s),
                p_c2.clone(),
                Term::Sid(Sid::new(100, "o2")),
            )),
            Pattern::Triple(TriplePattern::new(Ref::Var(s), p_num.clone(), Term::Var(v))),
            Pattern::Filter(crate::ir::Expression::gt(
                crate::ir::Expression::Var(v),
                crate::ir::Expression::Const(crate::ir::FlakeValue::Long(50)),
            )),
        ];

        let query = Query {
            context: ParsedContext::default(),
            orig_context: None,
            output: QueryOutput::select_distinct(vec![s, label]),
            patterns,
            reasoning: ReasoningConfig::default(),
            grouping: None,
            ordering: vec![SortSpec::asc(label)],
            order_binds: Vec::new(),
            limit: Some(10),
            offset: None,
            post_values: None,
            include_system_facts: false,
            union_default_graph: None,
            cypher_vocab: None,
            unmatched_optional: Default::default(),
            rdf_list_view: false,
        };

        let spec =
            detect_star_const_numeric_label_order_limit(&query).expect("should detect shape");
        assert_eq!(spec.subject_var, s);
        assert_eq!(spec.label_var, label);
        assert_eq!(spec.limit, 10);
        assert_eq!(spec.const_constraints.len(), 2);
        assert_eq!(spec.numeric_pred, p_num);
        assert_eq!(spec.label_pred, p_label);

        // `?s <label> ?s` ordered by `?s`: the label var is the subject, so
        // the fused scan would emit it twice and never compare the two.
        let other = VarId(3);
        let mut self_label = query;
        self_label.output = QueryOutput::select_distinct(vec![s, other]);
        self_label.ordering = vec![SortSpec::asc(s)];
        self_label.patterns[0] =
            Pattern::Triple(TriplePattern::new(Ref::Var(s), p_label, Term::Var(s)));
        assert!(detect_star_const_numeric_label_order_limit(&self_label).is_none());
    }

    #[test]
    fn test_build_operator_tree_allows_unbound_select_var() {
        // SPARQL 1.1 §18.5: selecting a variable not bound by the pattern is
        // legal — it is reported unbound, not an error. The tree pads it as an
        // Unbound column rather than failing the schema lookup.
        let query = Query {
            context: ParsedContext::default(),
            orig_context: None,
            output: QueryOutput::select_all(vec![VarId(99)]), // Variable not in pattern
            patterns: vec![Pattern::Triple(make_pattern(VarId(0), "name", VarId(1)))],
            reasoning: ReasoningConfig::default(),
            grouping: None,
            ordering: Vec::new(),
            order_binds: Vec::new(),
            limit: None,
            offset: None,
            post_values: None,
            include_system_facts: false,
            union_default_graph: None,
            cypher_vocab: None,
            unmatched_optional: Default::default(),
            rdf_list_view: false,
        };

        let result = build_operator_tree(
            &query,
            None,
            &crate::temporal_mode::PlanningContext::current(),
        );
        assert!(
            result.is_ok(),
            "selecting an unbound variable should succeed (reported unbound)"
        );
    }

    /// A sort key nothing binds orders nothing: it is dropped, not a plan
    /// error. A key the WHERE binds is kept.
    #[test]
    fn test_build_operator_tree_drops_sort_keys_nothing_binds() {
        let query = Query {
            context: ParsedContext::default(),
            orig_context: None,
            output: QueryOutput::select_all(vec![VarId(0)]),
            patterns: vec![Pattern::Triple(make_pattern(VarId(0), "name", VarId(1)))],
            reasoning: ReasoningConfig::default(),
            grouping: None,
            ordering: vec![SortSpec::asc(VarId(99)), SortSpec::desc(VarId(1))],
            order_binds: Vec::new(),
            limit: None,
            offset: None,
            post_values: None,
            include_system_facts: false,
            union_default_graph: None,
            cypher_vocab: None,
            unmatched_optional: Default::default(),
            rdf_list_view: false,
        };

        let kept = bindable_sort_keys(
            &query.ordering,
            Some(&[VarId(0)]),
            None,
            &[],
            &query.patterns,
            None,
        );
        assert_eq!(
            kept.iter().map(|spec| spec.var).collect::<Vec<_>>(),
            vec![VarId(1)]
        );
        let result = build_operator_tree(
            &query,
            None,
            &crate::temporal_mode::PlanningContext::current(),
        );
        assert!(result.is_ok(), "{:?}", result.err());
    }

    /// A sort key some stage binds, missing from the plan's schema, is a plan
    /// that lost it: still an error, never a silently unsorted answer.
    #[test]
    fn test_apply_solution_modifiers_validates_sort_vars() {
        use crate::binding::{Batch, Binding};
        let batch = Batch::new(
            Arc::from(vec![VarId(0), VarId(1)].into_boxed_slice()),
            vec![vec![Binding::Unbound], vec![Binding::Unbound]],
        )
        .unwrap();
        let input: BoxedOperator = Box::new(crate::seed::BatchSeedOperator::from_batch(batch));
        let result = apply_solution_modifiers(
            input,
            None,
            &[],
            &[SortSpec::asc(VarId(5))],
            None,
            UngroupedProjection::Reject,
            false,
            None,
            None,
            false,
            None,
            &crate::temporal_mode::PlanningContext::current(),
        );
        match result {
            Err(e) => assert!(e.to_string().contains("Sort variable"), "{e}"),
            Ok(_) => panic!("a sort key missing from the plan's schema must fail"),
        }
    }

    #[test]
    fn test_build_operator_tree_empty_patterns() {
        let query = make_simple_query(vec![], vec![]);
        let result = build_operator_tree(
            &query,
            None,
            &crate::temporal_mode::PlanningContext::current(),
        );
        assert!(result.is_ok());

        let op = result.unwrap();
        // Empty patterns should produce EmptyOperator with empty schema
        assert_eq!(op.schema().len(), 0);
    }

    #[test]
    fn test_detect_exists_join_count_distinct_object_accepts_either_pattern_order() {
        let s = VarId(0);
        let exists_o = VarId(1);
        let counted_o = VarId(2);
        let out = VarId(3);
        let exists_pred = Ref::Sid(Sid::new(100, "rdf:type"));
        let count_pred = Ref::Sid(Sid::new(100, "sourceLink"));

        let make_grouping = || {
            Some(Grouping::Implicit {
                aggregation: Aggregation {
                    aggregates: fluree_db_core::NonEmpty::try_from_vec(vec![
                        crate::ir::AggregateSpec {
                            function: crate::ir::AggregateFn::CountDistinct(counted_o),
                            output_var: out,
                        },
                    ])
                    .unwrap(),
                },
                having: None,
                binds: Vec::new(),
            })
        };
        let counted_first = Query {
            context: ParsedContext::default(),
            orig_context: None,
            output: QueryOutput::select_all(vec![out]),
            patterns: vec![
                Pattern::Triple(TriplePattern::new(
                    Ref::Var(s),
                    count_pred.clone(),
                    Term::Var(counted_o),
                )),
                Pattern::Triple(TriplePattern::new(
                    Ref::Var(s),
                    exists_pred.clone(),
                    Term::Var(exists_o),
                )),
            ],
            reasoning: ReasoningConfig::default(),
            grouping: make_grouping(),
            ordering: Vec::new(),
            order_binds: Vec::new(),
            limit: None,
            offset: None,
            post_values: None,
            include_system_facts: false,
            union_default_graph: None,
            cypher_vocab: None,
            unmatched_optional: Default::default(),
            rdf_list_view: false,
        };
        let reversed = Query {
            context: ParsedContext::default(),
            orig_context: None,
            output: QueryOutput::select_all(vec![out]),
            patterns: vec![
                Pattern::Triple(TriplePattern::new(
                    Ref::Var(s),
                    exists_pred.clone(),
                    Term::Var(exists_o),
                )),
                Pattern::Triple(TriplePattern::new(
                    Ref::Var(s),
                    count_pred.clone(),
                    Term::Var(counted_o),
                )),
            ],
            reasoning: ReasoningConfig::default(),
            grouping: make_grouping(),
            ordering: Vec::new(),
            order_binds: Vec::new(),
            limit: None,
            offset: None,
            post_values: None,
            include_system_facts: false,
            union_default_graph: None,
            cypher_vocab: None,
            unmatched_optional: Default::default(),
            rdf_list_view: false,
        };
        assert_eq!(
            detect_exists_join_count_distinct_object(&counted_first),
            Some((count_pred.clone(), exists_pred.clone(), out))
        );
        assert_eq!(
            detect_exists_join_count_distinct_object(&reversed),
            Some((count_pred, exists_pred, out))
        );
    }

    #[test]
    fn test_detect_sum_numeric_compare_as_count() {
        let s = VarId(0);
        let o = VarId(1);
        let synth = VarId(2);
        let out = VarId(3);
        let pred = Ref::Sid(Sid::new(100, "numberOfCreators"));

        // SELECT (SUM(?synth) AS ?out) WHERE { ?s <pred> ?o . BIND(?o > 0 AS ?synth) }
        let make_query = |function: AggregateFn| Query {
            context: ParsedContext::default(),
            orig_context: None,
            output: QueryOutput::select_all(vec![out]),
            patterns: vec![
                Pattern::Triple(TriplePattern::new(Ref::Var(s), pred.clone(), Term::Var(o))),
                Pattern::Bind {
                    var: synth,
                    expr: crate::ir::Expression::gt(
                        crate::ir::Expression::Var(o),
                        crate::ir::Expression::Const(crate::ir::FlakeValue::Long(0)),
                    ),
                },
            ],
            reasoning: ReasoningConfig::default(),
            include_system_facts: false,
            union_default_graph: None,
            cypher_vocab: None,
            unmatched_optional: Default::default(),
            rdf_list_view: false,
            grouping: Some(Grouping::Implicit {
                aggregation: Aggregation {
                    aggregates: fluree_db_core::NonEmpty::try_from_vec(vec![
                        crate::ir::AggregateSpec {
                            function,
                            output_var: out,
                        },
                    ])
                    .unwrap(),
                },
                having: None,
                binds: Vec::new(),
            }),
            ordering: Vec::new(),
            order_binds: Vec::new(),
            limit: None,
            offset: None,
            post_values: None,
        };

        // SUM (List / non-DISTINCT) over the comparison synth var => detected as Gt/threshold 0.
        let q = make_query(AggregateFn::Sum(synth, InputSemantics::List));
        assert_eq!(
            detect_sum_numeric_compare_as_count(&q),
            Some((
                pred.clone(),
                NumericCompareOp::Gt,
                fluree_db_core::FlakeValue::Long(0),
                out
            ))
        );

        // SUM(DISTINCT ...) must be rejected: SUM(DISTINCT bool) is not a row count.
        let q_distinct = make_query(AggregateFn::Sum(synth, InputSemantics::Set));
        assert_eq!(detect_sum_numeric_compare_as_count(&q_distinct), None);

        // A non-SUM aggregate over the same shape must be rejected.
        let q_count = make_query(AggregateFn::Count(synth));
        assert_eq!(detect_sum_numeric_compare_as_count(&q_count), None);
    }

    /// The directory-skipping count spans the whole predicate, so it may only
    /// serve a free, distinct subject variable. A constant subject would turn
    /// "how many of this entity's scores exceed K" into the ledger-wide answer;
    /// a repeated variable drops the pattern's equality join. No integration
    /// fixture discriminates these (the shapes are rare and the blank-node
    /// sibling needs blank nodes in the data), so they are pinned here.
    #[test]
    fn sum_numeric_compare_declines_non_free_subject() {
        let s = VarId(0);
        let o = VarId(1);
        let synth = VarId(2);
        let out = VarId(3);
        let pred = Ref::Sid(Sid::new(100, "score"));

        let make_query = |subject: Ref, object: Term| Query {
            context: ParsedContext::default(),
            orig_context: None,
            output: QueryOutput::select_all(vec![out]),
            patterns: vec![
                Pattern::Triple(TriplePattern::new(subject, pred.clone(), object.clone())),
                Pattern::Bind {
                    var: synth,
                    expr: crate::ir::Expression::gt(
                        crate::ir::Expression::Var(match &object {
                            Term::Var(v) => *v,
                            _ => unreachable!("object is always a var in this test"),
                        }),
                        crate::ir::Expression::Const(crate::ir::FlakeValue::Long(0)),
                    ),
                },
            ],
            reasoning: ReasoningConfig::default(),
            include_system_facts: false,
            union_default_graph: None,
            cypher_vocab: None,
            unmatched_optional: Default::default(),
            rdf_list_view: false,
            grouping: Some(Grouping::Implicit {
                aggregation: Aggregation {
                    aggregates: fluree_db_core::NonEmpty::try_from_vec(vec![
                        crate::ir::AggregateSpec {
                            function: AggregateFn::Sum(synth, InputSemantics::List),
                            output_var: out,
                        },
                    ])
                    .unwrap(),
                },
                having: None,
                binds: Vec::new(),
            }),
            ordering: Vec::new(),
            order_binds: Vec::new(),
            limit: None,
            offset: None,
            post_values: None,
        };

        // Baseline: a free subject var still takes the fast path.
        let free = make_query(Ref::Var(s), Term::Var(o));
        assert!(detect_sum_numeric_compare_as_count(&free).is_some());

        let const_subject = make_query(Ref::Sid(Sid::new(100, "n1")), Term::Var(o));
        assert_eq!(detect_sum_numeric_compare_as_count(&const_subject), None);

        let self_loop = make_query(Ref::Var(o), Term::Var(o));
        assert_eq!(detect_sum_numeric_compare_as_count(&self_loop), None);
    }

    /// `COUNT(?x) WHERE { ?x ?p ?x FILTER(isBlank(?x)) }` counts self-loops on
    /// blank-node subjects, not every triple with a blank-node subject.
    #[test]
    fn count_blank_node_subjects_declines_repeated_variable() {
        let s = VarId(0);
        let p = VarId(1);
        let o = VarId(2);
        let out = VarId(3);

        let make_query = |subject: VarId, object: VarId| Query {
            context: ParsedContext::default(),
            orig_context: None,
            output: QueryOutput::select_all(vec![out]),
            patterns: vec![
                Pattern::Triple(TriplePattern::new(
                    Ref::Var(subject),
                    Ref::Var(p),
                    Term::Var(object),
                )),
                Pattern::Filter(crate::ir::Expression::Call {
                    func: crate::ir::Function::IsBlank,
                    args: vec![crate::ir::Expression::Var(subject)],
                }),
            ],
            reasoning: ReasoningConfig::default(),
            include_system_facts: false,
            union_default_graph: None,
            cypher_vocab: None,
            unmatched_optional: Default::default(),
            rdf_list_view: false,
            grouping: Some(Grouping::Implicit {
                aggregation: Aggregation {
                    aggregates: fluree_db_core::NonEmpty::try_from_vec(vec![
                        crate::ir::AggregateSpec {
                            function: AggregateFn::Count(subject),
                            output_var: out,
                        },
                    ])
                    .unwrap(),
                },
                having: None,
                binds: Vec::new(),
            }),
            ordering: Vec::new(),
            order_binds: Vec::new(),
            limit: None,
            offset: None,
            post_values: None,
        };

        assert_eq!(
            detect_count_blank_node_subjects(&make_query(s, o)),
            Some(out)
        );
        assert_eq!(detect_count_blank_node_subjects(&make_query(s, s)), None);
    }

    #[test]
    fn test_detect_post_order_desc_limit() {
        let s = VarId(0);
        let o = VarId(1);
        let date_pred = Ref::Sid(Sid::new(100, "dateModified"));
        let rdf_type = Ref::Iri(std::sync::Arc::from(fluree_vocab::rdf::TYPE));
        let class = Term::Sid(Sid::new(13, "Conversation"));

        let anchor = Pattern::Triple(TriplePattern::new(Ref::Var(s), date_pred, Term::Var(o)));
        let type_tp = Pattern::Triple(TriplePattern::new(Ref::Var(s), rdf_type, class));

        let mk = |patterns: Vec<Pattern>,
                  output: QueryOutput,
                  ordering: Vec<SortSpec>,
                  limit: Option<usize>,
                  offset: Option<usize>| Query {
            context: ParsedContext::default(),
            orig_context: None,
            output,
            patterns,
            reasoning: ReasoningConfig::default(),
            include_system_facts: false,
            union_default_graph: None,
            cypher_vocab: None,
            unmatched_optional: Default::default(),
            rdf_list_view: false,
            grouping: None,
            ordering,
            order_binds: Vec::new(),
            limit,
            offset,
            post_values: None,
        };

        // Positive: `?s a <Class> ; <p> ?o` ORDER BY DESC(?o) LIMIT 5, SELECT ?s ?o.
        let q = mk(
            vec![type_tp.clone(), anchor.clone()],
            QueryOutput::select_all(vec![s, o]),
            vec![SortSpec::desc(o)],
            Some(5),
            None,
        );
        let spec = detect_post_order_desc_limit(&q, None).expect("class + anchor should detect");
        assert_eq!(spec.subject_var, s);
        assert_eq!(spec.object_var, o);
        assert!(spec.class_term.is_some());
        assert_eq!(spec.limit, 5);
        assert_eq!(spec.offset, 0);
        assert!(!spec.distinct);
        assert_eq!(spec.projected, vec![s, o]);

        // Positive: single anchor (no class), with OFFSET.
        let q = mk(
            vec![anchor.clone()],
            QueryOutput::select_all(vec![s, o]),
            vec![SortSpec::desc(o)],
            Some(3),
            Some(2),
        );
        let spec = detect_post_order_desc_limit(&q, None).expect("single triple should detect");
        assert!(spec.class_term.is_none());
        assert_eq!(spec.offset, 2);

        // Positive: DISTINCT with the order var projected.
        let q = mk(
            vec![anchor.clone()],
            QueryOutput::select_distinct(vec![s, o]),
            vec![SortSpec::desc(o)],
            Some(5),
            None,
        );
        assert!(
            detect_post_order_desc_limit(&q, None).is_some_and(|sp| sp.distinct),
            "DISTINCT with ?o projected should detect"
        );

        // Negative cases.
        let asc = mk(
            vec![anchor.clone()],
            QueryOutput::select_all(vec![s, o]),
            vec![SortSpec::asc(o)],
            Some(5),
            None,
        );
        assert!(
            detect_post_order_desc_limit(&asc, None).is_none(),
            "ASC must not match"
        );

        let no_limit = mk(
            vec![anchor.clone()],
            QueryOutput::select_all(vec![s, o]),
            vec![SortSpec::desc(o)],
            None,
            None,
        );
        assert!(
            detect_post_order_desc_limit(&no_limit, None).is_none(),
            "missing LIMIT must not match"
        );

        let order_by_subject = mk(
            vec![anchor.clone()],
            QueryOutput::select_all(vec![s, o]),
            vec![SortSpec::desc(s)],
            Some(5),
            None,
        );
        assert!(
            detect_post_order_desc_limit(&order_by_subject, None).is_none(),
            "ordering by a non-object var must not match"
        );

        let with_filter = mk(
            vec![
                anchor.clone(),
                Pattern::Filter(crate::ir::Expression::Var(o)),
            ],
            QueryOutput::select_all(vec![s, o]),
            vec![SortSpec::desc(o)],
            Some(5),
            None,
        );
        assert!(
            detect_post_order_desc_limit(&with_filter, None).is_none(),
            "a FILTER pattern must not match in v1"
        );

        let distinct_no_o = mk(
            vec![anchor],
            QueryOutput::select_distinct(vec![s]),
            vec![SortSpec::desc(o)],
            Some(5),
            None,
        );
        assert!(
            detect_post_order_desc_limit(&distinct_no_o, None).is_none(),
            "DISTINCT without ?o projected must not match"
        );
    }

    #[test]
    fn test_post_order_class_profitability_gate() {
        let pred = Ref::Sid(Sid::new(100, "dateModified"));
        let class_sid = Sid::new(13, "Conversation");
        let class = Term::Sid(class_sid.clone());

        let mk = |ndv_subjects: u64, class_count: u64| {
            let mut s = fluree_db_core::StatsView::default();
            s.properties.insert(
                Sid::new(100, "dateModified"),
                fluree_db_core::PropertyStatData {
                    count: ndv_subjects,
                    ndv_values: ndv_subjects,
                    ndv_subjects,
                },
            );
            s.classes.insert(class_sid.clone(), class_count);
            s
        };

        // Common class (most dated subjects are Conversations) → tail scan wins.
        let common = mk(1_000, 950);
        assert!(post_order_class_is_profitable(&common, &pred, &class, 5));

        // Selective class (5 Conversations among 1M dated subjects) → the tail
        // scan would walk ~1M rows to find 5; the generic class anchor is cheaper.
        let selective = mk(1_000_000, 5);
        assert!(!post_order_class_is_profitable(
            &selective, &pred, &class, 5
        ));

        // No recorded members → never fills `need`.
        let empty = mk(1_000, 0);
        assert!(!post_order_class_is_profitable(&empty, &pred, &class, 5));

        // Missing stats → run it (the operator's runtime scan budget is the guard).
        let none = fluree_db_core::StatsView::default();
        assert!(post_order_class_is_profitable(&none, &pred, &class, 5));
    }
}
