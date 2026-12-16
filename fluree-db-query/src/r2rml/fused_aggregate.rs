//! Fused R2RML analytical-aggregate operator.
//!
//! When a query is a single R2RML graph-source scan feeding a simple aggregate
//! (no joins), the normal pipeline materializes an RDF `Binding` for every table
//! row — subject IRI strings, per-row vectors, value clones — only for a
//! group-aggregate to fold them away. For analytical shapes that is pure
//! allocation churn. This operator folds the aggregates **directly from the
//! typed `ColumnBatch` values**, never building a subject IRI or a per-row
//! `Binding`, and materializes only the final result row.
//!
//! # Scope
//!
//! `COUNT` / `SUM` / `AVG` (multiset only — DISTINCT falls back) over one
//! TriplesMap, optionally with GROUP BY keys, a FILTER, and exact decimal
//! arithmetic in the aggregate (`SUM(?a * (1 - ?b))`). Joins, DISTINCT
//! aggregates, and all-integer expression results fall back.
//!
//! # Soundness
//!
//! Detection is a cheap structural check on the IR. The R2RML rewrite needs the
//! ledger snapshot, so it (and column resolution) is deferred to `open`: the
//! inner triples are rewritten to a `Pattern::R2rml`, and each aggregate variable
//! is resolved to a single scalar table column. If anything fails — the graph is
//! not R2RML, the triples don't collapse to one scan, a predicate is a join or
//! multi-valued — the operator falls back to the exact normal pipeline, so
//! general graph-source semantics are unchanged.

use rustc_hash::FxHasher;
use std::hash::{BuildHasher, Hash, Hasher};

use crate::aggregate::NumericAcc;
use crate::binding::{Batch, Binding, BindingRow};
use crate::context::{ExecutionContext, ScopePolicy};
use crate::error::{QueryError, Result};
use crate::eval::PreparedBoolExpression;
use crate::fast_path_outcome::{stamp_fast_path, FastPathFallback, FastPathOutcome};
use crate::ir::grouping::{AggregateFn, Grouping, InputSemantics};
use crate::ir::{Expression, Function, GraphName, Pattern, Query, R2rmlPattern};
use crate::operator::{BoxedOperator, Operator, OperatorState};
use crate::r2rml::operator::{
    decimal_canonical_of, object_column_is_numeric, rdf_term_eq_object_constant_cached,
    scan_for_lookup, LiteralEncoder,
};
#[cfg(test)]
use crate::r2rml::rewrite_patterns_for_r2rml;
use crate::r2rml::ObjectConstant;
use crate::var_registry::VarId;
use async_trait::async_trait;
use bigdecimal::num_bigint::BigInt;
use bigdecimal::{BigDecimal, ToPrimitive};
use fluree_db_core::{FlakeValue, Sid};
use fluree_db_r2rml::mapping::{
    extract_template_columns, CompiledR2rmlMapping, ObjectMap, PredicateObjectMap, RefObjectMap,
    TermType, TriplesMap,
};
use fluree_db_r2rml::materialize::{
    canonical_join, fill_join_key_from_batch, get_join_key_from_batch, lexical_column,
    materialize_object_from_batch, materialize_subject_from_batch, RdfTerm,
};
use fluree_db_tabular::{Column, ColumnBatch};
use futures::StreamExt;
use std::sync::Arc;

/// Result numeric kind for a SUM/AVG fold, from the object map's declared
/// datatype (the binding path types the result by datatype, not by the parquet
/// physical type).
#[derive(Clone, Copy, PartialEq, Eq)]
enum NumKind {
    Decimal,
    Integer,
    /// `xsd:int`: an integer where the cell fits 32 bits. A cell past them is
    /// no number as that term, and the fold leaves its row to the generic
    /// pipeline.
    Int,
    Double,
    /// `xsd:float`: summed as doubles, each the double a float is held as.
    Float,
}

impl NumKind {
    fn is_floating(self) -> bool {
        matches!(self, NumKind::Double | NumKind::Float)
    }
}

/// Classify an object map's declared datatype IRI into a fold kind, or `None`
/// (not a foldable numeric → fall back).
fn numeric_kind(datatype: Option<&str>) -> Option<NumKind> {
    use fluree_vocab::xsd;
    let dt = datatype?;
    if dt == xsd::DECIMAL {
        Some(NumKind::Decimal)
    } else if dt == xsd::INTEGER || dt == xsd::LONG {
        Some(NumKind::Integer)
    } else if dt == xsd::INT {
        Some(NumKind::Int)
    } else if dt == xsd::DOUBLE {
        Some(NumKind::Double)
    } else if dt == xsd::FLOAT {
        Some(NumKind::Float)
    } else {
        None
    }
}

/// Whether a declared object-map datatype is admissible for a fused MIN/MAX fold:
/// a numeric (`xsd:integer`/`long`/`int`/`decimal`/`double`/`float`) or temporal
/// (`xsd:date`/`dateTime`) type. Everything else — string, boolean, IRI-/langtag-
/// typed, or an **un-annotated** column (which the R2RML natural mapping treats as
/// `xsd:string`, so its MIN/MAX would be lexical) — declines, keeping the generic
/// pipeline's collation/term-type semantics. Fold parity itself comes from
/// materializing the same term + `compare_bindings`; this gate only scopes the
/// mechanism to the types the audit item covers (F-AUD-8).
fn minmax_admissible_datatype(datatype: Option<&str>) -> bool {
    use fluree_vocab::xsd;
    matches!(
        datatype,
        Some(dt) if dt == xsd::INTEGER
            || dt == xsd::LONG
            || dt == xsd::INT
            || dt == xsd::DECIMAL
            || dt == xsd::DOUBLE
            || dt == xsd::FLOAT
            || dt == xsd::DATE
            || dt == xsd::DATE_TIME
    )
}

/// Whether a MIN/MAX fold should replace its running extreme with a candidate
/// whose `compare_bindings(candidate, current)` is `ord`. This mirrors the
/// generic `agg_min`/`agg_max` (`min_by`/`max_by`) tie-breaking EXACTLY:
/// - MIN keeps the FIRST minimum (`min_by` returns the first of equal-minimums),
///   so it replaces only on a strictly-less candidate;
/// - MAX keeps the LAST maximum (`max_by` returns the last of equal-maximums),
///   so it replaces on greater-OR-EQUAL — the later of two equal elements wins.
///
/// The `Equal` case is load-bearing: two values that compare equal can still
/// RENDER differently (double `+0.0` vs `-0.0` → "0" vs "-0"; or a decimal at two
/// scales — `1.50` vs `1.5`), so picking the wrong one breaks byte-parity with the
/// materialized aggregate even though the values are "equal". Candidates are
/// materialized before the compare, so replacing on `Equal` costs no extra work.
fn minmax_should_replace(is_max: bool, ord: std::cmp::Ordering) -> bool {
    if is_max {
        ord != std::cmp::Ordering::Less
    } else {
        ord == std::cmp::Ordering::Less
    }
}

/// Whether a resolved fused plan may take its answer from the provider's row
/// count: exactly one `CountRows` fold, no GROUP BY, and every row condition
/// (constant-object constraints and FILTER) restated as an equality on a cell
/// (`counted_where`; empty for a bare COUNT). A record count sees neither
/// per-group partitions nor a per-row match it was not given, so anything
/// else falls through to the scan-fold, which applies them: a count that
/// carries a condition the provider was not told is the over-count this
/// predicate exists to rule out.
fn count_shortcut_eligible(
    counted_where: Option<&[crate::r2rml::ScanFilter]>,
    group_cols: &[GroupCol],
    folds: &[Fold],
) -> bool {
    counted_where.is_some() && group_cols.is_empty() && matches!(folds, [Fold::CountRows])
}

/// How a row condition compares a term with its value.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Equality {
    /// A FILTER's `=`: the term is a value of the literal's own type, and
    /// equal to it.
    OfValues,
    /// A constant object: the term's text reads as the value, whatever its
    /// type (`rdf_term_eq_object_constant_cached`).
    OfText,
}

/// What a term of `om` equal to `value` says of the cell it is read from, as
/// the filter a provider counts by: the cell, where it is of the value's own
/// kind, equals it. `None` for a map or a value an equality says anything
/// else of.
///
/// A cell's text is its value under any of these datatypes, so a constant
/// object matches it by that text. A FILTER compares the term: with no
/// `rr:datatype` that is a string whatever the cell is, which equals a string
/// and no number or date; and an integer is a number only as a type wide
/// enough to hold it. A cell of another kind is the provider's to decline.
fn equal_cell(
    om: &ObjectMap,
    value: &crate::r2rml::ScanValue,
    equality: Equality,
) -> Option<crate::r2rml::ScanFilter> {
    use crate::r2rml::ScanValue;
    use fluree_vocab::xsd;
    let ObjectMap::Column {
        column,
        datatype,
        language: None,
        term_type: TermType::Literal,
    } = om
    else {
        return None;
    };
    let by_text = equality == Equality::OfText;
    let equal_as_held = match (value, datatype.as_deref()) {
        (ScanValue::Str(_), None | Some(xsd::STRING)) => true,
        (ScanValue::Int(_) | ScanValue::Date(_), None) => by_text,
        (ScanValue::Int(n), Some(datatype)) => match datatype {
            xsd::INTEGER | xsd::LONG => true,
            xsd::INT => by_text || i32::try_from(*n).is_ok(),
            xsd::SHORT => by_text || i16::try_from(*n).is_ok(),
            xsd::BYTE => by_text || i8::try_from(*n).is_ok(),
            _ => false,
        },
        (ScanValue::Date(_), Some(xsd::DATE)) => true,
        _ => false,
    };
    equal_as_held.then(|| crate::r2rml::ScanFilter {
        column: column.clone(),
        op: crate::r2rml::ScanCmpOp::Eq,
        value: value.clone(),
        datatype: None,
    })
}

/// How to read a numeric column value as an exact decimal during native
/// expression evaluation.
#[derive(Clone, Copy)]
enum DecKind {
    Decimal,
    Integer,
    /// `xsd:int`; see [`NumKind::Int`].
    Int,
}

/// An exact fixed-point decimal `val * 10^-scale`, mirroring BigDecimal's
/// (unscaled, scale) form so native `+`/`-`/`*` reproduce the engine's exact
/// (no-rounding) decimal arithmetic. `i128` carries ~38 digits — ample for
/// analytical decimal aggregates; an intermediate beyond that yields `None`, and
/// the caller escalates to the exact BigDecimal pipeline rather than wrap around
/// or drop the row.
#[derive(Clone, Copy)]
struct Dec {
    val: i128,
    scale: i64,
}

impl Dec {
    fn mul(self, o: Dec) -> Option<Dec> {
        Some(Dec {
            val: self.val.checked_mul(o.val)?,
            scale: self.scale + o.scale,
        })
    }

    /// Add (or subtract) after aligning to the larger scale, exactly as
    /// BigDecimal does.
    fn add_sub(self, o: Dec, sub: bool) -> Option<Dec> {
        let scale = self.scale.max(o.scale);
        let a = self.val.checked_mul(pow10(scale - self.scale)?)?;
        let b = o.val.checked_mul(pow10(scale - o.scale)?)?;
        let val = if sub {
            a.checked_sub(b)?
        } else {
            a.checked_add(b)?
        };
        Some(Dec { val, scale })
    }
}

fn pow10(n: i64) -> Option<i128> {
    10i128.checked_pow(u32::try_from(n).ok()?)
}

/// Convert a numeric constant to an exact decimal (integers / i128-fitting
/// decimals only).
fn const_to_dec(fv: &FlakeValue) -> Option<Dec> {
    match fv {
        FlakeValue::Long(n) => Some(Dec {
            val: *n as i128,
            scale: 0,
        }),
        FlakeValue::Decimal(bd) => {
            let (bigint, exp) = bd.as_bigint_and_exponent();
            Some(Dec {
                val: bigint.to_i128()?,
                scale: exp,
            })
        }
        _ => None,
    }
}

/// Whether an expression is a native-foldable decimal arithmetic tree
/// (`Var` / numeric `Const` / `+` `-` `*` `negate`). Division is excluded — it
/// rounds, so it stays on the engine path.
fn expr_native_foldable(expr: &Expression) -> bool {
    match expr {
        Expression::Var(_) => true,
        Expression::Const(fv) => const_to_dec(fv).is_some(),
        Expression::Call { func, args } => {
            matches!(
                func,
                Function::Add | Function::Sub | Function::Mul | Function::Negate
            ) && args.iter().all(expr_native_foldable)
        }
        _ => false,
    }
}

/// True if the foldable expression contains a decimal constant, so its result is
/// `xsd:decimal` even when every referenced column is integer.
fn expr_has_decimal_const(expr: &Expression) -> bool {
    match expr {
        Expression::Const(fv) => matches!(fv, FlakeValue::Decimal(_)),
        Expression::Call { args, .. } => args.iter().any(expr_has_decimal_const),
        _ => false,
    }
}

/// Outcome of evaluating a fused decimal expression for one row. A null operand
/// and an i128 overflow are kept distinct: the former is a legitimate row drop
/// (matching SUM/AVG null handling), the latter must escalate to the exact
/// BigDecimal pipeline rather than silently omit the row.
enum DecEval {
    /// Exact value to fold in.
    Val(Dec),
    /// A referenced operand was null/absent — the row contributes nothing.
    Null,
    /// An i128 intermediate overflowed — the caller must fall back to the exact
    /// pipeline so the row is computed, not dropped.
    Overflow,
}

/// Combine two operand evaluations through an exact decimal op. Overflow takes
/// precedence (always safe — the exact pipeline recomputes the row and still
/// drops it if a null was also present), then null (drop), then the op itself,
/// whose own i128 overflow escalates.
fn combine_dec(a: DecEval, b: DecEval, op: impl FnOnce(Dec, Dec) -> Option<Dec>) -> DecEval {
    match (a, b) {
        (DecEval::Overflow, _) | (_, DecEval::Overflow) => DecEval::Overflow,
        (DecEval::Null, _) | (_, DecEval::Null) => DecEval::Null,
        (DecEval::Val(x), DecEval::Val(y)) => match op(x, y) {
            Some(d) => DecEval::Val(d),
            None => DecEval::Overflow,
        },
    }
}

/// Evaluate a native decimal arithmetic expression for one row. `vars` gives the
/// already-read value of each referenced variable (`None` = null → [`DecEval::Null`]).
fn eval_dec(expr: &Expression, vars: &[(VarId, Option<Dec>)]) -> DecEval {
    match expr {
        Expression::Var(v) => match vars.iter().find(|(x, _)| x == v) {
            Some((_, Some(d))) => DecEval::Val(*d),
            _ => DecEval::Null,
        },
        // Detection (`expr_native_foldable`) rejects constants that don't fit
        // i128, so a `None` here is unexpected — fall back rather than drop.
        Expression::Const(fv) => match const_to_dec(fv) {
            Some(d) => DecEval::Val(d),
            None => DecEval::Overflow,
        },
        Expression::Call { func, args } => match (func, args.as_slice()) {
            (Function::Add, [a, b]) => combine_dec(eval_dec(a, vars), eval_dec(b, vars), |x, y| {
                x.add_sub(y, false)
            }),
            (Function::Sub, [a, b]) => combine_dec(eval_dec(a, vars), eval_dec(b, vars), |x, y| {
                x.add_sub(y, true)
            }),
            (Function::Mul, [a, b]) => combine_dec(eval_dec(a, vars), eval_dec(b, vars), Dec::mul),
            (Function::Negate, [a]) => match eval_dec(a, vars) {
                DecEval::Val(d) => match d.val.checked_neg() {
                    Some(val) => DecEval::Val(Dec {
                        val,
                        scale: d.scale,
                    }),
                    None => DecEval::Overflow,
                },
                other => other,
            },
            // Unsupported call shape (detection rejects these) — fall back.
            _ => DecEval::Overflow,
        },
        _ => DecEval::Overflow,
    }
}

/// Whether the cell is an integer past what `kind`'s datatype holds: no
/// number as its term, so no operand the fold can read.
fn past_width(col: Option<&Column>, kind: DecKind, row: usize) -> bool {
    let (DecKind::Int, Some(Column::Int64(values))) = (kind, col) else {
        return false;
    };
    matches!(values.get(row), Some(Some(v)) if i32::try_from(*v).is_err())
}

/// Read a numeric column's value at a row as an exact decimal.
fn read_dec(col: Option<&Column>, kind: DecKind, row: usize) -> Option<Dec> {
    let col = col?;
    match (kind, col) {
        (DecKind::Decimal, Column::Decimal { values, scale, .. }) => {
            values.get(row).copied().flatten().map(|v| Dec {
                val: v,
                scale: *scale as i64,
            })
        }
        (_, Column::Int64(values)) => values.get(row).copied().flatten().map(|v| Dec {
            val: v as i128,
            scale: 0,
        }),
        (_, Column::Int32(values) | Column::Date(values)) => {
            values.get(row).copied().flatten().map(|v| Dec {
                val: v as i128,
                scale: 0,
            })
        }
        _ => None,
    }
}

/// A detected fused-aggregate plan: the enclosing graph IRI, the inner triple
/// patterns (rewritten to R2RML at `open`), the GROUP BY variables, and the
/// per-output aggregate functions.
pub struct FusedAggregatePlan {
    graph_iri: Arc<str>,
    /// The triple patterns (rewritten to R2RML at open); the FILTER, if any, is
    /// held separately and applied per row during the fold.
    inner_patterns: Vec<Pattern>,
    filter: Option<Expression>,
    /// Synthetic aggregate-input variables defined by top-level BINDs (the
    /// desugared `SUM(expr)` / `AVG(expr)` arguments), folded natively per row.
    agg_binds: Vec<(VarId, Expression)>,
    group_by: Vec<VarId>,
    aggregates: Vec<(VarId, AggregateFn)>,
}

/// PR-6 join sub-switch. `FLUREE_FUSED_R2RML_AGG_JOIN` (the standard R2RML switch
/// spelling via [`super::env_switch_enabled`] — `0`/`false`/`off`/`no` disable
/// it) forces the fact⋈dim fused path off; a multi-pattern (join) shape then
/// falls back to the generic pipeline, while the proven single-table fused path
/// is untouched. On by default. The master switch `FLUREE_FUSED_R2RML_AGG` still
/// gates the whole fused path above this.
fn fused_r2rml_agg_join_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| super::env_switch_enabled("FLUREE_FUSED_R2RML_AGG_JOIN"))
}

/// Master fused-aggregate kill switch (the whole R2RML fold path). Standard
/// R2RML switch spelling via [`super::env_switch_enabled`] — `0`/`false`/`off`/
/// `no` disable it (this replaces the old bespoke `"0"|"false"` check, aligning
/// it with the rest of the switch family). On by default.
fn fused_r2rml_agg_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| super::env_switch_enabled("FLUREE_FUSED_R2RML_AGG"))
}

/// The routing stamp the fused operator records at open: `Proceed` when it
/// folds from column batches, `Fallback(GateDeclined)` when its open-time
/// gates send the query to the fallback pipeline.
pub const FUSED_R2RML_AGGREGATE_SITE: &str = "fused_r2rml_aggregate";

/// Routing stamp for a fused fold over a map whose rows can repeat a solution:
/// `proceed` when the fold runs and folds each solution once.
pub const FUSED_R2RML_AGGREGATE_DEDUPE_SITE: &str = "fused_r2rml_aggregate_dedupe";

/// Detect the fused shape: a single `GRAPH { triples }` block feeding an
/// aggregation (implicit, or GROUP BY) of only `COUNT` / `SUM` / `AVG`, with no
/// HAVING, post-binds, FILTER, ordering, or slicing. Whether the graph is
/// actually R2RML (and whether the triples collapse to one scan, and the vars
/// map to columns) is checked at `open`.
pub fn detect_fused_r2rml_aggregate(query: &Query) -> Option<FusedAggregatePlan> {
    // Kill switch (A/B and incident response): force the normal pipeline.
    if !fused_r2rml_agg_enabled() {
        return None;
    }
    // ORDER BY / LIMIT / OFFSET are applied by wrapping the fused operator in the
    // engine's own sort/offset/limit operators (see the operator-tree hook), so
    // they're allowed here. Expression ORDER BY (a synthetic sort var) is not.
    if !query.order_binds.is_empty() {
        return None;
    }

    // Implicit aggregation, or GROUP BY with aggregates. No HAVING, no
    // post-aggregate binds.
    let (group_by, aggregation): (Vec<VarId>, _) = match query.grouping.as_ref()? {
        Grouping::Implicit { aggregation, .. } => (Vec::new(), aggregation),
        Grouping::Explicit {
            group_by,
            aggregation: Some(aggregation),
            ..
        } => (group_by.iter().copied().collect(), aggregation),
        // GROUP BY with no aggregates (DISTINCT-style) is not a fold here.
        Grouping::Explicit { .. } => return None,
    };
    // PR-6: a HAVING is now allowed — it is applied by a wrapping `HavingOperator`
    // (the operator-tree fused hook), SPARQL-ordered after the fold. The output
    // projection check below still rejects any HAVING that lifts an aggregate not
    // present in the SELECT projection (that query stays on the generic path — the
    // conservative admission line). Post-aggregate BINDs are not foldable.
    if query.grouping.as_ref()?.binds().next().is_some() {
        return None;
    }

    // `GRAPH <iri> { triples... [FILTER] }` optionally followed by top-level
    // `BIND`s (the desugared aggregate-input expressions, e.g. SUM(?a*?b)).
    let (graph_pat, rest) = query.patterns.split_first()?;
    let (graph_iri, graph_inner) = match graph_pat {
        Pattern::Graph {
            name: GraphName::Iri(iri),
            patterns,
        } => (Arc::clone(iri), patterns),
        _ => return None,
    };
    let mut inner = Vec::with_capacity(graph_inner.len());
    let mut filter: Option<Expression> = None;
    for p in graph_inner {
        match p {
            Pattern::Triple(_) => inner.push(p.clone()),
            // The fold evaluates its filter per row with nothing to resolve an
            // embedded `EXISTS` against.
            Pattern::Filter(e) if filter.is_none() && !crate::filter::contains_exists(e) => {
                filter = Some(e.clone());
            }
            _ => return None,
        }
    }
    if inner.is_empty() {
        return None;
    }
    let mut agg_binds: Vec<(VarId, Expression)> = Vec::new();
    for p in rest {
        match p {
            Pattern::Bind { var, expr } => agg_binds.push((*var, expr.clone())),
            _ => return None,
        }
    }

    // Every aggregate must be a column fold this operator supports.
    let mut aggregates = Vec::with_capacity(aggregation.aggregates.len());
    for spec in aggregation.aggregates.iter() {
        // Only multiset (non-DISTINCT) COUNT/SUM/AVG and MIN/MAX fold from columns;
        // the fused path has no dedup, so DISTINCT (Set) must fall back to the
        // normal pipeline. `CountDistinct` is already a separate, unmatched variant.
        // MIN/MAX carry no DISTINCT flag (dedup is a no-op for them). Whether a
        // MIN/MAX aggregate variable actually resolves to a foldable numeric/temporal
        // column is decided at `open` (`resolve_agg_folds`), which declines string /
        // language- / IRI-typed / un-annotated columns.
        let foldable = match &spec.function {
            AggregateFn::CountAll | AggregateFn::Count(_) => true,
            AggregateFn::Sum(_, sem) | AggregateFn::Avg(_, sem) => {
                matches!(sem, InputSemantics::List)
            }
            AggregateFn::Min(_) | AggregateFn::Max(_) => true,
            _ => false,
        };
        if !foldable {
            return None;
        }
        aggregates.push((spec.output_var, spec.function.clone()));
    }

    // Output variables = GROUP BY keys + aggregate outputs.
    let mut outs: std::collections::HashSet<VarId> = aggregates.iter().map(|(v, _)| *v).collect();
    outs.extend(group_by.iter().copied());

    // The projection must be exactly those, so the fused output rows are the
    // final result; and any ORDER BY must sort by them (the wrapping
    // SortOperator only sees the fused output schema).
    if let Some(projected) = query.output.projected_vars() {
        if projected.len() != outs.len() || projected.iter().any(|v| !outs.contains(v)) {
            return None;
        }
    }
    if query.ordering.iter().any(|s| !outs.contains(&s.var)) {
        return None;
    }

    Some(FusedAggregatePlan {
        graph_iri,
        inner_patterns: inner,
        filter,
        agg_binds,
        group_by,
        aggregates,
    })
}

/// How one output aggregate folds over the scanned column batches.
enum Fold {
    /// `COUNT(*)` — count rows.
    CountRows,
    /// `COUNT(?col)` — count non-null values of this table column.
    CountColumn(String),
    /// `SUM(?col)` / `AVG(?col)` — reduce the numeric column natively (result
    /// typed by the column's declared datatype, not its physical type).
    Numeric {
        column: String,
        kind: NumKind,
        is_avg: bool,
    },
    /// `SUM(expr)` / `AVG(expr)` over a native decimal arithmetic expression;
    /// `index` points into `Resolved::expr_folds`.
    NumericExpr { index: usize, is_avg: bool },
    /// `MIN(?col)` / `MAX(?col)` over a numeric or date/timestamp scalar column;
    /// `index` points into `Resolved::minmax_folds`. Unlike the COUNT/SUM/AVG
    /// folds this one materializes the candidate object term (via the same
    /// `materialize_object_from_batch` + `LiteralEncoder` path the FILTER fold
    /// uses) and keeps the running extreme by `compare_bindings` — byte-parity
    /// with the generic `agg_min`/`agg_max`, but streaming (O(1) memory) instead
    /// of buffering every value and skipping the subject/BindingRow build.
    MinMax { index: usize },
}

impl Fold {
    /// Whether the fold's result is the same whatever order its rows come
    /// in: a count, or a sum or average kept exactly. A floating sum rounds
    /// as it goes, and which of two terms that compare equal a MIN or MAX
    /// keeps is the first it met.
    fn ignores_row_order(&self) -> bool {
        match self {
            Fold::CountRows | Fold::CountColumn(_) | Fold::NumericExpr { .. } => true,
            Fold::Numeric { kind, .. } => !kind.is_floating(),
            Fold::MinMax { .. } => false,
        }
    }
}

/// Running accumulator for one [`Fold`], mutated per batch in `next_batch`.
enum Acc {
    Count(u64),
    /// Exact (decimal/integer) sum: unscaled i128 total + the decimal scale seen
    /// (0 for integers) + non-null count.
    Exact {
        sum: i128,
        scale: i64,
        decimal: bool,
        count: u64,
        is_avg: bool,
    },
    /// Floating sum.
    Double {
        sum: f64,
        count: u64,
        is_avg: bool,
    },
    /// Native decimal expression sum: unscaled i128 total + the (constant) result
    /// scale + non-null count.
    Expr {
        sum: i128,
        scale: i64,
        count: u64,
        is_avg: bool,
    },
    /// Running MIN/MAX extreme, held as the materialized winning `Binding`
    /// (`Unbound` until the first non-null row). The extreme is updated by
    /// `compare_bindings` in the fold loop (the `Fold::MinMax` arm), so this is the
    /// exact `Binding` the generic `agg_min`/`agg_max` would return.
    MinMax {
        best: Binding,
    },
}

impl Acc {
    fn for_fold(fold: &Fold) -> Self {
        match fold {
            Fold::CountRows | Fold::CountColumn(_) => Acc::Count(0),
            Fold::MinMax { .. } => Acc::MinMax {
                best: Binding::Unbound,
            },
            Fold::NumericExpr { is_avg, .. } => Acc::Expr {
                sum: 0,
                scale: 0,
                count: 0,
                is_avg: *is_avg,
            },
            Fold::Numeric {
                kind: NumKind::Double | NumKind::Float,
                is_avg,
                ..
            } => Acc::Double {
                sum: 0.0,
                count: 0,
                is_avg: *is_avg,
            },
            Fold::Numeric { kind, is_avg, .. } => Acc::Exact {
                sum: 0,
                scale: 0,
                decimal: matches!(kind, NumKind::Decimal),
                count: 0,
                is_avg: *is_avg,
            },
        }
    }

    /// Fold a single row's value into this accumulator. `col` is the fold's
    /// pre-resolved column for this batch (`None` for `COUNT(*)`). Returns
    /// `false` when the row cannot be folded — an i128 sum that would overflow,
    /// a value with no exact reading, or a double text cell that is not an XSD
    /// lexical form — and the caller re-runs on the generic pipeline; all other
    /// folds always return `true`.
    fn update_row(&mut self, fold: &Fold, col: Option<&Column>, row: usize) -> bool {
        match (self, fold) {
            (Acc::Count(n), Fold::CountRows) => {
                *n += 1;
                true
            }
            (Acc::Count(n), Fold::CountColumn(_)) if col.is_some_and(|c| !c.is_null(row)) => {
                *n += 1;
                true
            }
            (Acc::Count(_), Fold::CountColumn(_)) => true,
            (
                Acc::Exact {
                    sum, scale, count, ..
                },
                Fold::Numeric { kind, .. },
            ) => match col {
                Some(c) => accumulate_exact_row(c, *kind == NumKind::Int, row, sum, scale, count),
                None => true,
            },
            (Acc::Double { sum, count, .. }, Fold::Numeric { kind, .. }) => match col {
                Some(c) => accumulate_double_row(c, *kind == NumKind::Float, row, sum, count),
                None => true,
            },
            _ => true,
        }
    }

    /// Materialize the final result binding for this accumulator.
    fn finalize(self) -> Binding {
        match self {
            // The extreme is already the materialized winning term (or `Unbound`
            // for an empty group), byte-identical to `agg_min`/`agg_max`.
            Acc::MinMax { best } => best,
            Acc::Count(n) => Binding::lit(FlakeValue::Long(n as i64), Sid::xsd_integer()),
            Acc::Exact {
                sum,
                scale,
                decimal,
                count,
                is_avg,
            } => {
                let big = BigDecimal::new(BigInt::from(sum), scale);
                let acc = NumericAcc::from_exact_total(big, count, decimal);
                if is_avg {
                    acc.finalize_avg()
                } else {
                    acc.finalize_sum()
                }
            }
            Acc::Double { sum, count, is_avg } => {
                let acc = NumericAcc::from_double_total(sum, count);
                if is_avg {
                    acc.finalize_avg()
                } else {
                    acc.finalize_sum()
                }
            }
            Acc::Expr {
                sum,
                scale,
                count,
                is_avg,
            } => {
                let big = BigDecimal::new(BigInt::from(sum), scale);
                let acc = NumericAcc::from_exact_total(big, count, true);
                if is_avg {
                    acc.finalize_avg()
                } else {
                    acc.finalize_sum()
                }
            }
        }
    }
}

/// Add one row's exact (decimal/integer) value to the accumulator. Returns
/// `false` when the row has no exact reading — the i128 sum would overflow, or
/// the cell does not parse as a decimal — and the caller falls back to the
/// BigDecimal pipeline, which computes the row or poisons the group as the
/// generic lane would. A null cell is a legitimate drop and returns `true`.
///
/// So is a row left to that pipeline whose cell is no number as its term: an
/// integer past 32 bits where the datatype is `xsd:int` (`as_int`), and a cell
/// of a kind that is not a number's at all.
fn accumulate_exact_row(
    col: &Column,
    as_int: bool,
    row: usize,
    sum: &mut i128,
    scale: &mut i64,
    count: &mut u64,
) -> bool {
    let add = |sum: &mut i128, count: &mut u64, v: i128| match sum.checked_add(v) {
        Some(s) => {
            *sum = s;
            *count += 1;
            true
        }
        None => false,
    };
    match col {
        Column::Decimal {
            values, scale: s, ..
        } if !as_int => {
            *scale = *s as i64;
            match values.get(row) {
                Some(Some(v)) => add(sum, count, *v),
                _ => true,
            }
        }
        Column::Int64(values) => match values.get(row) {
            Some(Some(v)) if as_int && i32::try_from(*v).is_err() => false,
            Some(Some(v)) => add(sum, count, *v as i128),
            _ => true,
        },
        Column::Int32(values) => match values.get(row) {
            Some(Some(v)) => add(sum, count, *v as i128),
            _ => true,
        },
        _ if col.is_null(row) => true,
        // A decimal, a float or text is a 32-bit integer only where its
        // text is one; which it is, the generic pipeline decides.
        _ if as_int => false,
        // The declared datatype is exact but the physical column is not: a
        // double (SQLite `NUMERIC` behind the bridge) or text (a CSV-shaped
        // table). The generic path converts each value, so the fold must too —
        // skipping the row would report a sum of 0 over a count of 0.
        //
        // Floats convert through their `to_string()` lexical, which is what the
        // generic path materializes (`column_to_string`) and then parses.
        // `BigDecimal::try_from(f64)` would take the exact binary expansion
        // instead: `19.99f64` has scale 48, whose rescale leaves i128 and bails
        // the fold on the first money-shaped row, while `19.99f32` fits at
        // scale 19 and sums to `24.9899997711181640625` where the generic lane
        // gives `24.99`. One lexical, one answer.
        Column::Float64(values) => match values.get(row) {
            Some(Some(v)) => accumulate_lexical(&v.to_string(), sum, scale, count),
            _ => true,
        },
        Column::Float32(values) => match values.get(row) {
            Some(Some(v)) => accumulate_lexical(&v.to_string(), sum, scale, count),
            _ => true,
        },
        Column::String(values) => match values.get(row) {
            Some(Some(text)) => accumulate_lexical(text, sum, scale, count),
            _ => true,
        },
        // A boolean, a date, a timestamp: no number.
        _ => false,
    }
}

/// Fold one value's lexical form into the exact accumulator. An unparseable
/// lexical (`"abc"`, or a NaN or infinite value from a float column) returns `false`
/// to escalate: the generic lane materializes it under the exact datatype,
/// `binding_to_numeric` fails, and `agg_sum`/`agg_avg` poison the group to
/// unbound (SPARQL §18.5.1, agg-err-01). Silently omitting the row here would
/// report a sum over the parseable subset instead.
fn accumulate_lexical(text: &str, sum: &mut i128, scale: &mut i64, count: &mut u64) -> bool {
    match text.trim().parse::<BigDecimal>() {
        Ok(d) => add_exact(d, sum, scale, count),
        Err(_) => false,
    }
}

/// Add a decimal to the exact i128 accumulator, widening the running scale
/// to the value's own (so `"99.50"` keeps rendering with two places). `false`
/// when the sum leaves i128 (the caller re-runs on BigDecimal).
///
/// A rescale of `sum`/`scale` may land before a later bail: that is fine and
/// not a two-phase check waiting to happen — the rescaled pair denotes the same
/// value, and on `false` the caller discards the accumulator wholesale.
fn add_exact(d: BigDecimal, sum: &mut i128, scale: &mut i64, count: &mut u64) -> bool {
    let (digits, exp) = d.as_bigint_and_exponent();
    let (digits, exp) = if exp < 0 {
        (digits * BigInt::from(10).pow((-exp) as u32), 0)
    } else {
        (digits, exp)
    };
    let Some(mut digits) = digits.to_i128() else {
        return false;
    };
    if exp > *scale {
        let Some(rescaled) = u32::try_from(exp - *scale)
            .ok()
            .and_then(|e| 10i128.checked_pow(e))
            .and_then(|f| sum.checked_mul(f))
        else {
            return false;
        };
        *sum = rescaled;
        *scale = exp;
    } else if exp < *scale {
        let Some(d) = u32::try_from(*scale - exp)
            .ok()
            .and_then(|e| 10i128.checked_pow(e))
            .and_then(|f| digits.checked_mul(f))
        else {
            return false;
        };
        digits = d;
    }
    match sum.checked_add(digits) {
        Some(s) => {
            *sum = s;
            *count += 1;
            true
        }
        None => false,
    }
}

/// Add one row's floating value to the accumulator. NaN and the infinities are
/// summed and counted like any other double, as the standard aggregate pipeline
/// does: SUM is `op:numeric-add` (SPARQL 1.1 §18.5.1.3), so a NaN member makes
/// the sum NaN. The value is that of the cell's term ([`floating_term`]).
/// Returns `false` for a cell whose term is not worked out here, and the
/// caller re-runs on the generic pipeline, which decides it.
fn accumulate_double_row(
    col: &Column,
    as_float: bool,
    row: usize,
    sum: &mut f64,
    count: &mut u64,
) -> bool {
    match floating_term(col, as_float, row) {
        Some(Some(v)) => {
            *sum += v;
            *count += 1;
            true
        }
        Some(None) => true,
        None => false,
    }
}

/// The value of the term a floating datatype makes of a cell, `xsd:float`
/// when `as_float` and `xsd:double` otherwise: `Some(None)` for a null, and
/// `None` where the value is not worked out here.
///
/// The term is read from the cell's text. A double reads the double nearest
/// it, which for a single-precision cell is not the cell widened: `0.1`, where
/// the cell is `0.100000001490116`. A float reads the float nearest it, and is
/// held as the double nearest that float's own text. A text cell is read with
/// the XSD lexical parser (and, as a double, the `inf`/`-inf` text of earlier
/// imports).
fn floating_term(col: &Column, as_float: bool, row: usize) -> Option<Option<f64>> {
    use fluree_graph_ir::{double_from_float_text, float_as_stored_double, float_from_double};
    // A float reads its float from the text a double prints as.
    let of_double = |v: f64| match as_float {
        true => float_as_stored_double(float_from_double(v)),
        false => v,
    };
    // An integer converts to the float, or the double, nearest it.
    let of_integer = |i: i64| match as_float {
        true => float_as_stored_double(i as f32),
        false => i as f64,
    };
    let cell = match col {
        Column::String(values) => {
            let Some(text) = values.get(row).and_then(|o| o.as_deref()) else {
                return Some(None);
            };
            return match as_float {
                true => fluree_graph_ir::parse_xsd_float(text).map(float_as_stored_double),
                false => fluree_graph_ir::parse_xsd_double(text)
                    .or_else(|| crate::eval::legacy_import_infinity(text)),
            }
            .map(Some);
        }
        Column::Float64(values) => values.get(row).copied().flatten().map(of_double),
        Column::Float32(values) => values.get(row).copied().flatten().map(|f| match as_float {
            true => float_as_stored_double(f),
            false => double_from_float_text(f),
        }),
        Column::Int64(values) => values.get(row).copied().flatten().map(of_integer),
        Column::Int32(values) => values
            .get(row)
            .copied()
            .flatten()
            .map(|i| of_integer(i.into())),
        Column::Decimal { values, scale, .. } => match values.get(row).copied().flatten() {
            None => None,
            // A quotient of two doubles that are exact is the double nearest
            // the decimal, and prints as the decimal when that has no more
            // digits than a double keeps.
            Some(unscaled)
                if unscaled.unsigned_abs() <= FIFTEEN_DIGITS && (0..=22).contains(scale) =>
            {
                Some(of_double(unscaled as f64 / 10f64.powi(i32::from(*scale))))
            }
            Some(_) => return None,
        },
        _ if col.is_null(row) => None,
        // A boolean, a date, a timestamp: no number.
        _ => return None,
    };
    Some(cell)
}

/// The largest unscaled value of fifteen digits: a double keeps that many of
/// any decimal.
const FIFTEEN_DIGITS: u128 = 999_999_999_999_999;

/// A GROUP BY key column: which table column, how to read it, and the encoded
/// datatype Sid for the output key binding.
#[derive(Clone)]
struct GroupCol {
    column: String,
    kind: GKind,
    dt_sid: Sid,
}

/// A GROUP BY key column of one scanned batch, in the form its key kind reads.
/// [`GroupCol::key_column`] is the only constructor: an `xsd:string` key over
/// a column the batch holds as anything but text is rendered there, once per
/// batch, to the lexical forms the materializer gives its literals. That is
/// the generic path's key for an un-annotated `rr:column` (its natural
/// mapping here is the `xsd:string` of the rendered value), so an integer,
/// float, decimal, boolean, temporal or binary column groups by `"10"`, `"-0"`,
/// `"0.050000000"` exactly as the materialized rows do — a raw read finds no
/// string in such a column and would drop every row.
struct KeyColumn<'b>(std::borrow::Cow<'b, Column>);

/// Supported GROUP BY key column kinds (slice 3).
#[derive(Clone, Copy, Debug)]
enum GKind {
    /// An `xsd:string` key, read from a [`KeyColumn`] already in lexical form.
    String,
    Integer,
    /// P2a: a RefObjectMap group key — the group value is the referenced parent
    /// SUBJECT IRI, not a table cell. It is always Dim-sourced (resolved through the
    /// FK→IRI map, never read inline from the fact batch), so `key_at`/`key_ref_at`
    /// never produce it; only `binding` acts on it, emitting an IRI term (not a
    /// literal) so the output matches the generic path's `RdfTerm::Iri`.
    Iri,
}

/// Classify a declared datatype into a group-key kind, or `None` (fall back).
fn group_kind(datatype: Option<&str>) -> Option<GKind> {
    use fluree_vocab::xsd;
    let dt = datatype?;
    if dt == xsd::STRING {
        Some(GKind::String)
    } else if dt == xsd::INTEGER || dt == xsd::LONG || dt == xsd::INT {
        Some(GKind::Integer)
    } else {
        None
    }
}

/// One component of a composite group key (hashable / comparable).
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
enum GKey {
    Str(String),
    Int(i128),
    Null,
}

/// Rows per bounded output chunk when output-bounding is on (see `pending_rows`). A
/// GROUP BY rollup with more groups than this emits multiple batches instead of one
/// giant one, so a high-cardinality result never fully materializes at once.
const OUTPUT_BOUND_ROWS: usize = 8192;

/// N1: a BORROWED view of one composite-group-key component, read straight from
/// the scanned batch (or the resolver's owned dim GKeys) with no per-row `String`
/// clone. A null component drops the row before it reaches the key (matching
/// `assemble_group_key`), so `Null` is never a key component — hence only the two
/// value variants. Used to probe the dense group dict; the owned [`GKey`] is
/// materialized only when a NEW group is inserted.
#[derive(Clone, Copy)]
enum GKeyRef<'a> {
    Str(&'a str),
    Int(i128),
}

impl<'a> GKeyRef<'a> {
    /// Borrow an owned dim GKey (from the FK→GKey resolver). `None` for `GKey::Null`
    /// so the row drops, exactly as `assemble_group_key` drops on a null slot.
    fn from_owned(o: &'a GKey) -> Option<GKeyRef<'a>> {
        match o {
            GKey::Str(s) => Some(GKeyRef::Str(s.as_str())),
            GKey::Int(i) => Some(GKeyRef::Int(*i)),
            GKey::Null => None,
        }
    }

    /// Feed this component into a hasher (used by [`hash_key_refs`], the borrowed
    /// probe). Must stay in lockstep with the owned per-component hashing in
    /// [`gkeys_hash`] — both write a `Str`/`Int` tag byte then the value, so no
    /// dependence on `GKey`'s derived `Hash`. The tag keeps the domains disjoint.
    fn hash_into<H: Hasher>(&self, h: &mut H) {
        match self {
            GKeyRef::Str(s) => {
                0u8.hash(h);
                s.hash(h);
            }
            GKeyRef::Int(i) => {
                1u8.hash(h);
                i.hash(h);
            }
        }
    }

    /// Equality against a stored owned key component (the dict's probe predicate).
    fn eq_owned(&self, o: &GKey) -> bool {
        match (self, o) {
            (GKeyRef::Str(a), GKey::Str(b)) => *a == b.as_str(),
            (GKeyRef::Int(a), GKey::Int(b)) => *a == *b,
            _ => false,
        }
    }

    /// Materialize the owned key component (called once per group, on insert).
    fn to_owned_key(self) -> GKey {
        match self {
            GKeyRef::Str(s) => GKey::Str(s.to_string()),
            GKeyRef::Int(i) => GKey::Int(i),
        }
    }
}

/// Hash an OWNED composite key — the dict's resize-rehash function. This MUST be
/// value-identical to [`hash_key_refs`] for the equal borrowed key: a `HashTable`
/// rehashes every entry through this closure when it grows, and the per-row probe
/// hashes through `hash_key_refs`; if the two disagreed, a grow would re-bucket a
/// key away from where the probe looks and split its group. Kept in lockstep by
/// construction (same length prefix, same per-component tag + value).
fn gkeys_hash(k: &[GKey]) -> u64 {
    let mut h = FxHasher::default();
    k.len().hash(&mut h);
    for g in k {
        match g {
            GKey::Str(s) => {
                0u8.hash(&mut h);
                s.as_str().hash(&mut h);
            }
            GKey::Int(i) => {
                1u8.hash(&mut h);
                i.hash(&mut h);
            }
            GKey::Null => 2u8.hash(&mut h),
        }
    }
    h.finish()
}

/// Hash a BORROWED composite key — the dict's per-row probe. Mirror of
/// [`gkeys_hash`] (see its note on why they must agree).
fn hash_key_refs(scratch: &[GKeyRef]) -> u64 {
    let mut h = FxHasher::default();
    scratch.len().hash(&mut h);
    for c in scratch {
        c.hash_into(&mut h);
    }
    h.finish()
}

/// W4-2 + S2: the source of one GROUP BY key position in a fused fold, in SPARQL
/// order. A single-table plain-column fold is all `Fact`; a pure fact⋈dim fold is all
/// `Dim`; a MIXED rollup interleaves the two (a fact-column key alongside a
/// dim-attribute key, e.g. #7's `shipMethod` and `yearNum`).
///
/// `Dim { resolver, slot }` reads from the `resolver`-th [`GroupKeyResolver`] in
/// `Resolved.group_resolvers`, at `slot` within that resolver's `GKey` tuple. The join
/// path has exactly one resolver (the terminal dim's FK→GKey map, possibly several
/// slots), so all its `Dim`s use `resolver: 0`. S2's single-table multi-ref-key fold
/// has ONE resolver PER ref-IRI group key (each a distinct FK→IRI map probed by its own
/// FK), so its `Dim`s use `resolver: i, slot: 0`.
#[derive(Clone, Copy)]
enum KeySource {
    /// Read inline from the scanned fact batch via `group_cols[pos].key_at`.
    Fact,
    /// Read from `group_resolvers[resolver]`'s probed GKey tuple at `slot`.
    Dim { resolver: usize, slot: usize },
}

/// A dimension's join key → the group-key tuple its row gives a fact row that
/// refers to it.
///
/// A key is matched as the text of its columns' cells (`get_join_key_from_batch`),
/// which is how the generic join matches it. Where the key is one integer
/// column it is held as the integer instead — an integer's text is its own,
/// so the two match the same rows — with each distinct tuple held once: a
/// million customers in two countries are a million integers and two tuples,
/// not a million strings and a million copies.
enum DimLookup {
    Int(IntLookup),
    Text(std::collections::HashMap<Vec<String>, Vec<GKey>>),
}

#[derive(Default)]
struct IntLookup {
    /// Key → its tuple's place in `tuples`.
    keys: std::collections::HashMap<i64, u32, std::hash::BuildHasherDefault<FxHasher>>,
    tuples: Vec<Vec<GKey>>,
    /// Each tuple's place, while they stay few: dropped past
    /// [`INTERNED_TUPLES`], after which a tuple is held once per key.
    places: Option<std::collections::HashMap<Vec<GKey>, u32>>,
}

/// Past this many distinct tuples a dimension's rows mostly differ, and
/// telling a repeat costs more than it saves.
const INTERNED_TUPLES: usize = 4096;

/// A lookup key as one row gives it.
enum DimKey {
    Int(i64),
    Text(Vec<String>),
}

/// The integer `text` is the text of, if it is one: `"07"` and `"+7"` are
/// keys of their own, which no integer cell renders as.
fn integer_of_text(text: &str) -> Option<i64> {
    let n: i64 = text.parse().ok()?;
    (n.to_string() == text).then_some(n)
}

/// The integer a cell of an integer column holds; `None` for a null, or a
/// column of another type.
fn integer_cell(col: &Column, row: usize) -> Option<i64> {
    match col {
        Column::Int64(values) => values.get(row).copied().flatten(),
        Column::Int32(values) => values.get(row).copied().flatten().map(i64::from),
        _ => None,
    }
}

/// How one batch gives a lookup's key: the column itself where the key is one
/// integer column, and the columns' text otherwise.
struct KeyColumns<'b> {
    names: &'b [String],
    batch: &'b ColumnBatch,
    integer: Option<&'b Column>,
}

impl<'b> KeyColumns<'b> {
    fn of(names: &'b [String], batch: &'b ColumnBatch) -> Self {
        let integer = match names {
            [name] => batch
                .column_by_name(name)
                .filter(|col| matches!(col, Column::Int64(_) | Column::Int32(_))),
            _ => None,
        };
        Self {
            names,
            batch,
            integer,
        }
    }

    /// The row's key; `None` where a key column is null.
    fn at(&self, row: usize) -> Option<DimKey> {
        match self.integer {
            Some(col) => integer_cell(col, row).map(DimKey::Int),
            None => get_join_key_from_batch(self.names, self.batch, row).map(DimKey::Text),
        }
    }
}

impl DimLookup {
    /// Empty, and by integer until a key that is not one arrives.
    fn new() -> Self {
        Self::Int(IntLookup {
            places: Some(Default::default()),
            ..Default::default()
        })
    }

    fn len(&self) -> usize {
        match self {
            Self::Int(by_integer) => by_integer.keys.len(),
            Self::Text(by_text) => by_text.len(),
        }
    }

    fn get(&self, key: &DimKey) -> Option<&[GKey]> {
        match (self, key) {
            (Self::Int(by_integer), DimKey::Int(n)) => by_integer.get(*n),
            (Self::Int(by_integer), DimKey::Text(text)) => by_integer.get_text(text),
            (Self::Text(by_text), DimKey::Text(text)) => by_text.get(text).map(Vec::as_slice),
            (Self::Text(by_text), DimKey::Int(n)) => {
                by_text.get(&[n.to_string()][..]).map(Vec::as_slice)
            }
        }
    }

    /// Hold `gkeys` for `key`, unless the key is held already: `false` then,
    /// with nothing changed.
    ///
    /// The lookup assumes the parent JOIN KEY is UNIQUE — true for a proper
    /// star schema (the RefObjectMap's parent columns are the dim's surrogate
    /// PK), but NOT guaranteed for a hand-written mapping whose parent columns
    /// are a non-key subset. A duplicate parent join key means the
    /// materialized inner join FANS OUT (one fact row matches multiple dim
    /// rows), which one entry per key cannot represent: conflicting group
    /// attrs would mis-attribute, and even EQUAL group attrs would UNDER-COUNT
    /// the fan-out. A caller folding attributes declines the fused plan on
    /// `false` (→ the generic pipeline).
    fn insert_new(&mut self, key: DimKey, gkeys: Vec<GKey>) -> bool {
        if self.get(&key).is_some() {
            return false;
        }
        match (&mut *self, key) {
            (Self::Int(by_integer), DimKey::Int(n)) => {
                let place = by_integer.place_of(gkeys);
                by_integer.keys.insert(n, place);
            }
            (Self::Text(by_text), DimKey::Text(text)) => {
                by_text.insert(text, gkeys);
            }
            (Self::Text(by_text), DimKey::Int(n)) => {
                by_text.insert(vec![n.to_string()], gkeys);
            }
            (Self::Int(by_integer), DimKey::Text(text)) => {
                let mut by_text: std::collections::HashMap<Vec<String>, Vec<GKey>> = by_integer
                    .keys
                    .iter()
                    .map(|(n, place)| {
                        (
                            vec![n.to_string()],
                            by_integer.tuples[*place as usize].clone(),
                        )
                    })
                    .collect();
                by_text.insert(text, gkeys);
                *self = Self::Text(by_text);
            }
        }
        true
    }

    /// As built: what only the build used is let go.
    fn built(mut self) -> Arc<Self> {
        if let Self::Int(by_integer) = &mut self {
            by_integer.places = None;
            by_integer.tuples.shrink_to_fit();
        }
        Arc::new(self)
    }

    /// The tuple for the key a fact row holds in `fk_cols`; `None` where a key
    /// column is null or the dimension holds no such key. `integer` is the
    /// batch's key column where [`Self::integer_fact_key`] found one;
    /// `scratch` is reused for a key read as text.
    fn probe(
        &self,
        integer: Option<&Column>,
        fk_cols: &[String],
        batch: &ColumnBatch,
        row: usize,
        scratch: &mut Vec<String>,
    ) -> Option<&[GKey]> {
        if let (Self::Int(by_integer), Some(col)) = (self, integer) {
            return by_integer.get(integer_cell(col, row)?);
        }
        if !fill_join_key_from_batch(fk_cols, batch, row, scratch) {
            return None;
        }
        match self {
            Self::Int(by_integer) => by_integer.get_text(scratch),
            Self::Text(by_text) => by_text.get(scratch.as_slice()).map(Vec::as_slice),
        }
    }

    /// The fact batch's key column, where both it and this lookup's keys are
    /// integers: a probe then reads the cell and builds no text.
    fn integer_fact_key<'b>(
        &self,
        fk_cols: &'b [String],
        batch: &'b ColumnBatch,
    ) -> Option<&'b Column> {
        match self {
            Self::Int(_) => KeyColumns::of(fk_cols, batch).integer,
            Self::Text(_) => None,
        }
    }
}

impl IntLookup {
    fn get(&self, key: i64) -> Option<&[GKey]> {
        let place = *self.keys.get(&key)?;
        Some(self.tuples[place as usize].as_slice())
    }

    fn get_text(&self, key: &[String]) -> Option<&[GKey]> {
        match key {
            [text] => self.get(integer_of_text(text)?),
            _ => None,
        }
    }

    fn place_of(&mut self, gkeys: Vec<GKey>) -> u32 {
        if let Some(place) = self.places.as_ref().and_then(|places| places.get(&gkeys)) {
            return *place;
        }
        let place = self.tuples.len() as u32;
        match &mut self.places {
            Some(places) if places.len() < INTERNED_TUPLES => {
                places.insert(gkeys.clone(), place);
            }
            places => *places = None,
        }
        self.tuples.push(gkeys);
        place
    }
}

impl GroupCol {
    /// This key's column in `batch` (absent → `None`), in the form
    /// [`Self::key_at`] reads: see [`KeyColumn`].
    fn key_column<'b>(&self, batch: &'b ColumnBatch) -> Option<KeyColumn<'b>> {
        batch
            .column_by_name(&self.column)
            .map(|col| self.key_column_of(col))
    }

    fn key_column_of<'b>(&self, col: &'b Column) -> KeyColumn<'b> {
        KeyColumn(match self.kind {
            GKind::String => lexical_column(col),
            GKind::Integer | GKind::Iri => std::borrow::Cow::Borrowed(col),
        })
    }

    /// Read this column's group-key value at a row.
    fn key_at(&self, col: Option<&KeyColumn<'_>>, row: usize) -> GKey {
        let Some(c) = col.map(|k| k.0.as_ref()) else {
            return GKey::Null;
        };
        match self.kind {
            // P2a: a ref-IRI key is Dim-sourced (from the FK→IRI map), never read
            // inline from the fact batch, so this is unreachable for it.
            GKind::Iri => GKey::Null,
            // A `KeyColumn` of a string key is always a string column.
            GKind::String => match c {
                Column::String(v) => v.get(row).cloned().flatten().map_or(GKey::Null, GKey::Str),
                _ => GKey::Null,
            },
            GKind::Integer => match c {
                Column::Int64(v) => v
                    .get(row)
                    .and_then(|o| *o)
                    .map_or(GKey::Null, |i| GKey::Int(i as i128)),
                Column::Int32(v) => v
                    .get(row)
                    .and_then(|o| *o)
                    .map_or(GKey::Null, |i| GKey::Int(i as i128)),
                // A Snowflake `NUMBER(n,0)` integer column arrives as a physical
                // Decimal even when the R2RML datatype is `xsd:integer`; read the
                // exact-integer value so it groups (else every such dim row would
                // be dropped as a null key — the q010 `YEAR_NUM/QUARTER_NUM` case).
                Column::Decimal { values, scale, .. } => match values.get(row).and_then(|o| *o) {
                    Some(unscaled) if *scale == 0 => GKey::Int(unscaled),
                    Some(unscaled) if *scale > 0 => match pow10(i64::from(*scale)) {
                        Some(d) if unscaled % d == 0 => GKey::Int(unscaled / d),
                        _ => GKey::Null,
                    },
                    _ => GKey::Null,
                },
                _ => GKey::Null,
            },
        }
    }

    /// N1: BORROWED read of this column's group-key value at a row — the zero-clone
    /// twin of [`GroupCol::key_at`]. Returns `None` exactly where `key_at` returns
    /// `GKey::Null` (a null/absent/wrong-typed cell), so the vector fold drops the
    /// same rows and groups identically; the value variants match `key_at` bit for
    /// bit (including the `NUMBER(n,0)` physical-Decimal integer coercion).
    fn key_ref_at<'a>(&self, col: Option<&'a KeyColumn<'_>>, row: usize) -> Option<GKeyRef<'a>> {
        let c = col?.0.as_ref();
        match self.kind {
            // P2a: a ref-IRI key is Dim-sourced; never read inline from the fact.
            GKind::Iri => None,
            GKind::String => match c {
                Column::String(v) => v.get(row)?.as_deref().map(GKeyRef::Str),
                _ => None,
            },
            GKind::Integer => match c {
                Column::Int64(v) => v.get(row).and_then(|o| *o).map(|i| GKeyRef::Int(i as i128)),
                Column::Int32(v) => v.get(row).and_then(|o| *o).map(|i| GKeyRef::Int(i as i128)),
                Column::Decimal { values, scale, .. } => match values.get(row).and_then(|o| *o) {
                    Some(unscaled) if *scale == 0 => Some(GKeyRef::Int(unscaled)),
                    Some(unscaled) if *scale > 0 => match pow10(i64::from(*scale)) {
                        Some(d) if unscaled % d == 0 => Some(GKeyRef::Int(unscaled / d)),
                        _ => None,
                    },
                    _ => None,
                },
                _ => None,
            },
        }
    }

    /// Materialize the output binding for a group key component.
    fn binding(&self, key: &GKey) -> Binding {
        match (self.kind, key) {
            // P2a: a ref-IRI group key emits an IRI TERM (byte-identical to the
            // generic path's `RdfTerm::Iri => Binding::iri`), not an xsd:string
            // literal. The GKey holds the parent subject IRI minted at resolver-build.
            (GKind::Iri, GKey::Str(s)) => Binding::iri(s.as_str()),
            (_, GKey::Str(s)) => Binding::lit(FlakeValue::String(s.clone()), self.dt_sid.clone()),
            (_, GKey::Int(i)) => Binding::lit(FlakeValue::Long(*i as i64), self.dt_sid.clone()),
            (_, GKey::Null) => Binding::Unbound,
        }
    }
}

/// Resolved fused plan (post-`open`): the rewritten scan pattern, the table to
/// scan, the columns to project, the GROUP BY key columns, and the per-output
/// fold.
struct Resolved {
    pattern: R2rmlPattern,
    table_name: String,
    projection: Vec<String>,
    group_cols: Vec<GroupCol>,
    folds: Vec<Fold>,
    filter: Option<FilterPlan>,
    /// Native decimal expression aggregate plans, indexed by `Fold::NumericExpr`.
    expr_folds: Vec<ExprFold>,
    /// Columns that must all be non-null for a row to participate, mirroring the
    /// R2RML star's row-drop: the subject template columns plus every predicate's
    /// object column.
    validity_cols: Vec<String>,
    /// The columns that must be non-null for the COUNT(*) manifest shortcut to
    /// equal a full scan — the subject key columns **parsed from the template
    /// string** (not the loader-only `template_columns` field) plus the object
    /// columns. Empty means a constant subject (present on every row → the
    /// shortcut needs no null proof). Consumed only for the bare-COUNT fast path.
    count_non_null_cols: Vec<String>,
    /// Filters pushed to the FACT scan so a provider can skip files and rows.
    /// Each restates a condition the fold enforces per row (`filter`,
    /// `fact_constraints`), so whether the provider applies it is a cost
    /// matter only. Dim and membership scans push none: a key's every row
    /// must be seen to tell whether it mints one subject.
    scan_filters: Vec<crate::r2rml::ScanFilter>,
    /// The row conditions (`filter`, `fact_constraints`) as the equalities on
    /// cells they are exactly, for a provider to count by; empty where there
    /// is no condition, `None` where one is anything else.
    counted_where: Option<Vec<crate::r2rml::ScanFilter>>,
    /// PR-6 + S2: FK→GKey resolvers for dim-sourced GROUP BY keys, indexed by
    /// `KeySource::Dim.resolver`. EMPTY for a single-table plain-column fold (keys read
    /// straight from the scanned fact batch via `group_cols`). ONE entry for a fact⋈dim
    /// fold (the terminal dim's map, keyed by the fact's FK; several slots when multiple
    /// group attrs come from that one dim). ONE ENTRY PER ref-IRI group key for S2's
    /// single-table multi-ref fold (each a distinct FK→IRI map probed by its own FK). A
    /// miss on ANY resolver (dangling/null FK, or a null group attribute) drops the fact
    /// row — mirroring the R2RML/inner-join row-drop. `group_cols` still describes the
    /// key kinds/datatypes for materializing each output binding.
    group_resolvers: Vec<GroupKeyResolver>,
    /// P3 (crt_join_reorder class) + S1 (K≥2 generality): one membership set per
    /// SEMI-JOIN branch of a branching-star multi-fact join. Each streamed fact row is
    /// probed against EVERY set (AND — a miss on any one drops the row) BEFORE the
    /// group-key resolve/fold — the existence semi-join, byte-identical to the generic
    /// chained inner join (`build_semi_join_membership`). Empty for the single-table and
    /// pure-linear join folds; length 1 is the #1582 crt_join_reorder case; length ≥2 is
    /// the S1 widening (multi-filter BI shape, gated by the `multifact_gen` field).
    semi_joins: Vec<SemiJoinSet>,
    /// W4-2: per GROUP BY position (SPARQL order), whether that key is read inline
    /// from the fact batch (`Fact`) or from the dim FK→GKey map (`Dim(slot)`). All
    /// `Fact` for the single-table fold; all `Dim` for a pure fact⋈dim fold; mixed
    /// for #7-shaped rollups. `group_cols[pos]` still carries the kind/dt_sid for
    /// BOTH the fact `key_at` read and the output `binding`, so the emit path is
    /// position-indexed and source-agnostic.
    group_key_plan: Vec<KeySource>,
    /// E2: fact-side folded constant-object constraints (`star_constraints`)
    /// applied per fact row in `next_batch` — a fact row failing any is dropped
    /// (existence-filter parity with the normal scan). Empty on the single-table
    /// path (which still declines on any star_constraints via the O1 guard) and
    /// for a join with no fact-side flag. Dim-side constraints are applied earlier,
    /// during the FK→GKey map build, so they are not carried here.
    fact_constraints: Vec<ResolvedConstraint>,
    /// MIN/MAX fold plans, indexed by `Fold::MinMax.index`. Empty unless the query
    /// carries a MIN/MAX aggregate. The aggregates always fold from the FACT scan
    /// (single-table or join), so these read the fact batch.
    minmax_folds: Vec<MinMaxFold>,
    /// Shared literal encoder for materializing MIN/MAX candidate terms into
    /// `Binding`s (datatype Sids pre-resolved from the fact TriplesMap). `None`
    /// when there are no MIN/MAX folds.
    minmax_encoder: Option<LiteralEncoder>,
    /// When the scanned map can mint one solution from several rows: the
    /// columns identifying a solution, so the fold folds each solution once.
    /// `None` when every row is a distinct solution.
    dedupe: Option<FoldDedupe>,
}

impl Resolved {
    /// Whether the one row an ungrouped fold answers with is the same
    /// whatever order the table's rows are read in. No slice over it can
    /// then tell the orders apart, so the scan need keep none.
    fn answer_ignores_row_order(&self) -> bool {
        self.group_cols.is_empty() && self.folds.iter().all(Fold::ignores_row_order)
    }
}

/// The columns that identify one solution of a fused fold's pattern, read raw
/// from each row: the subject template's columns (an injective template, so
/// two rows mint one subject exactly when they agree on them) and the
/// object's column. A row whose solution an earlier row already yielded is
/// not folded again.
struct FoldDedupe {
    columns: Vec<(String, RawTerm)>,
}

/// How a column's raw value becomes its term, as far as telling two values
/// apart goes: the term is a one-to-one function of the raw value for the
/// physical types [`RawTerm::exact_for`] admits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RawTerm {
    /// The value's text: a subject template placeholder, or an object column
    /// without a datatype, or `xsd:string`, or with a language tag.
    Rendered,
    /// Coerced to an integer.
    Integer,
    /// Coerced to a decimal.
    Decimal,
    Date,
    Boolean,
}

impl RawTerm {
    /// The object map's coercion, or `None` when the fold cannot tell its
    /// terms apart by raw value (a coercion that maps two texts to one term,
    /// such as "01" and "1" to the integer 1, or floating point).
    fn of_object(datatype: Option<&str>, language: Option<&str>) -> Option<Self> {
        use fluree_vocab::xsd;
        if language.is_some() {
            return Some(Self::Rendered);
        }
        match datatype {
            None => Some(Self::Rendered),
            Some(dt) if dt == xsd::STRING => Some(Self::Rendered),
            Some(dt) if dt == xsd::INTEGER || dt == xsd::LONG || dt == xsd::INT => {
                Some(Self::Integer)
            }
            Some(dt) if dt == xsd::DECIMAL => Some(Self::Decimal),
            Some(dt) if dt == xsd::DATE => Some(Self::Date),
            Some(dt) if dt == xsd::BOOLEAN => Some(Self::Boolean),
            Some(_) => None,
        }
    }

    /// Whether distinct raw values of `column` always become distinct terms.
    fn exact_for(self, column: &Column) -> bool {
        matches!(
            (self, column),
            (
                Self::Rendered,
                Column::Int32(_)
                    | Column::Int64(_)
                    | Column::String(_)
                    | Column::Date(_)
                    | Column::Boolean(_)
                    | Column::Decimal { .. },
            ) | (Self::Integer, Column::Int32(_) | Column::Int64(_))
                | (
                    Self::Decimal,
                    Column::Int32(_) | Column::Int64(_) | Column::Decimal { .. }
                )
                | (Self::Date, Column::Date(_))
                | (Self::Boolean, Column::Boolean(_))
        )
    }
}

/// Append row `row` of `column` to `out` so that two rows' bytes are equal
/// exactly when their values are (an integer is one value whether the file
/// stores it in 32 or 64 bits). A NULL is its own value, tagged apart from
/// every non-null one: a key that folded it into the type's default would make
/// a NULL and a `0` (or `""`, `false`) one solution wherever a caller has not
/// already dropped NULL rows. `false` for a type with no such encoding.
fn put_raw_value(column: &Column, row: usize, out: &mut Vec<u8>) -> bool {
    const NULL: u8 = 0;
    match column {
        Column::Int32(v) => match v[row] {
            Some(n) => {
                out.push(1);
                out.extend_from_slice(&i64::from(n).to_le_bytes());
            }
            None => out.push(NULL),
        },
        Column::Int64(v) => match v[row] {
            Some(n) => {
                out.push(1);
                out.extend_from_slice(&n.to_le_bytes());
            }
            None => out.push(NULL),
        },
        Column::String(v) => match v[row].as_deref() {
            Some(s) => {
                let s = s.as_bytes();
                out.push(2);
                // The length as a LEB128 varint, so a string's bytes cannot run
                // into the next value's.
                let mut n = s.len();
                loop {
                    let byte = (n & 0x7f) as u8;
                    n >>= 7;
                    if n == 0 {
                        out.push(byte);
                        break;
                    }
                    out.push(byte | 0x80);
                }
                out.extend_from_slice(s);
            }
            None => out.push(NULL),
        },
        Column::Date(v) => match v[row] {
            Some(d) => {
                out.push(3);
                out.extend_from_slice(&d.to_le_bytes());
            }
            None => out.push(NULL),
        },
        Column::Boolean(v) => match v[row] {
            Some(b) => {
                out.push(4);
                out.push(u8::from(b));
            }
            None => out.push(NULL),
        },
        Column::Decimal { values, scale, .. } => match values[row] {
            Some(n) => {
                out.push(5);
                out.extend_from_slice(&scale.to_le_bytes());
                out.extend_from_slice(&n.to_le_bytes());
            }
            None => out.push(NULL),
        },
        _ => return false,
    }
    true
}

/// A built dim map: FK/parent join key → the parent's group-key values (one subject
/// per key, or the build declined).
/// `Arc`d so ref group keys resolving to the SAME dim on the SAME parent join cols
/// (e.g. shipTo/billTo → Customer) share one built map, not two (id=3717398042).
type SharedDimMap = Arc<DimLookup>;

/// Cache of built [`SharedDimMap`]s keyed by (parent TM IRI, parent join cols), so
/// the second ref group key to a dim reuses the first's scan + map.
type DimMapCache = std::collections::HashMap<(String, Vec<String>), SharedDimMap>;

/// PR-6 fact⋈dim group-key resolver, built once at `open` by scanning the small
/// dimension(s). Maps a fact FK key (the stringified `fact_fk_cols` values, in
/// the RefObjectMap's join order) to the GROUP BY key tuple; an absent key means
/// the fact row has no complete join tuple and drops from the rollup.
struct GroupKeyResolver {
    /// Fact-scan columns forming the probe key — the RefObjectMap child columns
    /// of the first hop, in join-condition order.
    fact_fk_cols: Vec<String>,
    /// FK key → group-key GKey tuple. Only fully-non-null dim rows are inserted,
    /// so a probe miss collapses "dangling FK" and "dim row with null group
    /// attribute" into one drop, exactly as the inner join does. `Arc`d so two ref
    /// group keys to the SAME dim on the SAME parent join cols (e.g. shipTo/billTo →
    /// Customer) share ONE built map instead of scanning + holding it twice
    /// (id=3717398042). Sound to share because the map is a constraint-free
    /// parent-key → IRI lookup fully determined by (parent TM, parent cols).
    map: SharedDimMap,
}

/// P3 (multi-fact branching-star join, crt_join_reorder class): one FK branch off
/// the fact root — a linear sub-chain from the root's FK target to a terminal.
/// Carried in a typed LIST ([`JoinBranch`]) so K-branch generalization is additive
/// rather than a per-shape rewrite; v1 admission accepts exactly one of each variant.
#[derive(Debug)]
struct Branch<'p> {
    /// The fact root's FK join var TO this branch's head (root → chain[0]).
    root_join_var: VarId,
    /// The branch's linear patterns, head..terminal (EXCLUDES the shared root).
    chain: Vec<&'p R2rmlPattern>,
    /// Within-branch join vars: `chain[i]` ref-joins `chain[i+1]` via `join_vars[i]`.
    join_vars: Vec<VarId>,
}

/// P3: a classified FK branch. GROUP-KEY = the branch whose sub-chain binds a
/// GROUP BY var (resolved via the existing FK→GKey [`GroupKeyResolver`]).
/// SEMI-JOIN = a pure membership/constraint branch (e.g. order→customer=Enterprise),
/// resolved to a membership set the fact fold probes.
#[derive(Debug)]
enum JoinBranch<'p> {
    GroupKey(Branch<'p>),
    SemiJoin(Branch<'p>),
}

/// P3: the decomposition of a branching-star join — the fact root plus its
/// classified branches. v1 admits exactly one GROUP-KEY + one SEMI-JOIN branch
/// (the crt_join_reorder class); the list carries any K for the follow-on.
#[derive(Debug)]
struct BranchingStar<'p> {
    root: &'p R2rmlPattern,
    branches: Vec<JoinBranch<'p>>,
}

/// P3 (crt_join_reorder class): the resolved SEMI-JOIN branch, built once at `open`.
/// A fact row survives iff its `fact_fk_cols` value (the root→branch first-hop FK)
/// is in `membership` — the set of root-FK join keys whose branch chain satisfies
/// every branch constraint (`build_semi_join_membership`).
///
/// Semi-join ≡ inner join here rests on each FK being SINGLE-VALUED — one fact row
/// joins at most one branch subject per hop. A key whose rows mint more than one
/// subject joins a row to each (#1583), which a membership *set* cannot count, so the
/// build declines such a key (mirroring the P2a FK→IRI group key).
struct SemiJoinSet {
    /// Root-fact columns forming the probe key — the root→branch first-hop CHILD
    /// columns, in join-condition order (mirrors [`GroupKeyResolver::fact_fk_cols`]).
    fact_fk_cols: Vec<String>,
    /// The admitted root-FK join keys, stringified via `get_join_key_from_batch`
    /// exactly as the fact probe stringifies its own key (same encoding both sides).
    membership: std::collections::HashSet<Vec<String>>,
}

/// P3 bookkeeping for one join key while building a [`SemiJoinSet`] level: the
/// key's one subject, and its row's own-constraint result + next-hop FK value, which
/// decide membership. Every other row of the key must agree on all three, or the
/// build declines.
struct KeptChainRow {
    /// The key's parent subject term.
    subject: RdfTerm,
    /// Whether the kept row satisfies this chain pattern's own folded constraints.
    passes_own: bool,
    /// The kept row's FK value to the NEXT hop (interior levels only); `None` on the
    /// terminal level or when that FK column is null (a null FK breaks the chain).
    next_fk: Option<Vec<String>>,
}

/// A native `SUM(expr)` / `AVG(expr)` plan: the arithmetic expression and the
/// (variable, column, read-kind) of each referenced variable.
struct ExprFold {
    expr: Expression,
    var_cols: Vec<(VarId, String, DecKind)>,
}

/// A `MIN(?col)` / `MAX(?col)` fold plan. The object map materializes the
/// candidate term per non-null row via the same `materialize_object_from_batch`
/// path the FILTER fold uses (so the term — value + datatype/lang/term-type — is
/// byte-identical to the generic scan's), and the running extreme is kept by
/// `compare_bindings`. The scan column is projected at resolve time; the fold
/// materializes through `object_map`, which carries the column reference
/// internally. Admitted only for numeric/temporal plain-literal columns
/// (`minmax_admissible_datatype` + a `TermType::Literal`, no-lang gate).
struct MinMaxFold {
    object_map: ObjectMap,
    is_max: bool,
}

/// Per-row FILTER evaluation plan. The filter expression is evaluated through the
/// engine's own evaluator (`PreparedBoolExpression`) against a `BindingRow` built
/// from the referenced object columns, so semantics are identical to the normal
/// FILTER operator — only the subject and unreferenced columns are skipped.
struct FilterPlan {
    prepared: PreparedBoolExpression,
    /// Object maps for the referenced variables, aligned with `eval_vars`.
    eval_objmaps: Vec<ObjectMap>,
    /// The referenced variables (the `BindingRow` schema), aligned with the
    /// object maps.
    eval_vars: Arc<[VarId]>,
    encoder: LiteralEncoder,
    /// The expression as comparisons of single columns with constants, when
    /// it is nothing but those: where each is exactly a test on the column's
    /// cells ([`CellFilter`]), no term is built to evaluate it.
    comparisons: Option<Vec<crate::r2rml::ScanFilter>>,
}

/// A FILTER as tests on the cells of one batch, for the batches whose columns
/// are of types the tests are the comparisons on.
struct CellFilter<'b>(Vec<(&'b Column, crate::r2rml::cells::CellTest)>);

impl<'b> CellFilter<'b> {
    fn of(plan: &FilterPlan, batch: &'b ColumnBatch) -> Option<Self> {
        let mut tests = Vec::new();
        for comparison in plan.comparisons.as_ref()? {
            let column = batch.column_by_name(&comparison.column)?;
            let on_cells = crate::r2rml::cells::on_cells(
                column.field_type(),
                comparison.datatype.as_deref(),
                comparison.op,
                &comparison.value,
            )
            .filter(|on_cells| on_cells.exact)?;
            tests.extend(on_cells.tests.into_iter().map(|test| (column, test)));
        }
        Some(Self(tests))
    }

    fn passes(&self, row: usize) -> Result<bool> {
        for (column, test) in &self.0 {
            match test.passes(column, row) {
                Some(true) => {}
                Some(false) => return Ok(false),
                None => {
                    return Err(QueryError::Internal(
                        "a cell test met a column of another type".to_string(),
                    ))
                }
            }
        }
        Ok(true)
    }
}

/// Routing stamp site: a fused aggregate evaluated its FILTER on cells.
pub const FUSED_CELL_FILTER_SITE: &str = "fused_aggregate_cell_filter";

/// Routing stamp site: a COUNT of the rows equal to given values was asked of
/// the provider's row count.
pub const FUSED_COUNT_WHERE_SITE: &str = "fused_aggregate_count_where";

/// Fused R2RML aggregate operator. Folds COUNT/SUM/AVG aggregates straight from
/// column batches; falls back to the normal pipeline when its soundness gates
/// fail.
pub struct FusedR2rmlAggregateOperator {
    graph_iri: Arc<str>,
    inner_patterns: Vec<Pattern>,
    filter: Option<Expression>,
    agg_binds: Vec<(VarId, Expression)>,
    group_by: Vec<VarId>,
    aggregates: Vec<(VarId, AggregateFn)>,
    /// Output schema: GROUP BY key vars followed by aggregate output vars.
    schema: Arc<[VarId]>,
    fallback: BoxedOperator,
    resolved: Option<Resolved>,
    use_fallback: bool,
    state: OperatorState,
    done: bool,
    /// Output-bounding: after the one-shot scan+fold, a GROUP BY rollup's finalized
    /// rows are emitted in bounded batches across `next_batch` calls rather than as one
    /// giant batch — so a high-cardinality rollup (crt_highcard's 259k groups) never
    /// materializes its whole output at once. Each chunk pops from the BACK (group
    /// order is unspecified — a wrapping Sort applies any ORDER BY), so the drained
    /// key + accumulators are freed incrementally, not held to the last row. `None`
    /// until the fold completes and there is more than one bounded chunk to emit; when
    /// the switch is off (or the result fits one chunk) the single-batch path is taken
    /// and this stays `None`.
    pending_rows: Option<Vec<(Vec<GKey>, Vec<Acc>)>>,
    /// N1/N2/P3 kill switches, resolved from env ONCE at CONSTRUCTION (id=3717339910,
    /// id=3717398054). Not a process-wide `OnceLock` and not read per-call: a per-operator
    /// field is what lets a test flip a switch by SETTING THE FIELD instead of mutating
    /// process env. `std::env::set_var`/`remove_var` race the env reads on parallel test
    /// threads (libc-level UB; `set_var` is `unsafe` in edition 2024). Each defaults ON
    /// unless its env var holds a falsy spelling (`0`/`false`/`off`/`no`), via
    /// [`crate::r2rml::env_switch_enabled`]. `multifact_gen` (`FLUREE_FUSED_R2RML_MULTIFACT_GEN`)
    /// now adopts this same pattern (Phase 2): it is threaded into the static
    /// [`Self::decompose_branching_star`] as a bool argument (a static fn cannot read a
    /// field), replacing the `cfg(test)` uncached env read + the `GEN_ENV_LOCK` band-aid.
    vector_fold: bool,
    output_bound: bool,
    multifact: bool,
    /// Generality kill switch (`FLUREE_FUSED_R2RML_MULTIFACT_GEN`, default **on**). Gates
    /// ONLY the multi-fact generality WIDENING beyond #1582's exactly-one-of-each cut —
    /// the K≥2 semi-join admission (S1, in `decompose_branching_star`) and the ≥2 ref-IRI
    /// group-key admission (S2, at the group-key resolver). OFF restores #1582's behavior
    /// byte-for-byte: a K=1 branching star and a single ref-IRI group key still fuse; a
    /// K≥2 or ≥2-ref shape declines to the generic pipeline. Rides ON TOP of `multifact`
    /// and `FLUREE_FUSED_R2RML_AGG_JOIN`, which remain independently killable underneath.
    multifact_gen: bool,
    /// The row order the folded table scan owes the query (see
    /// [`crate::r2rml::ScanOrder`]): deterministic unless the planner set `Any`
    /// for a query with no slice, and deterministic whenever the execution
    /// context requires it.
    scan_order: crate::r2rml::ScanOrder,
}

impl FusedR2rmlAggregateOperator {
    /// Build the operator from a detected plan and the normal-pipeline fallback
    /// (built with fast paths disabled).
    pub fn new(plan: FusedAggregatePlan, fallback: BoxedOperator) -> Self {
        // Output schema: GROUP BY keys first, then aggregate outputs. Downstream
        // result formatting resolves columns by variable, so this order is safe.
        let schema: Arc<[VarId]> = plan
            .group_by
            .iter()
            .copied()
            .chain(plan.aggregates.iter().map(|(v, _)| *v))
            .collect();
        Self {
            graph_iri: plan.graph_iri,
            inner_patterns: plan.inner_patterns,
            filter: plan.filter,
            agg_binds: plan.agg_binds,
            group_by: plan.group_by,
            aggregates: plan.aggregates,
            schema,
            fallback,
            resolved: None,
            use_fallback: false,
            state: OperatorState::Created,
            done: false,
            pending_rows: None,
            vector_fold: crate::r2rml::env_switch_enabled("FLUREE_FUSED_VECTOR_FOLD"),
            output_bound: crate::r2rml::env_switch_enabled("FLUREE_FUSED_R2RML_OUTPUT_BOUND"),
            multifact: crate::r2rml::env_switch_enabled("FLUREE_FUSED_R2RML_MULTIFACT"),
            multifact_gen: crate::r2rml::env_switch_enabled("FLUREE_FUSED_R2RML_MULTIFACT_GEN"),
            scan_order: crate::r2rml::ScanOrder::Deterministic,
        }
    }

    /// Set the row order the folded table scan owes the query (the planner's
    /// `PlanningContext::scan_order`).
    pub fn with_scan_order(mut self, order: crate::r2rml::ScanOrder) -> Self {
        self.scan_order = order;
        self
    }

    /// Resolve the predicate IRI a pattern object variable is bound by.
    fn predicate_for_var(pattern: &R2rmlPattern, var: VarId) -> Option<&str> {
        if Some(var) == pattern.object_var {
            pattern.predicate_filter.as_deref()
        } else {
            pattern
                .star_bindings
                .iter()
                .find(|(_, v)| *v == var)
                .map(|(p, _)| p.as_str())
        }
    }

    /// W4-2 gate Q1: route each GROUP BY var to its SINGLE source pattern in the
    /// `fact → dim1 → … → dimk` chain, preserving SPARQL order. For each var,
    /// `predicate_for_var` must match in EXACTLY ONE participating pattern:
    /// - 0 matches → the var is not bound as a scalar object anywhere on the chain
    ///   → decline (`None`);
    /// - ≥2 matches → the var is an object in two patterns, i.e. a cross-source
    ///   value-equality the single-scan fold cannot enforce (it would produce
    ///   different groups than the materialized inner join) → decline;
    /// - exactly one → that pattern is the source.
    ///
    /// v1 admits a source that is the FACT (chain index 0) or the TERMINAL dim
    /// (last index) only. An INTERIOR-dim source declines: the interior FK→GKey
    /// composition relays only the terminal dim's group attrs, so an interior
    /// group attr is not carried (a sound, decline-only follow-on). Returns the
    /// per-var source chain-index, or `None` to decline the whole fuse.
    fn route_group_key_sources(chain: &[&R2rmlPattern], group_by: &[VarId]) -> Option<Vec<usize>> {
        let last = chain.len().checked_sub(1)?;
        let mut out = Vec::with_capacity(group_by.len());
        for gv in group_by {
            let mut src: Option<usize> = None;
            for (i, p) in chain.iter().enumerate() {
                if Self::predicate_for_var(p, *gv).is_some() {
                    if src.is_some() {
                        return None; // ≥2 sources: cross-source equality
                    }
                    src = Some(i);
                }
            }
            let src = src?; // 0 sources: not a scalar object on the chain
            if src != 0 && src != last {
                return None; // interior-dim group key: v1 declines
            }
            out.push(src);
        }
        Some(out)
    }

    /// W4-2 + S2: assemble the composite group key for one fact row, interleaving
    /// fact-inline positions (`key_at` on the scanned fact batch) with dim-resolved
    /// positions (a probed FK→GKey slice) in SPARQL order per `plan`. A NULL in ANY
    /// position — a null fact key column OR a null dim gkey — drops the row (`None`), the
    /// BGP unbound-object semantics, symmetric across both sources and matching the
    /// materialize path's row-drop. `dim_probes[r]` is resolver `r`'s probed value
    /// (already existence-checked by the caller); a `Dim` slot with no resolver value
    /// drops defensively.
    fn assemble_group_key(
        plan: &[KeySource],
        group_cols: &[GroupCol],
        key_cols: &[Option<KeyColumn<'_>>],
        dim_probes: &[&[GKey]],
        row: usize,
    ) -> Option<Vec<GKey>> {
        let mut key = Vec::with_capacity(plan.len());
        for (pos, slot) in plan.iter().enumerate() {
            let k = match slot {
                KeySource::Fact => group_cols[pos].key_at(key_cols[pos].as_ref(), row),
                KeySource::Dim { resolver, slot } => dim_probes.get(*resolver)?.get(*slot)?.clone(),
            };
            if matches!(k, GKey::Null) {
                return None;
            }
            key.push(k);
        }
        Some(key)
    }

    /// P3 + S1: a fact row survives the branching-star's SEMI-JOIN branches iff it is a
    /// member of EVERY set (AND — one membership set per semi-join branch). Returns
    /// `false` on the first branch whose fact-side FK is null (no branch triple ⇒ inner
    /// join drops the row) or whose stringified FK value is not in that branch's
    /// membership. Empty `sets` ⇒ `true` (the single-table /
    /// pure-linear path, a no-op byte-identical to pre-P3). Each set is probed with the
    /// same stringification the membership build used, so both sides encode the join
    /// value identically. `fk_scratch` is the caller's reused per-batch buffer — filled
    /// per set via [`fill_join_key_from_batch`] and probed as a borrowed slice, so no
    /// owned key `Vec` is allocated per fact row per set (id=3717398040).
    fn row_passes_semi_joins(
        sets: &[SemiJoinSet],
        batch: &ColumnBatch,
        row: usize,
        fk_scratch: &mut Vec<String>,
    ) -> bool {
        for sj in sets {
            if !fill_join_key_from_batch(&sj.fact_fk_cols, batch, row, fk_scratch) {
                return false; // null FK ⇒ no branch triple ⇒ inner-join drop
            }
            if !sj.membership.contains(fk_scratch.as_slice()) {
                return false;
            }
        }
        true
    }

    /// Resolve the single scalar column (and its declared datatype) a variable's
    /// predicate maps to, or `None` (gate fail) for a RefObjectMap join, a
    /// multi-valued predicate, or a non-column object map.
    fn scalar_column_for_var(
        pattern: &R2rmlPattern,
        tm: &TriplesMap,
        var: VarId,
    ) -> Option<(String, Option<String>)> {
        let pred = Self::predicate_for_var(pattern, var)?;
        let mut poms = tm
            .predicate_object_maps
            .iter()
            .filter(|pom| pom.predicate_map.as_constant() == Some(pred));
        let (Some(pom), None) = (poms.next(), poms.next()) else {
            return None; // missing or multi-valued predicate
        };
        match &pom.object_map {
            ObjectMap::Column {
                column, datatype, ..
            } => Some((column.clone(), datatype.clone())),
            _ => None, // RefObjectMap / Template / Constant
        }
    }

    /// P2a: resolve a variable's predicate to a single RefObjectMap object and its
    /// parent TriplesMap, or `None` (not a ref, missing/multi-valued predicate, or
    /// an unresolvable parent). This is the RefObjectMap twin of
    /// `scalar_column_for_var` — a GROUP BY key like `?c` bound as `edw:customer`
    /// (the referenced customer IRI) resolves here, not there. The group-key admission
    /// folds on the parent SUBJECT IRI (minted once per parent row at resolve, exactly
    /// as `build_parent_lookup` does on the generic path), so the fused key is
    /// byte-identical to the materialized `?c` binding.
    fn ref_object_map_for_var<'m>(
        pattern: &R2rmlPattern,
        tm: &'m TriplesMap,
        var: VarId,
        mapping: &'m CompiledR2rmlMapping,
    ) -> Option<(&'m RefObjectMap, &'m TriplesMap)> {
        let pred = Self::predicate_for_var(pattern, var)?;
        let mut poms = tm
            .predicate_object_maps
            .iter()
            .filter(|pom| pom.predicate_map.as_constant() == Some(pred));
        let (Some(pom), None) = (poms.next(), poms.next()) else {
            return None; // missing or multi-valued predicate
        };
        let ObjectMap::RefObjectMap(rom) = &pom.object_map else {
            return None; // a Column / Template / Constant object, not a ref
        };
        let parent = mapping.triples_maps.get(&rom.parent_triples_map)?;
        Some((rom, parent))
    }

    /// Q2 admission gate: a group-key column may be fused only when its object map
    /// produces a PLAIN LITERAL — `TermType::Literal` and no language tag. A
    /// language-tagged (`rdf:langString`) or IRI-/blank-node-typed column
    /// materializes a term whose datatype/lang/term-type the fused fold's
    /// `xsd:string` default would mis-encode, so the grouped key would disagree
    /// with the generic materialize path. `scalar_column_for_var` discards these
    /// two fields (the `..`), so this checks them directly. Decline-only.
    fn group_key_col_is_plain_literal(pattern: &R2rmlPattern, tm: &TriplesMap, var: VarId) -> bool {
        let Some(pred) = Self::predicate_for_var(pattern, var) else {
            return false;
        };
        let mut poms = tm
            .predicate_object_maps
            .iter()
            .filter(|pom| pom.predicate_map.as_constant() == Some(pred));
        let (Some(pom), None) = (poms.next(), poms.next()) else {
            return false;
        };
        matches!(
            &pom.object_map,
            ObjectMap::Column {
                language: None,
                term_type: TermType::Literal,
                ..
            }
        )
    }

    /// Resolve the (single, scalar-column) object map a variable's predicate maps
    /// to, for materializing the variable's value during FILTER evaluation.
    fn object_map_for_var(
        pattern: &R2rmlPattern,
        tm: &TriplesMap,
        var: VarId,
    ) -> Option<ObjectMap> {
        let pred = Self::predicate_for_var(pattern, var)?;
        let mut poms = tm
            .predicate_object_maps
            .iter()
            .filter(|pom| pom.predicate_map.as_constant() == Some(pred));
        let (Some(pom), None) = (poms.next(), poms.next()) else {
            return None;
        };
        match &pom.object_map {
            ObjectMap::Column { .. } => Some(pom.object_map.clone()),
            _ => None,
        }
    }

    /// Build the per-row FILTER evaluation plan for `expr` over ONE pattern /
    /// TriplesMap: resolve every referenced variable to its scalar-column object
    /// map (projecting the column so the scan carries it), prepare the boolean
    /// expression, and build the term encoder from this TriplesMap's datatype
    /// annotations. Returns `None` — i.e. DECLINE the fuse — when any referenced
    /// variable does not resolve to a scalar column on this pattern: a
    /// `RefObjectMap` FK object, a template/constant object, a multi-valued
    /// predicate, or a var bound on a different pattern (`object_map_for_var`
    /// already encodes each of these declines).
    ///
    /// This is the exact construction the single-table `resolve_at_open` used
    /// inline, extracted so the fused JOIN path (FAMILY-C) reuses it VERBATIM. A
    /// fused filter is therefore byte-parity with the materialized `FilterOperator`
    /// by construction: both evaluate the SAME `PreparedBoolExpression` through
    /// `eval_to_bool_non_strict` (`next_batch` for the fact fold,
    /// `row_passes_filter_plan` for a dim fold, `filter.rs` for the materialized
    /// operator), and a demotable expression error yields `false` (row excluded)
    /// in all three.
    fn build_filter_plan(
        pattern: &R2rmlPattern,
        tm: &TriplesMap,
        expr: &Expression,
        ctx: &ExecutionContext<'_>,
        projection: &mut Vec<String>,
    ) -> Option<FilterPlan> {
        let eval_vars = expr.referenced_vars();
        let mut eval_objmaps = Vec::with_capacity(eval_vars.len());
        for v in &eval_vars {
            let om = Self::object_map_for_var(pattern, tm, *v)?;
            for col in om.referenced_columns() {
                projection.push(col.to_string());
            }
            eval_objmaps.push(om);
        }
        let mut compared = Vec::new();
        let comparisons = super::rewrite::collect_pushdowns(expr, &mut compared)
            .then(|| {
                compared
                    .into_iter()
                    .map(|(var, op, value)| {
                        let pushdown = crate::ir::adapters::ScanPushdown { var, op, value };
                        super::operator::comparison_scan_filter(pattern, tm, &pushdown)
                    })
                    .collect::<Option<Vec<_>>>()
            })
            .flatten();
        Some(FilterPlan {
            prepared: PreparedBoolExpression::new(expr.clone()),
            eval_objmaps,
            eval_vars: Arc::from(eval_vars),
            encoder: LiteralEncoder::build(tm, ctx.active_snapshot),
            comparisons,
        })
    }

    /// A fold's row conditions as equalities on cells ([`equal_cell`]), where
    /// they are nothing else: the rows they keep are then exactly the rows
    /// whose cells equal the values. `None` where a condition is anything
    /// more, or its predicate has more than the one column to match by.
    fn counted_where(
        pattern: &R2rmlPattern,
        tm: &TriplesMap,
        constraints: &[ResolvedConstraint],
        filter: Option<&Expression>,
    ) -> Option<Vec<crate::r2rml::ScanFilter>> {
        let mut equal = Vec::new();
        for constraint in constraints {
            let predicate = constraint.pom.predicate_map.as_constant()?;
            let mapped = tm
                .predicate_object_maps
                .iter()
                .filter(|pom| pom.predicate_map.as_constant() == Some(predicate))
                .count();
            let ObjectConstant::Scalar(value) = &constraint.constant else {
                return None;
            };
            let object_map = &constraint.pom.object_map;
            let value = super::operator::coerce_scalar_for_pushdown(value, object_map)
                .filter(|_| mapped == 1)?;
            equal.push(equal_cell(object_map, &value, Equality::OfText)?);
        }
        if let Some(expr) = filter {
            let mut compared = Vec::new();
            if !super::rewrite::collect_pushdowns(expr, &mut compared) {
                return None;
            }
            for (var, op, value) in compared {
                if op != crate::r2rml::ScanCmpOp::Eq {
                    return None;
                }
                let object_map = Self::object_map_for_var(pattern, tm, var)?;
                equal.push(equal_cell(&object_map, &value, Equality::OfValues)?);
            }
        }
        Some(equal)
    }

    /// The filters a scan of `pattern`'s table takes for a fold with `filter`
    /// on that table. A fold takes its FILTER from the query rather than from
    /// the rewrite, so the comparisons the rewrite would have attached to the
    /// pattern are collected here.
    fn fold_scan_filters(
        pattern: &R2rmlPattern,
        tm: &TriplesMap,
        filter: Option<&Expression>,
    ) -> Vec<crate::r2rml::ScanFilter> {
        let mut pushing = pattern.clone();
        if let Some(expr) = filter {
            let mut comparisons = Vec::new();
            super::rewrite::collect_pushdowns(expr, &mut comparisons);
            pushing.scan_filters.extend(
                comparisons
                    .into_iter()
                    .map(|(var, op, value)| crate::ir::adapters::ScanPushdown { var, op, value }),
            );
        }
        super::operator::pattern_scan_filters(&pushing, tm)
    }

    /// Resolve the single TriplesMap for the rewritten pattern, requiring exactly
    /// one (explicit IRI, or an unambiguous class/predicate match).
    /// The columns identifying a solution of `patterns`, when the fold can
    /// fold each solution once by reading them raw: one pattern over one
    /// candidate map, no folded constraints from other patterns (a constraint
    /// checked against its own row would miss a subject that holds it on
    /// another), no projected predicate or type, a subject minted by an
    /// injective IRI template, and an object (when the pattern binds one) read
    /// from a column whose coercion keeps distinct values distinct. `None`
    /// otherwise: the fold declines.
    fn fold_dedupe_plan(
        patterns: &[Pattern],
        mapping: &CompiledR2rmlMapping,
    ) -> Option<FoldDedupe> {
        let [Pattern::R2rml(p)] = patterns else {
            return None;
        };
        if !p.star_bindings.is_empty()
            || !p.star_constraints.is_empty()
            || p.predicate_var.is_some()
            || p.type_var.is_some()
            || p.subject_constant.is_some()
        {
            return None;
        }
        let maps = crate::r2rml::set_semantics::candidate_maps(p, mapping);
        let [tm] = maps.as_slice() else {
            return None;
        };
        if !crate::r2rml::set_semantics::emits_distinct_for(p, tm) {
            return None;
        }
        let sm = &tm.subject_map;
        if sm.constant.is_some() || sm.column.is_some() || sm.term_type != TermType::Iri {
            return None;
        }
        let template = sm.template.as_deref()?;
        if !fluree_db_r2rml::materialize::template_is_injective(template) {
            return None;
        }
        let mut columns: Vec<(String, RawTerm)> = extract_template_columns(template)
            .into_iter()
            .map(|c| (c, RawTerm::Rendered))
            .collect();
        if p.object_var.is_some() {
            let predicate = p.predicate_filter.as_deref()?;
            match tm.object_map_for(predicate)? {
                ObjectMap::Column {
                    column,
                    datatype,
                    language,
                    ..
                } => {
                    let raw = RawTerm::of_object(datatype.as_deref(), language.as_deref())?;
                    columns.push((column.clone(), raw));
                }
                _ => return None,
            }
        }
        Some(FoldDedupe { columns })
    }

    fn resolve_triples_map<'m>(
        pattern: &R2rmlPattern,
        mapping: &'m CompiledR2rmlMapping,
    ) -> Option<&'m TriplesMap> {
        if let Some(ref iri) = pattern.triples_map_iri {
            return mapping.triples_maps.get(iri);
        }
        let mut matches = mapping.triples_maps.values().filter(|tm| {
            if let Some(ref class_filter) = pattern.class_filter {
                if !tm.classes().contains(class_filter) {
                    return false;
                }
            }
            if let Some(ref pred) = pattern.predicate_filter {
                if !tm
                    .predicate_object_maps
                    .iter()
                    .any(|pom| pom.predicate_map.as_constant() == Some(pred.as_str()))
                {
                    return false;
                }
            }
            true
        });
        match (matches.next(), matches.next()) {
            (Some(tm), None) => Some(tm),
            _ => None,
        }
    }

    /// Output-bounding: emit the next bounded chunk of `pending_rows`, finalizing up to
    /// `OUTPUT_BOUND_ROWS` groups per call. Rows are POPPED from the back, so each
    /// group's key + accumulators are freed as it is finalized (peak output-side memory
    /// = one chunk, not the whole result). Group order is unspecified (a wrapping Sort
    /// applies any ORDER BY), so back-to-front drain is sound. Sets `done` once drained.
    /// Corollary (id=3717339912): a bare `LIMIT` with NO `ORDER BY` may therefore return
    /// a DIFFERENT set of rows with output-bounding on vs off (the two drains yield the
    /// groups in opposite order, and LIMIT keeps a prefix) — permitted, since SPARQL
    /// leaves the row order of an unsorted result unspecified.
    fn emit_pending_chunk(&mut self) -> Result<Option<Batch>> {
        let resolved = self
            .resolved
            .as_ref()
            .ok_or_else(|| QueryError::Internal("fused aggregate not resolved".to_string()))?;
        let gcols = &resolved.group_cols;
        let folds = &resolved.folds;
        let num_cols = gcols.len() + folds.len();
        let rows = self
            .pending_rows
            .as_mut()
            .ok_or_else(|| QueryError::Internal("no pending fused output".to_string()))?;
        let take = OUTPUT_BOUND_ROWS.min(rows.len());
        let mut out: Vec<Vec<Binding>> = (0..num_cols).map(|_| Vec::with_capacity(take)).collect();
        for _ in 0..take {
            let (key, accs) = rows.pop().expect("take <= rows.len()");
            for (i, g) in gcols.iter().enumerate() {
                out[i].push(g.binding(&key[i]));
            }
            for (j, acc) in accs.into_iter().enumerate() {
                out[gcols.len() + j].push(acc.finalize());
            }
            // `key` + `accs` drop here — this group's memory is freed before the next.
        }
        if rows.is_empty() {
            self.pending_rows = None;
            self.done = true;
            self.state = OperatorState::Exhausted;
        }
        Ok(Some(Batch::new(Arc::clone(&self.schema), out)?))
    }
}

#[async_trait]
impl Operator for FusedR2rmlAggregateOperator {
    fn plan_children(&self) -> Vec<crate::plan_node::PlanChild<'_>> {
        vec![crate::plan_node::PlanChild::child(self.fallback.as_ref())]
    }
    fn children_mut(&mut self) -> Vec<&mut crate::operator::BoxedOperator> {
        vec![&mut self.fallback]
    }

    fn schema(&self) -> &[VarId] {
        &self.schema
    }

    async fn open(&mut self, ctx: &ExecutionContext<'_>) -> Result<()> {
        // A view policy filters rows in the scan operator (`r2rml::policy`);
        // folding straight from column batches would bypass it, so the fused
        // path declines and the fallback pipeline enforces it.
        self.resolved = if ctx.allow_unfiltered() {
            self.resolve_at_open(ctx).await?
        } else {
            None
        };
        use crate::fast_path_outcome::{stamp_fast_path, FastPathFallback, FastPathOutcome};
        if self.resolved.is_none() {
            tracing::debug!("fused R2RML aggregate: gates failed, using fallback pipeline");
            stamp_fast_path(
                FUSED_R2RML_AGGREGATE_SITE,
                FastPathOutcome::Fallback(FastPathFallback::GateDeclined),
            );
            self.use_fallback = true;
            self.fallback.open(ctx).await?;
        } else {
            tracing::debug!(
                aggs = self.aggregates.len(),
                "fused R2RML aggregate: folding from column batches"
            );
            stamp_fast_path(FUSED_R2RML_AGGREGATE_SITE, FastPathOutcome::Proceed);
            if self.resolved.as_ref().is_some_and(|r| r.dedupe.is_some()) {
                stamp_fast_path(FUSED_R2RML_AGGREGATE_DEDUPE_SITE, FastPathOutcome::Proceed);
            }
        }
        self.state = OperatorState::Open;
        Ok(())
    }

    async fn next_batch(&mut self, ctx: &ExecutionContext<'_>) -> Result<Option<Batch>> {
        if self.use_fallback {
            return self.fallback.next_batch(ctx).await;
        }
        if self.done || self.state == OperatorState::Exhausted {
            return Ok(None);
        }
        // Output-bounding: a prior call built the full rollup and emitted the first
        // bounded chunk; this call emits the next one (freeing its rows) until drained.
        if self.pending_rows.is_some() {
            return self.emit_pending_chunk();
        }
        let resolved = self
            .resolved
            .as_ref()
            .ok_or_else(|| QueryError::Internal("fused aggregate not resolved".to_string()))?;

        let table_provider = ctx.r2rml_table_provider.ok_or_else(|| {
            QueryError::InvalidQuery("R2RML table provider not configured".to_string())
        })?;
        let as_of_t = if ctx.explicit_dataset().is_some() {
            None
        } else {
            Some(ctx.to_t)
        };

        // COUNT(*) manifest shortcut: a bare COUNT — exactly one CountRows fold,
        // no GROUP BY, no FILTER — can be answered from the Iceberg manifest
        // record_count sum instead of decoding every data file, WHEN the provider
        // can prove the manifest count equals a full scan: no delete manifests,
        // and every subject/object validity column provably zero-null. Otherwise
        // `table_row_count` returns None and the scan below runs (delete/null-
        // correct). Gated by the same `FLUREE_FUSED_R2RML_AGG` kill switch as the
        // whole fused path (a disabled switch fails detection, so this is never
        // reached). The emitted binding is byte-identical to the scan+fold result
        // (`Acc::Count(n).finalize()`).
        // The manifest counts rows, so it answers only where every row is a
        // distinct solution.
        let counted_where = resolved
            .counted_where
            .as_deref()
            .filter(|_| resolved.dedupe.is_none())
            .filter(|equal| {
                count_shortcut_eligible(Some(equal), &resolved.group_cols, &resolved.folds)
            });
        if let Some(equal) = counted_where {
            let gs = resolved.pattern.graph_source_id.clone();
            let table = resolved.table_name.clone();
            let non_null_cols = resolved.count_non_null_cols.clone();
            let counted = table_provider
                .table_row_count(&gs, &table, &non_null_cols, equal, as_of_t)
                .await?;
            if !equal.is_empty() {
                stamp_fast_path(
                    FUSED_COUNT_WHERE_SITE,
                    match counted {
                        Some(_) => FastPathOutcome::Proceed,
                        None => FastPathOutcome::Fallback(FastPathFallback::GateDeclined),
                    },
                );
            }
            if let Some(n) = counted {
                self.done = true;
                self.state = OperatorState::Exhausted;
                let count = Acc::Count(n).finalize();
                return Ok(Some(Batch::new(
                    Arc::clone(&self.schema),
                    vec![vec![count]],
                )?));
            }
        }

        let scan_order = if resolved.answer_ignores_row_order() {
            crate::r2rml::ScanOrder::Any
        } else if ctx.deterministic_scans {
            crate::r2rml::ScanOrder::Deterministic
        } else {
            self.scan_order
        };
        let mut stream = table_provider
            .scan_table_ordered(
                &resolved.pattern.graph_source_id,
                &resolved.table_name,
                &resolved.projection,
                &resolved.scan_filters,
                None,
                as_of_t,
                scan_order,
                &super::operator::scan_memory(ctx),
            )
            .await?;

        let folds = &resolved.folds;
        let gcols = &resolved.group_cols;

        // Each row is gated by the R2RML star's row-validity (subject + object
        // columns non-null) and the optional FILTER, then folded. Implicit
        // aggregation uses a single flat accumulator set (no per-row hashing);
        // GROUP BY keys one set per group. An exact i128 sum that would overflow
        // sets `overflowed` and the whole query re-runs on the exact pipeline.
        let mut implicit: Vec<Acc> = folds.iter().map(Acc::for_fold).collect();
        // N1 vector fold (default): `dict` interns the composite group key to a dense
        // id; `group_accs[id]` holds that group's typed accumulators. A `HashTable`
        // (not `HashMap`) so BOTH probe and resize-rehash go through `gkeys_hash` —
        // the borrowed probe hash and the owned rehash hash are the SAME function, so
        // a table grow cannot re-bucket a key away from its probe (the split-group
        // bug a plain `HashMap` + `insert_hashed_nocheck` hits on resize). `groups`
        // is the OFF-path (`FLUREE_FUSED_VECTOR_FOLD=0`) byte-identical owned-key map.
        let vfold = self.vector_fold;
        let mut dict: hashbrown::HashTable<(Vec<GKey>, u32)> = hashbrown::HashTable::new();
        let mut group_accs: Vec<Vec<Acc>> = Vec::new();
        // Fx, not std's per-instance random hasher: the groups are emitted in
        // this map's iteration order, which a LIMIT/OFFSET over a GROUP BY with no
        // ORDER BY pages through, so it must not vary between executions.
        let mut groups: rustc_hash::FxHashMap<Vec<GKey>, Vec<Acc>> =
            rustc_hash::FxHashMap::default();
        let mut overflowed = false;
        // Set semantics over a map that can mint a solution from several rows:
        // the solutions folded so far, as their identifying columns' raw bytes
        // (exact: `FoldDedupe`), each charged to the query budget. A column of
        // a type whose raw bytes do not tell its terms apart hands the query to
        // the generic pipeline, like an overflow.
        let mut fold_seen = crate::r2rml::set_semantics::ArenaSet::new();
        let fold_hasher = rustc_hash::FxBuildHasher;
        let mut fold_scratch: Vec<u8> = Vec::new();
        let mut stamped = false;
        'scan: while let Some(batch) = stream.next().await {
            // Checkpoint per fused-aggregate scan batch (deadline + memory budget): a
            // deadline/abort stops a large fused rollup mid-sweep, and a high-cardinality
            // GROUP BY whose `groups` map crossed the budget on a prior batch aborts
            // typed before OOM.
            ctx.checkpoint()?;
            let batch = batch?;
            let dedupe_cols: Option<Vec<&Column>> = match &resolved.dedupe {
                None => None,
                Some(dedupe) => {
                    let mut cols = Vec::with_capacity(dedupe.columns.len());
                    for (name, raw) in &dedupe.columns {
                        match batch.column_by_name(name) {
                            Some(col) if raw.exact_for(col) => cols.push(col),
                            _ => {
                                overflowed = true;
                                break 'scan;
                            }
                        }
                    }
                    Some(cols)
                }
            };
            let groups_before = if vfold {
                group_accs.len()
            } else {
                groups.len()
            };
            let fold_cols: Vec<Option<&Column>> = folds
                .iter()
                .map(|f| match f {
                    // MinMax materializes via its object map (handled inline below),
                    // not a bare column read.
                    Fold::CountRows | Fold::NumericExpr { .. } | Fold::MinMax { .. } => None,
                    Fold::CountColumn(c) | Fold::Numeric { column: c, .. } => {
                        batch.column_by_name(c)
                    }
                })
                .collect();
            let key_cols: Vec<Option<KeyColumn>> =
                gcols.iter().map(|g| g.key_column(&batch)).collect();
            let validity: Vec<Option<&Column>> = resolved
                .validity_cols
                .iter()
                .map(|c| batch.column_by_name(c))
                .collect();
            // Pre-resolve each expression aggregate's variable columns once.
            let expr_cols: Vec<Vec<Option<&Column>>> = resolved
                .expr_folds
                .iter()
                .map(|ef| {
                    ef.var_cols
                        .iter()
                        .map(|(_, c, _)| batch.column_by_name(c))
                        .collect()
                })
                .collect();
            // N1: reused per-batch scratch for the borrowed composite key (borrows
            // this batch's columns + the resolver's dim GKeys); cleared each row so
            // its allocation is paid once per batch, not once per row.
            let mut scratch: Vec<GKeyRef> = Vec::with_capacity(gcols.len());
            // S2: reused per-batch scratch for the per-row resolver probes (one slice
            // per group resolver, borrowing that resolver's map — not `batch`); cleared
            // each row, so multi-resolver folds pay the alloc once per batch, not per row.
            let mut dim_probes: Vec<&[GKey]> = Vec::with_capacity(resolved.group_resolvers.len());
            // id=3717398040: reused per-batch scratch for the FK PROBE keys (semi-join
            // membership + group-resolver lookups). Filled per row/set/resolver and
            // probed as a borrowed slice, so the K+R per-row probes this PR introduced
            // pay no owned-`Vec` allocation — the alloc is paid once per batch. (The
            // component `String`s still allocate per fill; interning them is deferred.)
            let mut fk_scratch: Vec<String> = Vec::new();
            let resolver_keys: Vec<Option<&Column>> = resolved
                .group_resolvers
                .iter()
                .map(|resolver| {
                    resolver
                        .map
                        .integer_fact_key(&resolver.fact_fk_cols, &batch)
                })
                .collect();
            let filter_on_cells = resolved
                .filter
                .as_ref()
                .and_then(|fp| CellFilter::of(fp, &batch));
            if resolved.filter.is_some() && !std::mem::replace(&mut stamped, true) {
                stamp_fast_path(
                    FUSED_CELL_FILTER_SITE,
                    match filter_on_cells {
                        Some(_) => FastPathOutcome::Proceed,
                        None => FastPathOutcome::Fallback(FastPathFallback::GateDeclined),
                    },
                );
            }
            for row in 0..batch.num_rows {
                // Row-validity (R2RML star row-drop): the subject and every
                // predicate's object column must be non-null.
                if validity
                    .iter()
                    .any(|c| c.is_none_or(|col| col.is_null(row)))
                {
                    continue;
                }
                // E2: fact-side folded constant-object constraints (a fact flag) —
                // a fact row that fails any is dropped, the existence-filter parity
                // with the normal scan. Empty (a no-op) unless the fused join
                // carried a fact-side constraint.
                if !resolved.fact_constraints.is_empty()
                    && !Self::row_satisfies_constraints(&resolved.fact_constraints, &batch, row)?
                {
                    continue;
                }
                if let Some(fp) = &resolved.filter {
                    // The single-table and FACT-side-join filter, evaluated through the
                    // SAME `row_passes_filter_plan` the dim side uses — one filter-eval
                    // path for all three, so a fact filter is byte-parity with the dim
                    // filter and the materialized operator. A NULL/absent filter-member
                    // column EXCLUDES the row (BGP row-drop). Today `validity_cols`
                    // already null-drops these member columns before the filter runs, so
                    // this null-exclusion is unreachable here; routing through the helper
                    // makes that INVARIANT fail-safe — if a future refactor ever eroded
                    // the validity coverage, a null filter member would still exclude the
                    // row (never counted as, e.g., "not Closed") rather than leak via an
                    // Unbound. (`materialize_object_from_batch` over a scalar-column
                    // ObjectMap — all `build_filter_plan` produces — never returns Err, so
                    // this is behavior-identical to the prior inline block on every
                    // reachable input.)
                    let passes = match &filter_on_cells {
                        Some(on_cells) => on_cells.passes(row)?,
                        None => Self::row_passes_filter_plan(fp, &batch, row, ctx)?,
                    };
                    if !passes {
                        continue;
                    }
                }
                // P3 (crt_join_reorder class) + S1 (K≥2): probe EVERY SEMI-JOIN
                // membership set BEFORE resolving the group key — a fact row whose
                // root→branch FK does not resolve to a branch chain satisfying that
                // branch's constraints DROPS, the existence-semantics of the inner join.
                // With K≥2 the probes AND (a miss on ANY branch drops the row), exactly
                // as the K chained inner joins compose. Byte-identical to the generic
                // chained join because each `membership` admits only keys minting one
                // subject (a duplicate key declines the build). A null FK ⇒ no branch triple ⇒
                // drop; each set's FK child columns are also null-dropped by
                // `validity_cols`, so this probe never sees a null-FK row on the reachable
                // path. #1583: rests on each FK being single-valued (see `SemiJoinSet`).
                if !Self::row_passes_semi_joins(&resolved.semi_joins, &batch, row, &mut fk_scratch)
                {
                    continue;
                }
                // Fold each solution once: a row whose solution an earlier row
                // already yielded adds nothing to the set of triples.
                if let Some(cols) = &dedupe_cols {
                    fold_scratch.clear();
                    for col in cols {
                        put_raw_value(col, row, &mut fold_scratch);
                    }
                    let hash = fold_hasher.hash_one(fold_scratch.as_slice());
                    match fold_seen.insert_new(&fold_scratch, hash, &fold_hasher, ctx)? {
                        Some(true) => {}
                        Some(false) => continue,
                        // A key longer than the set holds: the generic
                        // pipeline answers.
                        None => {
                            overflowed = true;
                            break 'scan;
                        }
                    }
                }
                let accs: &mut Vec<Acc> = if gcols.is_empty() {
                    &mut implicit
                } else {
                    // W4-2 + S2: probe EVERY group resolver by its own FK — join
                    // existence + the dim-sourced group-key slices — then assemble the
                    // composite key by interleaving fact-inline and dim-resolved
                    // positions in SPARQL order. A null/missing FK or a
                    // dim-constraint/existence miss on ANY resolver drops the fact row
                    // here; a null in ANY key position drops it below — both the
                    // R2RML/inner-join row-drop. Empty `group_resolvers` (single-table
                    // plain-column fold) → a no-op, the key is wholly fact; for an
                    // all-fact plan over a join (empty dim subset) the single map stores
                    // `[]` per FK, so its probe is a pure existence filter. S2's multiple
                    // ref-IRI keys probe one map per key, each by its own FK — the AND of
                    // K independent inner-join existence tests.
                    dim_probes.clear();
                    let mut resolver_miss = false;
                    for (resolver, integer) in resolved.group_resolvers.iter().zip(&resolver_keys) {
                        // id=3717398040: an integer key is read from its cell; any
                        // other fills the reused scratch and is probed as a borrowed
                        // slice — no owned key `Vec` per fact row per resolver.
                        match resolver.map.probe(
                            *integer,
                            &resolver.fact_fk_cols,
                            &batch,
                            row,
                            &mut fk_scratch,
                        ) {
                            Some(gk) => dim_probes.push(gk),
                            None => {
                                resolver_miss = true;
                                break;
                            }
                        }
                    }
                    if resolver_miss {
                        continue;
                    }
                    if vfold {
                        // N1: assemble the composite key BORROWED into the reused
                        // scratch — no per-row `String` clone / `Vec<GKey>` alloc.
                        // A null in ANY position drops the row (same rule as
                        // `assemble_group_key`). Probe the dense dict by hash; clone
                        // to an owned key only when a NEW group is inserted.
                        scratch.clear();
                        let mut dropped = false;
                        for (pos, slot) in resolved.group_key_plan.iter().enumerate() {
                            let comp = match slot {
                                KeySource::Fact => {
                                    gcols[pos].key_ref_at(key_cols[pos].as_ref(), row)
                                }
                                KeySource::Dim { resolver, slot } => dim_probes
                                    .get(*resolver)
                                    .and_then(|g| g.get(*slot))
                                    .and_then(GKeyRef::from_owned),
                            };
                            match comp {
                                Some(c) => scratch.push(c),
                                None => {
                                    dropped = true;
                                    break;
                                }
                            }
                        }
                        if dropped {
                            continue;
                        }
                        let hash = hash_key_refs(&scratch);
                        let id = match dict.entry(
                            hash,
                            |(k, _)| {
                                k.len() == scratch.len()
                                    && scratch.iter().zip(k).all(|(r, o)| r.eq_owned(o))
                            },
                            |(k, _)| gkeys_hash(k),
                        ) {
                            hashbrown::hash_table::Entry::Occupied(o) => o.get().1,
                            hashbrown::hash_table::Entry::Vacant(v) => {
                                // id=3717339911: the dense group id is a u32. Past
                                // u32::MAX groups the cast would silently wrap and corrupt
                                // accumulators; assert the invariant (the memory-budget
                                // checkpoint normally trips far earlier, but is not set on
                                // every caller/fixture path).
                                debug_assert!(
                                    group_accs.len() <= u32::MAX as usize,
                                    "fused group count exceeded u32::MAX"
                                );
                                let id = u32::try_from(group_accs.len())
                                    .expect("fused group count exceeds u32::MAX");
                                let owned: Vec<GKey> =
                                    scratch.iter().map(|r| r.to_owned_key()).collect();
                                v.insert((owned, id));
                                group_accs.push(folds.iter().map(Acc::for_fold).collect());
                                id
                            }
                        };
                        &mut group_accs[id as usize]
                    } else {
                        let Some(key) = Self::assemble_group_key(
                            &resolved.group_key_plan,
                            gcols,
                            &key_cols,
                            &dim_probes,
                            row,
                        ) else {
                            continue;
                        };
                        groups
                            .entry(key)
                            .or_insert_with(|| folds.iter().map(Acc::for_fold).collect())
                    }
                };
                for (i, fold) in folds.iter().enumerate() {
                    let ok = match fold {
                        Fold::NumericExpr { index, .. } => {
                            let ef = &resolved.expr_folds[*index];
                            let past_width =
                                ef.var_cols.iter().enumerate().any(|(k, (_, _, kind))| {
                                    past_width(expr_cols[*index][k], *kind, row)
                                });
                            // Read each referenced variable's value, then evaluate
                            // the arithmetic natively (no allocation).
                            let vars: Vec<(VarId, Option<Dec>)> = ef
                                .var_cols
                                .iter()
                                .enumerate()
                                .map(|(k, (v, _, kind))| {
                                    (*v, read_dec(expr_cols[*index][k], *kind, row))
                                })
                                .collect();
                            match (&mut accs[i], eval_dec(&ef.expr, &vars)) {
                                // An operand that is no number as its term → the
                                // generic pipeline.
                                _ if past_width => false,
                                (
                                    Acc::Expr {
                                        sum, scale, count, ..
                                    },
                                    DecEval::Val(d),
                                ) => match sum.checked_add(d.val) {
                                    Some(s) => {
                                        *sum = s;
                                        *scale = d.scale;
                                        *count += 1;
                                        true
                                    }
                                    // Sum-level i128 overflow → exact pipeline.
                                    None => false,
                                },
                                // Intermediate i128 overflow → exact pipeline
                                // (must not be confused with a null row drop).
                                (_, DecEval::Overflow) => false,
                                // Null operand → the row contributes nothing.
                                _ => true,
                            }
                        }
                        Fold::MinMax { index } => {
                            let mmf = &resolved.minmax_folds[*index];
                            // Materialize just the candidate object term (no subject,
                            // no BindingRow) exactly as the generic scan would, then
                            // keep the running extreme by `compare_bindings` — so the
                            // final `Binding` is byte-identical to `agg_min`/`agg_max`.
                            // A null/absent value materializes `None` and contributes
                            // nothing, matching those aggregates dropping `Unbound`.
                            if let (Some(encoder), Ok(Some(term))) = (
                                resolved.minmax_encoder.as_ref(),
                                materialize_object_from_batch(&mmf.object_map, &batch, row),
                            ) {
                                let cand = encoder.encode(&term);
                                if let Acc::MinMax { best } = &mut accs[i] {
                                    let replace = match &*best {
                                        Binding::Unbound => true,
                                        cur => minmax_should_replace(
                                            mmf.is_max,
                                            crate::sort::compare_bindings(&cand, cur),
                                        ),
                                    };
                                    if replace {
                                        *best = cand;
                                    }
                                }
                            }
                            true
                        }
                        _ => accs[i].update_row(fold, fold_cols[i], row),
                    };
                    if !ok {
                        overflowed = true;
                        break 'scan;
                    }
                }
            }
            // Account this batch's group growth into the query-scoped counter; the next
            // batch's checkpoint enforces the budget against the running total.
            let grown = (if vfold {
                group_accs.len()
            } else {
                groups.len()
            }) - groups_before;
            if grown > 0 {
                ctx.record_alloc(grown * crate::context::GROUP_EST_BYTES);
            }
            ctx.tracker.consume_fuel(1)?;
        }

        if resolved.dedupe.is_some() {
            tracing::debug!(
                solutions = fold_seen.len(),
                charged_bytes = fold_seen.charged(),
                peak_bytes = fold_seen.peak(),
                "fused R2RML aggregate: deduplication set released"
            );
        }
        fold_seen.release(ctx);

        // An i128 accumulator overflowed (or a deduplicated column's type has
        // no exact raw encoding): the exact answer needs the normal pipeline,
        // so run the whole query there instead (nothing has been emitted yet,
        // so this is a clean handoff).
        if overflowed {
            self.use_fallback = true;
            self.fallback.open(ctx).await?;
            return self.fallback.next_batch(ctx).await;
        }

        // An implicit aggregate is exactly one row — no output-bounding needed.
        if gcols.is_empty() {
            let columns: Vec<Vec<Binding>> =
                implicit.into_iter().map(|a| vec![a.finalize()]).collect();
            self.done = true;
            self.state = OperatorState::Exhausted;
            return Ok(Some(Batch::new(Arc::clone(&self.schema), columns)?));
        }

        // Collect the grouped rows into a drainable Vec (MOVE, no clone — GKeys and
        // accumulators are moved out of the dict/map). Group iteration order is
        // unspecified either way (a wrapping Sort applies any ORDER BY).
        let rows: Vec<(Vec<GKey>, Vec<Acc>)> = if vfold {
            dict.into_iter()
                .map(|(key, id)| (key, std::mem::take(&mut group_accs[id as usize])))
                .collect()
        } else {
            groups.into_iter().collect()
        };

        if !self.output_bound || rows.len() <= OUTPUT_BOUND_ROWS {
            // Switch off, or the whole result fits one bounded chunk: emit a single
            // batch. Byte-identical to the pre-bounding path (same rows, dict/map
            // iteration order — no reordering, since nothing is popped).
            let num_cols = gcols.len() + folds.len();
            let mut out: Vec<Vec<Binding>> = (0..num_cols).map(|_| Vec::new()).collect();
            for (key, accs) in rows {
                for (i, g) in gcols.iter().enumerate() {
                    out[i].push(g.binding(&key[i]));
                }
                for (j, acc) in accs.into_iter().enumerate() {
                    out[gcols.len() + j].push(acc.finalize());
                }
            }
            self.done = true;
            self.state = OperatorState::Exhausted;
            return Ok(Some(Batch::new(Arc::clone(&self.schema), out)?));
        }

        // Output-bounding: stash the full rollup and emit the first bounded chunk;
        // subsequent next_batch calls drain the rest (the top-of-method fast path).
        self.pending_rows = Some(rows);
        self.emit_pending_chunk()
    }

    fn close(&mut self) {
        self.fallback.close();
        self.resolved = None;
        self.pending_rows = None;
        self.state = OperatorState::Closed;
    }
}

/// E2: a folded constant-object constraint (`star_constraints`) resolved to a
/// per-row scalar-column check. The predicate's column `PredicateObjectMap` is
/// materialized per row and compared to `constant` with the normal scan's
/// primitives (parity by construction); `canon` is the constant's precomputed
/// decimal canonical (skips a per-row BigDecimal parse on an exact hit).
struct ResolvedConstraint {
    pom: PredicateObjectMap,
    constant: ObjectConstant,
    canon: Option<String>,
}

impl ResolvedConstraint {
    /// The single scan column this constraint reads. `resolve_star_constraint_checks`
    /// admits only `Column` object maps, so this is always present; it must be
    /// projected into the scan so `row_satisfies_constraints` can read it.
    fn column(&self) -> &str {
        match &self.pom.object_map {
            ObjectMap::Column { column, .. } => column,
            _ => unreachable!("only Column object maps are admitted"),
        }
    }
}

/// C5 O2 core predicate: a dataset resolves to a single data VIEW iff its
/// constituent graphs collapse to EXACTLY ONE distinct `(ledger_id, to_t, policy)`
/// tuple. `ledger_id` alone is not enough (Q1): the SAME ledger at two different
/// `to_t`s, or under two different policy enforcers, is two distinct views the
/// materialize path would union — so keying on the full tuple declines those too.
/// The deployed `FROM <gs>` shape lists the graph source as both a default and a
/// named graph at the same to_t with no policy → one view → admit. A mixed dataset
/// (a native member, a second graph source, or a second view of the same ledger)
/// yields ≥2 and is declined; an empty dataset yields 0 and is declined
/// (materialize — the safe default). Policy identity is by `Arc` pointer (two
/// distinct enforcer instances read as distinct views — conservative/decline-only,
/// never falsely admits). Pure so the guard's arithmetic is hermetic.
fn dataset_views_are_single_source<'s>(
    views: impl IntoIterator<Item = (&'s str, i64, Option<usize>)>,
) -> bool {
    let mut set: std::collections::HashSet<(&str, i64, Option<usize>)> =
        std::collections::HashSet::new();
    set.extend(views);
    set.len() == 1
}

impl FusedR2rmlAggregateOperator {
    /// C5 O2: true when the query's dataset (if any) resolves to a SINGLE data
    /// source — so the fused single-`graph_iri` scan sees every row the
    /// materialized union would. The GRAPH path (`ctx.dataset == None`) is a
    /// single graph and always single-source. In dataset (FROM) mode the deployed
    /// `FROM <gs>` shape registers the graph source as BOTH a default and a named
    /// graph (both the same `ledger_id`), so "exactly one distinct ledger_id"
    /// admits it while any genuinely mixed dataset — a native member, or a second
    /// graph source over the same class — has ≥2 distinct ledger_ids and DECLINES,
    /// because the single-source fold would otherwise UNDER-COUNT vs the
    /// `DatasetOperator` union.
    ///
    /// Whatever else the dataset holds, a fold over one named member that no
    /// view policy governs is admitted: its `GRAPH` scope reads that member
    /// alone, which is what the fold reads.
    fn dataset_is_single_source(&self, ctx: &ExecutionContext<'_>) -> bool {
        let Some(ds) = ctx.dataset else {
            return true; // single-graph GRAPH path
        };
        // The fold's graph is one named member read unfiltered: its `GRAPH`
        // scope reads that member alone, so folding the member's rows is what
        // the scope reads. A governed member is left to the scan, which
        // applies its policy.
        if ds.named_graph(&self.graph_iri).is_some()
            && matches!(
                ctx.with_active_graph(Arc::clone(&self.graph_iri))
                    .scope_policy(),
                ScopePolicy::Unrestricted
            )
        {
            return true;
        }
        // Key each constituent graph by its full (ledger_id, to_t, policy) view.
        dataset_views_are_single_source(
            ds.default_graphs()
                .iter()
                .chain(ds.named_graphs_iter().map(|(_, g)| g))
                .map(|g| {
                    (
                        g.ledger_id.as_ref(),
                        g.to_t,
                        ctx.member_policy(g).0.map(|p| Arc::as_ptr(p) as usize),
                    )
                }),
        )
    }

    /// Rewrite inner triples → R2RML at `open` and resolve column folds.
    async fn resolve_at_open(&self, ctx: &ExecutionContext<'_>) -> Result<Option<Resolved>> {
        // C5 O2 mixed-dataset guard: the fused fold reads ONLY `self.graph_iri`'s
        // single R2RML scan. Placed here it gates BOTH the single-table path and
        // the join path (which is reached by delegation below).
        if !self.dataset_is_single_source(ctx) {
            return Ok(None);
        }
        // The fold reads its graph without the graph operator or a scan, so it
        // keeps their rules for what a graph scope may read. Under an explicit
        // dataset, a graph that is not one of its named graphs reads as empty
        // (the graph operator's rule); the generic pipeline answers that.
        if ctx
            .explicit_dataset()
            .is_some_and(|ds| !ds.has_named_graph(&self.graph_iri))
        {
            return Ok(None);
        }
        // Load the compiled mapping first so the rewrite can decide whether a
        // same-subject `rdf:type` is safe to fuse into the star (see
        // `rewrite::class_fusion_is_safe`); it is then reused as the resolved
        // mapping below. A missing provider / load failure leaves `mapping` as
        // `None`, which disables fusion and, for a genuine R2RML scan, falls
        // back to the normal path.
        let as_of_t = if ctx.explicit_dataset().is_some() {
            None
        } else {
            Some(ctx.to_t)
        };
        // Only a graph that is an R2RML source has a mapping to load; for one
        // that is (the precomputed set or a probe says so), a failed load fails
        // the query instead of reading the source through the native fallback.
        // A graph loaded as a ledger graph is never probed.
        let mapping = match ctx.r2rml_provider {
            Some(provider)
                if ctx.r2rml_graph_ids.contains(self.graph_iri.as_ref())
                    || (!ctx.graph_is_native(&self.graph_iri)
                        && provider.has_r2rml_mapping(&self.graph_iri).await?) =>
            {
                Some(provider.compiled_mapping(&self.graph_iri, as_of_t).await?)
            }
            _ => None,
        };
        // The fold reads the source's columns without a scan, so it asks the
        // scan's policy gate first, in the graph scope it replaces: a source
        // reached from outside the query's dataset is refused, and a source
        // whose own policy filters its rows (which can differ from the policy
        // of the context the fold runs in) is left to the scan, which applies
        // it.
        if let Some(m) = mapping.as_deref() {
            let graph_ctx = ctx.with_active_graph(Arc::clone(&self.graph_iri));
            if crate::r2rml::policy::R2rmlPolicyGate::build(&graph_ctx, m, &self.graph_iri)
                .await?
                .is_some()
            {
                return Ok(None);
            }
        }

        // Rewrite the inner triples for this graph using the active snapshot.
        // A non-R2RML graph (or an unconvertible pattern) leaves triples
        // unconverted → fall back.
        let rr = crate::r2rml::rewrite_patterns_for_r2rml_source(
            ctx,
            &self.inner_patterns,
            &self.graph_iri,
            mapping.as_deref(),
            // Count/aggregate path never merges a projected type-var (it folds
            // scalar columns and materializes no type rows); keep the two-scan
            // rewrite so the browse merge is confined to the crawl projection path.
            false,
        )
        .await?;
        if rr.unconverted_count > 0 {
            return Ok(None);
        }
        // The fold counts and sums table rows, and the manifest COUNT counts
        // them without reading any: both answer over the graph (a set of
        // triples) only when each row the patterns read is a distinct solution.
        // Where that is not proven, a single-pattern fold can still run by
        // folding each solution once (`fold_dedupe_plan`); any other shape runs
        // on the generic pipeline, whose scans remove repeats.
        let Some(m) = mapping.as_deref() else {
            return Ok(None);
        };
        let fold_dedupe = if crate::r2rml::set_semantics::rows_are_solutions(
            ctx,
            &rr.patterns,
            &self.graph_iri,
            m,
        )
        .await?
        {
            None
        } else {
            match Self::fold_dedupe_plan(&rr.patterns, m) {
                Some(plan) => Some(plan),
                None => return Ok(None),
            }
        };
        // The single-`R2rml` shape gate below also keeps this path decline-safe
        // against non-lowered sub-scopes (`rr.unsupported`): a surviving
        // PropertyPath/Subquery breaks the shape, so we fall back to the normal
        // GRAPH path, which raises the loud `unsupported_subscope_error`.
        // F1 (F-AUD-8, the q038 ungrouped/direct-path filtered-COUNT class): the
        // rewrite splits a subject-star with no variable-object member into a
        // standalone class scan + standalone const-object constraint scans.
        // Recombine them into one class-scan-with-`star_constraints` pattern so the
        // single-table fold below applies each constraint per row (see
        // `combine_constrained_class_scan`). Computed before the match so its arm
        // can claim this multi-pattern shape BEFORE the join arm — that arm would
        // otherwise take it and decline (a subject-star is not an FK chain).
        let combined_constrained_class = Self::combine_constrained_class_scan(&rr.patterns);
        let pattern = match rr.patterns.as_slice() {
            [Pattern::R2rml(p)] => p.clone(),
            _ if combined_constrained_class.is_some() => {
                combined_constrained_class.expect("is_some checked in the guard")
            }
            // PR-6: a fact→dim chain rewrites to multiple R2rml leaf patterns.
            // Admit it as a fused aggregate over one join (gated by the join
            // sub-switch); anything else (non-R2rml pattern present) falls back.
            _ if fused_r2rml_agg_join_enabled() => {
                let mut pats: Vec<&R2rmlPattern> = Vec::with_capacity(rr.patterns.len());
                for p in &rr.patterns {
                    match p {
                        Pattern::R2rml(p) => pats.push(p),
                        _ => return Ok(None),
                    }
                }
                let Some(mapping) = mapping else {
                    return Ok(None);
                };
                return self.resolve_join_at_open(ctx, &pats, &mapping).await;
            }
            _ => return Ok(None), // join sub-switch off, or non-R2rml pattern
        };

        // C5 slice-1.5 (item 9b, the q038 filtered-COUNT class): a folded
        // constant-object constraint (`star_constraints`, e.g. `?s edw:isCurrent
        // true`) on the single-table pattern is NO LONGER a blanket decline — the
        // fold now APPLIES it (resolved below, once the TriplesMap is known). Slice-1
        // declined here because the fold ignored the constraint and would OVER-COUNT;
        // that hazard is retired by resolving the constraint to a per-row scalar-column
        // check via the SAME `resolve_star_constraint_checks` / `row_satisfies_constraints`
        // machinery the join path (E2) already uses, so a constrained COUNT excludes
        // the non-matching rows exactly as the materialized answer does. A constraint
        // that does not resolve to a scalar column still declines (below), and the
        // COUNT(*) manifest shortcut stays declined for a constraint-bearing plan (it
        // checks `fact_constraints.is_empty()`), because `record_count` cannot see
        // per-row constraint matches.

        // The graph is genuinely R2RML-backed here; without the mapping fall back
        // to the normal path (which surfaces any real load error).
        let Some(mapping) = mapping else {
            return Ok(None);
        };

        let Some(tm) = Self::resolve_triples_map(&pattern, &mapping) else {
            return Ok(None);
        };
        let Some(table_name) = tm.table_name().map(str::to_string) else {
            return Ok(None);
        };

        // Resolve the fact-side constant-object constraints to per-row
        // scalar-column checks: the folded `star_constraints` AND a standalone
        // `?s pred const` member, which the rewrite leaves as
        // `predicate_filter`/`object_constant`. Both are also pushed to the scan
        // (`scan_filters`), but a provider may apply a pushed filter inexactly or
        // not at all, so the fold must enforce them itself. Declines
        // (`None`) if any constraint's predicate is a RefObjectMap object or is
        // absent — those keep the materialize path (no silent over-count). Empty
        // for an unconstrained COUNT/SUM/AVG/MIN/MAX plan.
        let Some(fact_constraints) = Self::resolve_pattern_constraints(&pattern, tm) else {
            return Ok(None);
        };

        let mut projection: Vec<String> = Vec::new();
        // Scan the constraint columns so the fold can enforce them per row.
        for c in &fact_constraints {
            projection.push(c.column().to_string());
        }

        // Resolve GROUP BY key columns (string / integer in slice 3). The output
        // key binding's datatype Sid is encoded from the snapshot so it matches
        // what the normal materialization path produces.
        let mut group_cols = Vec::with_capacity(self.group_by.len());
        // P2a + S2: per GROUP BY position, whether the key reads inline from the fact
        // (`Fact`) or from a FK→IRI resolver (`Dim { resolver, slot: 0 }`, one resolver
        // per admitted RefObjectMap key). All-`Fact` keeps the fold byte-identical.
        let mut group_key_plan: Vec<KeySource> = Vec::with_capacity(self.group_by.len());
        // P2a + S2: each RefObjectMap group key's (fact FK child cols, parent join cols,
        // parent TM IRI), captured in SPARQL order; a FK→IRI resolver is built per entry
        // after the scan projection below. #1582 admitted at most ONE (crt_highcard); S2
        // admits ≥2 behind the `multifact_gen` field, so an OFF run declines the 2nd ref
        // key exactly as P2a did.
        let mut ref_group_keys: Vec<(Vec<String>, Vec<String>, String)> = Vec::new();
        for gv in &self.group_by {
            let Some((col, datatype)) = Self::scalar_column_for_var(&pattern, tm, *gv) else {
                // P2a: admit a RefObjectMap group key — the `GROUP BY ?c` where `?c`
                // is a referenced parent IRI (crt_highcard). The generic path
                // resolves `?c` through `build_parent_lookup` (parent scan → the
                // distinct subjects of each parent key, a fact row joining each;
                // drop on a dangling/NULL FK, since a non-crawl aggregate has
                // `trust_fk_refs=false`). We fold on that same IRI, minted once per
                // parent row at resolver-build (O(dim), the cost `build_parent_lookup`
                // already pays) instead of once per fact row, and emit it as an IRI
                // term at output. A key minting more than one subject (#1583 fan-out)
                // puts a fact row in several groups, which this single-valued
                // resolver cannot fold: its build declines.
                let Some((rom, parent_tm)) =
                    Self::ref_object_map_for_var(&pattern, tm, *gv, &mapping)
                else {
                    return Ok(None); // neither a scalar column nor a ref object
                };
                if !ref_group_keys.is_empty() && !self.multifact_gen {
                    return Ok(None); // ≥2 ref group keys: the S2 widening, gated (OFF = P2a)
                }
                // The parent subject must be a pure IRI (the fold emits an IRI term);
                // a blank-node / literal parent subject declines to the generic path.
                if !parent_tm.subject_map.generates_iri() {
                    return Ok(None);
                }
                // MAJOR-1: canonical_join aligns child/parent columns deterministically,
                // so the resolver's parent-side index and the fact-side probe agree.
                let Some((parent_cols, child_cols)) = canonical_join(rom).ok() else {
                    return Ok(None);
                };
                // dt_sid is unused for an IRI key (the output is `Binding::iri`); a
                // valid placeholder Sid keeps the struct uniform.
                let Some(dt_sid) = ctx.encode_iri(fluree_vocab::xsd::STRING) else {
                    return Ok(None);
                };
                for c in &child_cols {
                    projection.push(c.clone());
                }
                // This ref key gets its own resolver; its index is the entry's position
                // in `ref_group_keys` (resolvers are built below in the same order).
                group_key_plan.push(KeySource::Dim {
                    resolver: ref_group_keys.len(),
                    slot: 0,
                });
                group_cols.push(GroupCol {
                    column: child_cols.first().cloned().unwrap_or_default(),
                    kind: GKind::Iri,
                    dt_sid,
                });
                ref_group_keys.push((child_cols, parent_cols, parent_tm.iri.clone()));
                continue;
            };
            // C5 slice-1: default an un-annotated column group key to `xsd:string`
            // — the R2RML natural mapping for an UN-ANNOTATED PLAIN-LITERAL column
            // (the DIM string attributes in this schema, e.g. DimAccount.INDUSTRY /
            // DimStore.CHANNEL, carry no `rr:datatype`; the Q2 gate below rejects
            // lang-/IRI-typed columns for which the "natural string" claim does not
            // hold). Mirrors the join path (`resolve_join_at_open`, the
            // `unwrap_or(xsd::STRING)` there) and admits the family-A single-table
            // rollups (single-DIM COUNT, and single-table COUNT+SUM) the deployed
            // corpus hits.
            //
            // The old byte-for-byte decline this default lifts guarded TWO things,
            // both now retired by mechanisms that make widening sound:
            //   1. OVER-COUNT of a flagged shape (the `q022` isCurrent sentinel):
            //      post-E2/F1 a constant-object flag is NO LONGER declined —
            //      `combine_constrained_class_scan` FUSES it onto the class scan as
            //      a `star_constraints` entry that is APPLIED per row
            //      (`resolve_star_constraint_checks` / `row_satisfies_constraints`),
            //      so the fold counts only satisfying rows; the default here widens
            //      admission soundly for flagged shapes too, not just un-flagged ones.
            //   2. WRONG group-key TERM vs the materialized answer: retired by
            //      parity-by-construction — the generic materialize path's
            //      `LiteralEncoder` registers a datatype Sid only for annotated
            //      object maps and otherwise falls back to `xsd:string`
            //      (`operator.rs:1637/1643`), the SAME default applied here, so the
            //      fold's group key and the materialized key are byte-identical for a
            //      plain-literal column. (Locked by `default_string_group_key_lexical_parity`
            //      + `key_at_reads_integer_group_key_from_decimal`; live by q060/q007/q023.)
            //
            // Q2 lang/IRI admission gate: that xsd:string default is a PLAIN-LITERAL
            // assumption. A group-key column whose object map is language-tagged
            // (rdf:langString) or IRI-/blank-node-typed materializes a term the
            // fused fold would MIS-ENCODE as an xsd:string literal — a different
            // datatype/lang/term-type than the generic path emits, so the grouped
            // key would disagree with the materialized answer. Decline such a key
            // (decline-only — never over-counts, never widens past the plain case).
            if !Self::group_key_col_is_plain_literal(&pattern, tm, *gv) {
                return Ok(None);
            }
            let dt_iri = datatype.as_deref().unwrap_or(fluree_vocab::xsd::STRING);
            let Some(kind) = group_kind(Some(dt_iri)) else {
                return Ok(None);
            };
            let Some(dt_sid) = ctx.encode_iri(dt_iri) else {
                return Ok(None);
            };
            projection.push(col.clone());
            group_key_plan.push(KeySource::Fact);
            group_cols.push(GroupCol {
                column: col,
                kind,
                dt_sid,
            });
        }

        // Resolve the aggregate output folds against the (single) scanned TM.
        let mut minmax_folds: Vec<MinMaxFold> = Vec::new();
        let (folds, expr_folds) =
            match self.resolve_agg_folds(&pattern, tm, &mut projection, &mut minmax_folds) {
                Some(x) => x,
                None => return Ok(None),
            };
        // MIN/MAX materializes candidate terms via this encoder (built once, from
        // the scanned TriplesMap's datatype annotations — the same datatype Sids the
        // generic scan uses).
        let minmax_encoder =
            (!minmax_folds.is_empty()).then(|| LiteralEncoder::build(tm, ctx.active_snapshot));

        // Row-validity columns. A row participates only if the subject template
        // columns and every predicate's object column are non-null — mirroring
        // the R2RML star's row-drop (and a null subject template never
        // materializes a subject). This always applies: even a single-predicate
        // COUNT(*) over a nullable column, or a SUM over a row whose subject key
        // is null, must match the normal pipeline. Because this is always
        // non-empty, the vectorized fast path is gated off and the per-row path
        // (which enforces it) runs — the win is still skipping RDF
        // materialization, not skipping null checks.
        // The template's columns are read from the template itself, as for
        // `count_non_null_cols` below: `template_columns` is only as complete
        // as whatever built the map.
        let mut validity_cols: Vec<String> = tm
            .subject_map
            .template
            .as_deref()
            .map(extract_template_columns)
            .unwrap_or_default();
        if let Some(c) = &tm.subject_map.column {
            validity_cols.push(c.clone());
        }
        // Trap-safe subject key columns for the COUNT shortcut's null guard: parse
        // the template STRING. `SubjectMap.template_columns` is populated only on
        // the loader path, NOT by `TriplesMap::with_subject_template` (the
        // fluree/db template_columns gotcha), so trusting the field would leave a
        // fixture- or non-loader-built mapping's key columns empty and the null
        // guard would pass vacuously. A constant/column subject has no template
        // placeholders: a constant subject is on every row (empty set is sound —
        // count == record_count); a column subject must itself be non-null.
        let mut count_non_null_cols: Vec<String> = match tm.subject_map.template.as_deref() {
            Some(t) => extract_template_columns(t),
            None => tm.subject_map.column.iter().cloned().collect(),
        };
        let mut obj_vars: Vec<VarId> = pattern.object_var.into_iter().collect();
        obj_vars.extend(pattern.star_bindings.iter().map(|(_, v)| *v));
        for v in obj_vars {
            match Self::scalar_column_for_var(&pattern, tm, v) {
                Some((col, _)) => {
                    validity_cols.push(col.clone());
                    count_non_null_cols.push(col);
                }
                None => {
                    // P2a: a RefObjectMap object var (e.g. the `?c` group key) has no
                    // scalar column. It is admitted ONLY when it is the RefObjectMap
                    // GROUP BY key — the one var for which the `group_resolver` below is
                    // built (a resolver exists ONLY inside `if let Some(..) =
                    // ref_group_key`, and `ref_group_key` is set ONLY by the GROUP BY
                    // loop above). The resolver's per-row parent probe drops a
                    // present-but-dangling FK, matching the generic inner join. A ref
                    // object var that is NOT the group key — any pattern object var, or
                    // an ungrouped `COUNT`/`SUM` over `?o :ref ?c` — has NO resolver, so
                    // admitting it on FK-non-null validity alone would COUNT a
                    // present-but-dangling FK the generic path drops (an over-count;
                    // every prior P2a fixture had a GROUP BY, which is why this slipped).
                    // Decline it to the generic path (never over-count). Declining here,
                    // before `count_shortcut_eligible` (reached only from `next_batch` on
                    // a resolved plan), also closes the secondary manifest `record_count`
                    // over-count for this shape.
                    if !self.group_by.contains(&v) {
                        return Ok(None);
                    }
                    // Its row-validity is "the FK child columns are non-null" — a NULL FK
                    // yields no ref triple, exactly as `materialize_pom_object` returns
                    // None on a null join key, so the fact row drops. (A present-but-
                    // dangling FK is dropped by the `group_resolver` probe.) Any other
                    // unresolvable object declines.
                    let Some((rom, _parent)) =
                        Self::ref_object_map_for_var(&pattern, tm, v, &mapping)
                    else {
                        return Ok(None);
                    };
                    for c in rom.child_columns() {
                        validity_cols.push(c.to_string());
                        count_non_null_cols.push(c.to_string());
                    }
                }
            }
        }
        count_non_null_cols.sort();
        count_non_null_cols.dedup();
        for c in &validity_cols {
            projection.push(c.clone());
        }
        validity_cols.sort();
        validity_cols.dedup();

        // FILTER: resolve each referenced variable to its object map (for per-row
        // materialization) and prepare the expression for the engine evaluator.
        // `build_filter_plan` is shared with the fused JOIN path (FAMILY-C), so a
        // filtered join is byte-parity with this single-table fold.
        let filter = match &self.filter {
            Some(expr) => match Self::build_filter_plan(&pattern, tm, expr, ctx, &mut projection) {
                Some(fp) => Some(fp),
                None => return Ok(None), // a non-column filter var → fall back
            },
            None => None,
        };

        let scan_filters = Self::fold_scan_filters(&pattern, tm, self.filter.as_ref());
        let counted_where =
            Self::counted_where(&pattern, tm, &fact_constraints, self.filter.as_ref());

        // The fold reads a solution's identifying columns to fold it once.
        if let Some(dedupe) = &fold_dedupe {
            projection.extend(dedupe.columns.iter().map(|(c, _)| c.clone()));
        }
        projection.sort();
        projection.dedup();

        // P2a + S2: build one FK→IRI resolver per admitted RefObjectMap group key by
        // scanning its parent dimension ONCE — minting the parent-subject IRI per row
        // exactly as `build_parent_lookup` does, and declining when a parent join key
        // mints more than one subject (#1583: the generic path joins each), so each
        // fused group key is byte-identical to the materialized IRI. Null parent subject /
        // null join key rows are skipped (they can never satisfy the join); a fact-row
        // probe miss then folds "dangling FK" and "null parent" into one drop, exactly as
        // the generic path does. The resolvers are built in `ref_group_keys` order, so
        // resolver index `i` matches the `KeySource::Dim { resolver: i, .. }` plan above.
        let mut group_resolvers: Vec<GroupKeyResolver> = Vec::with_capacity(ref_group_keys.len());
        // id=3717398042: two ref group keys to the SAME dim on the SAME parent join cols
        // (e.g. shipTo/billTo → Customer) build an IDENTICAL parent-key → IRI map
        // — its contents depend only on (parent TM, parent cols), never on the fact-side
        // FK. Cache the built map by that pair and share it (Arc) so the second key reuses
        // the first's scan + map instead of re-scanning the dim and holding a duplicate.
        let mut dim_map_cache: DimMapCache = DimMapCache::new();
        for (fk_child_cols, parent_cols, parent_tm_iri) in ref_group_keys {
            let cache_key = (parent_tm_iri.clone(), parent_cols.clone());
            if let Some(shared) = dim_map_cache.get(&cache_key) {
                group_resolvers.push(GroupKeyResolver {
                    fact_fk_cols: fk_child_cols,
                    map: Arc::clone(shared),
                });
                continue;
            }
            let Some(parent_tm) = mapping.triples_maps.get(&parent_tm_iri) else {
                return Ok(None);
            };
            let Some(parent_table) = parent_tm.table_name().map(str::to_string) else {
                return Ok(None);
            };
            let table_provider = ctx.r2rml_table_provider.ok_or_else(|| {
                QueryError::InvalidQuery("R2RML table provider not configured".to_string())
            })?;
            let mut parent_proj = parent_cols.clone();
            if let Some(t) = parent_tm.subject_map.template.as_deref() {
                parent_proj.extend(extract_template_columns(t));
            }
            if let Some(c) = &parent_tm.subject_map.column {
                parent_proj.push(c.clone());
            }
            parent_proj.sort();
            parent_proj.dedup();
            let gs = &pattern.graph_source_id;
            let mut map = DimLookup::new();
            let mut s = scan_for_lookup(
                ctx,
                table_provider,
                gs,
                &parent_table,
                &parent_proj,
                &[],
                as_of_t,
            )
            .await?;
            while let Some(batch) = s.next().await {
                ctx.checkpoint()?;
                let batch = batch?;
                let map_before = map.len();
                let keys = KeyColumns::of(&parent_cols, &batch);
                for row in 0..batch.num_rows {
                    let Some(key) = keys.at(row) else {
                        continue; // null join key → never matches
                    };
                    let iri =
                        match materialize_subject_from_batch(&parent_tm.subject_map, &batch, row) {
                            Ok(Some(RdfTerm::Iri(iri))) => iri,
                            _ => continue, // null / non-IRI subject → skip (blank node declined above)
                        };
                    // #1583: a referencing row joins every distinct subject its key
                    // matches, so a fact row lands in one group per subject. The
                    // single-valued map can fold only a key whose rows all mint one
                    // subject (repeats of it, e.g. a history table's versions, are
                    // benign); a key minting a second subject declines to the
                    // generic path, which fans out.
                    match map.get(&key) {
                        None => {
                            map.insert_new(key, vec![GKey::Str(iri)]);
                        }
                        Some([GKey::Str(cur)]) if *cur == iri => {}
                        Some(_) => return Ok(None),
                    }
                }
                ctx.record_alloc((map.len() - map_before) * crate::context::GROUP_EST_BYTES);
            }
            let map = map.built();
            dim_map_cache.insert(cache_key, Arc::clone(&map));
            group_resolvers.push(GroupKeyResolver {
                fact_fk_cols: fk_child_cols,
                map,
            });
        }

        Ok(Some(Resolved {
            pattern,
            table_name,
            projection,
            group_cols,
            folds,
            filter,
            expr_folds,
            validity_cols,
            count_non_null_cols,
            scan_filters,
            counted_where,
            group_resolvers,
            semi_joins: Vec::new(),
            group_key_plan,
            fact_constraints,
            minmax_folds,
            minmax_encoder,
            dedupe: fold_dedupe,
        }))
    }

    /// Resolve the aggregate output folds for `self.aggregates` against one
    /// scanned TriplesMap (`pattern`/`tm`), appending each aggregate's value
    /// column(s) to `projection`. `None` = an unsupported aggregate or a
    /// non-scalar/column object map → the caller falls back. Shared by the
    /// single-table `resolve_at_open` and the fact⋈dim `resolve_join_at_open`
    /// (the aggregates always fold from the FACT scan in both).
    fn resolve_agg_folds(
        &self,
        pattern: &R2rmlPattern,
        tm: &TriplesMap,
        projection: &mut Vec<String>,
        minmax_folds: &mut Vec<MinMaxFold>,
    ) -> Option<(Vec<Fold>, Vec<ExprFold>)> {
        let bind_lookup: std::collections::HashMap<VarId, &Expression> =
            self.agg_binds.iter().map(|(v, e)| (*v, e)).collect();
        let mut folds = Vec::with_capacity(self.aggregates.len());
        let mut expr_folds: Vec<ExprFold> = Vec::new();
        for (_, func) in &self.aggregates {
            match func {
                AggregateFn::CountAll => folds.push(Fold::CountRows),
                AggregateFn::Count(v) if pattern.subject_var == Some(*v) => {
                    // COUNT of the subject counts the rows that produce a row,
                    // which the row-validity gate already enforces.
                    folds.push(Fold::CountRows);
                }
                AggregateFn::Count(v) => {
                    let (col, _) = Self::scalar_column_for_var(pattern, tm, *v)?;
                    projection.push(col.clone());
                    folds.push(Fold::CountColumn(col));
                }
                AggregateFn::Sum(v, _) | AggregateFn::Avg(v, _) => {
                    let is_avg = matches!(func, AggregateFn::Avg(_, _));
                    if let Some(expr) = bind_lookup.get(v) {
                        // Aggregate over a desugared expression: native decimal fold.
                        if !expr_native_foldable(expr) {
                            return None;
                        }
                        let mut var_cols = Vec::new();
                        for ev in expr.referenced_vars() {
                            let (col, datatype) = Self::scalar_column_for_var(pattern, tm, ev)?;
                            let deck = match numeric_kind(datatype.as_deref()) {
                                Some(NumKind::Decimal) => DecKind::Decimal,
                                Some(NumKind::Integer) => DecKind::Integer,
                                Some(NumKind::Int) => DecKind::Int,
                                // floats aren't exact decimals → engine path.
                                _ => return None,
                            };
                            projection.push(col.clone());
                            var_cols.push((ev, col, deck));
                        }
                        // The native expr fold always finalizes as xsd:decimal; an
                        // all-integer expression would be xsd:integer in the normal
                        // pipeline, so fall back to keep the result datatype exact.
                        let any_decimal = var_cols
                            .iter()
                            .any(|(_, _, k)| matches!(k, DecKind::Decimal))
                            || expr_has_decimal_const(expr);
                        if !any_decimal {
                            return None;
                        }
                        let index = expr_folds.len();
                        expr_folds.push(ExprFold {
                            expr: (*expr).clone(),
                            var_cols,
                        });
                        folds.push(Fold::NumericExpr { index, is_avg });
                    } else {
                        // Aggregate over a bare numeric column: native fold.
                        let (col, datatype) = Self::scalar_column_for_var(pattern, tm, *v)?;
                        let kind = numeric_kind(datatype.as_deref())?;
                        projection.push(col.clone());
                        folds.push(Fold::Numeric {
                            column: col,
                            kind,
                            is_avg,
                        });
                    }
                }
                AggregateFn::Min(v) | AggregateFn::Max(v) => {
                    // MIN/MAX over a bare scalar column only. A desugared expression
                    // MIN/MAX (an agg_bind) is not folded — decline to the generic
                    // path (the exact term of an arithmetic result is out of scope).
                    if bind_lookup.contains_key(v) {
                        return None;
                    }
                    let is_max = matches!(func, AggregateFn::Max(_));
                    let (col, datatype) = Self::scalar_column_for_var(pattern, tm, *v)?;
                    // Scope gate: numeric / date / timestamp only. String (collation),
                    // boolean, and un-annotated (→ xsd:string) columns decline.
                    if !minmax_admissible_datatype(datatype.as_deref()) {
                        return None;
                    }
                    // Plain-literal term only: a language-tagged or IRI-/blank-typed
                    // object map materializes a term whose lang/term-type the fold's
                    // compare would order differently than the generic path intends —
                    // decline (decline-only, never wrong).
                    let object_map = Self::object_map_for_var(pattern, tm, *v)?;
                    if !matches!(
                        &object_map,
                        ObjectMap::Column {
                            language: None,
                            term_type: TermType::Literal,
                            ..
                        }
                    ) {
                        return None;
                    }
                    projection.push(col);
                    let index = minmax_folds.len();
                    minmax_folds.push(MinMaxFold { object_map, is_max });
                    folds.push(Fold::MinMax { index });
                }
                _ => return None,
            }
        }
        Some((folds, expr_folds))
    }

    /// If `dim`'s subject variable is bound as an object of `fact` (a RefObjectMap
    /// object among `fact`'s star members / object var), return that join variable
    /// — i.e. `fact` is the child and `dim` the parent of one FK hop.
    fn joins_via(fact: &R2rmlPattern, dim: &R2rmlPattern) -> Option<VarId> {
        let dsv = dim.subject_var?;
        if fact.object_var == Some(dsv) || fact.star_bindings.iter().any(|(_, v)| *v == dsv) {
            Some(dsv)
        } else {
            None
        }
    }

    /// Order the rewritten leaf patterns into a linear `fact → dim1 → … → dimk`
    /// FK chain: each pattern ref-joins to at most one next pattern (no branch),
    /// exactly one pattern is unreferenced (the fact/root), and the walk visits
    /// every pattern exactly once (no cycle, not disconnected). Returns the ordered
    /// chain and, per hop, the join variable (the next pattern's subject var).
    /// `None` declines any non-linear shape (PR-6b constraint: linear chains only).
    fn order_chain<'p>(pats: &[&'p R2rmlPattern]) -> Option<(Vec<&'p R2rmlPattern>, Vec<VarId>)> {
        let n = pats.len();
        if n < 2 {
            return None;
        }
        // `next[i] = (join_var, j)`: `pats[i]` ref-joins to `pats[j]`. At most one
        // per `i` (no branch); each `j` referenced at most once (no merge).
        let mut next: Vec<Option<(VarId, usize)>> = vec![None; n];
        let mut indeg = vec![0usize; n];
        for i in 0..n {
            for j in 0..n {
                if i == j {
                    continue;
                }
                if let Some(jv) = Self::joins_via(pats[i], pats[j]) {
                    if next[i].is_some() {
                        return None; // branch: i joins to >1 dim
                    }
                    next[i] = Some((jv, j));
                    indeg[j] += 1;
                    if indeg[j] > 1 {
                        return None; // merge: j referenced by >1 pattern
                    }
                }
            }
        }
        // Exactly one root (in-degree 0).
        let mut root = None;
        for (i, &d) in indeg.iter().enumerate() {
            if d == 0 {
                if root.is_some() {
                    return None;
                }
                root = Some(i);
            }
        }
        let mut cur = root?;
        let mut order = Vec::with_capacity(n);
        let mut join_vars = Vec::with_capacity(n - 1);
        let mut seen = vec![false; n];
        loop {
            if seen[cur] {
                return None; // cycle
            }
            seen[cur] = true;
            order.push(pats[cur]);
            match next[cur] {
                Some((jv, j)) => {
                    join_vars.push(jv);
                    cur = j;
                }
                None => break,
            }
        }
        if order.len() != n {
            return None; // disconnected
        }
        Some((order, join_vars))
    }

    /// P3 + S1: decompose a BRANCHING-STAR join — a fact ROOT with ≥2 FK branches, each
    /// a linear sub-chain — into its root + classified branches, or `None` when the
    /// shape is not the admitted class. The structural half of the branching path; the
    /// soundness core (per-branch membership + the AND fold probe)
    /// lives in `resolve_branching_star_at_open` / `build_semi_join_membership`.
    ///
    /// Classification: a branch is GROUP-KEY if any of its patterns binds a GROUP BY
    /// var (its terminal dim carries the group attribute); otherwise SEMI-JOIN (a
    /// pure membership/constraint branch, e.g. `order → customer[segment=Enterprise]`).
    /// Admits exactly ONE group-key branch plus K≥1 semi-join branches; K=1 is #1582's
    /// crt_join_reorder class (always admitted), K≥2 is the S1 widening (multi-filter BI
    /// shape) gated behind `gen_enabled` (the operator's `multifact_gen` field, defaulted
    /// from `FLUREE_FUSED_R2RML_MULTIFACT_GEN`) so an OFF run declines it to the generic
    /// pipeline byte-identically to #1582. `gen_enabled` is an argument, not a field read,
    /// because this is a static fn; the caller passes `self.multifact_gen`. Declines
    /// (`None`) on: <3 patterns, a non-unique root (disconnected), a non-branching root
    /// (out-degree <2 — that is a linear chain, [`Self::order_chain`]'s job), a merge (a
    /// pattern referenced by >1), a nested branch inside a branch, a cycle, a disconnected
    /// pattern, a branch-set without exactly one GROUP-KEY branch or with zero SEMI-JOIN
    /// branches, or (switch off) a K≥2 SEMI-JOIN star.
    fn decompose_branching_star<'p>(
        pats: &[&'p R2rmlPattern],
        group_by: &[VarId],
        gen_enabled: bool,
    ) -> Option<BranchingStar<'p>> {
        let n = pats.len();
        if n < 3 {
            return None; // a branching star needs a root + ≥2 branch heads
        }
        // Directed FK edges (child i → parent j). A pattern may have MULTIPLE
        // out-edges (the branch point); each parent is referenced at most once.
        let mut out: Vec<Vec<(VarId, usize)>> = vec![Vec::new(); n];
        let mut indeg = vec![0usize; n];
        for i in 0..n {
            for j in 0..n {
                if i == j {
                    continue;
                }
                if let Some(jv) = Self::joins_via(pats[i], pats[j]) {
                    out[i].push((jv, j));
                    indeg[j] += 1;
                    if indeg[j] > 1 {
                        return None; // merge: a pattern referenced by >1 parent
                    }
                }
            }
        }
        // Exactly one root (in-degree 0); more than one ⇒ disconnected.
        let mut root_idx = None;
        for (i, &d) in indeg.iter().enumerate() {
            if d == 0 {
                if root_idx.is_some() {
                    return None;
                }
                root_idx = Some(i);
            }
        }
        let root_idx = root_idx?;
        // The root must BRANCH (≥2 FK targets); out-degree 1 is a linear chain and
        // belongs to order_chain, not here.
        if out[root_idx].len() < 2 {
            return None;
        }
        // Walk each root edge into a LINEAR sub-chain; a branch interior with >1
        // out-edge is a nested branch (v1 declines). Every non-root pattern must be
        // visited exactly once (connected, no cycle, branches disjoint).
        let mut visited = vec![false; n];
        visited[root_idx] = true;
        let mut branches: Vec<JoinBranch<'p>> = Vec::with_capacity(out[root_idx].len());
        let root_edges = out[root_idx].clone();
        for (root_jv, head) in root_edges {
            let mut chain: Vec<&'p R2rmlPattern> = Vec::new();
            let mut join_vars: Vec<VarId> = Vec::new();
            let mut cur = head;
            loop {
                if visited[cur] {
                    return None; // cycle, or a node shared between branches
                }
                visited[cur] = true;
                chain.push(pats[cur]);
                match out[cur].as_slice() {
                    [] => break,
                    [(jv, nxt)] => {
                        join_vars.push(*jv);
                        cur = *nxt;
                    }
                    _ => return None, // nested branch within a branch (v1 declines)
                }
            }
            let is_group_key = group_by.iter().any(|gv| {
                chain
                    .iter()
                    .any(|p| Self::predicate_for_var(p, *gv).is_some())
            });
            let branch = Branch {
                root_join_var: root_jv,
                chain,
                join_vars,
            };
            branches.push(if is_group_key {
                JoinBranch::GroupKey(branch)
            } else {
                JoinBranch::SemiJoin(branch)
            });
        }
        if !visited.iter().all(|&v| v) {
            return None; // a pattern is disconnected from the root
        }
        // Admission: exactly one GROUP-KEY branch + at least one SEMI-JOIN branch.
        // #1582 admitted exactly {1 group-key, 1 semi-join} (K=1). S1 widens the
        // SEMI-JOIN count to K≥2 (the multi-filter BI shape) — but ONLY behind the
        // generality switch, so an OFF run declines a K≥2 star to the generic pipeline
        // byte-identically to #1582. Every non-group-key branch is a semi-join, so
        // `semi_joins == branches.len() - 1`; requiring exactly one group-key already
        // fixes that, and the branch count is `1 + semi_joins`.
        let group_keys = branches
            .iter()
            .filter(|b| matches!(b, JoinBranch::GroupKey(_)))
            .count();
        let semi_joins = branches
            .iter()
            .filter(|b| matches!(b, JoinBranch::SemiJoin(_)))
            .count();
        if group_keys != 1 || semi_joins < 1 {
            return None;
        }
        // K≥2 semi-join branches is the S1 widening increment; gated so OFF = #1582.
        if semi_joins >= 2 && !gen_enabled {
            return None;
        }
        Some(BranchingStar {
            root: pats[root_idx],
            branches,
        })
    }

    /// PR-6 (6a): resolve a fused aggregate over a single fact→dim FK hop. `pats`
    /// are the rewritten R2rml leaf patterns — here exactly two: the fact (chain
    /// root, carrying the aggregate measure columns) and one dimension carrying
    /// the GROUP BY attribute(s). Builds a [`GroupKeyResolver`] by scanning the
    /// dim once. Declines (`Ok(None)` → generic pipeline) on any shape outside
    /// the admitted class: != 2 patterns, a FILTER, a composite/multi FK, a
    /// non-scalar group key, an aggregate that is not a fact column, or a
    /// non-linear / cyclic join (see [`Self::order_chain`]).
    /// E2: resolve a pattern's folded constant-object constraints
    /// (`star_constraints`, e.g. `?prod ex:isCurrent true`) to per-row checks
    /// against its TriplesMap. Each `(predicate, constant)` must map to a SCALAR
    /// column PredicateObjectMap so the fold can enforce the equality using the
    /// SAME primitives as the normal scan. Declines (`None`) if any constraint's
    /// predicate is a RefObjectMap object (needs the operator's parent lookups the
    /// fold does not run) or is absent from the map.
    fn resolve_star_constraint_checks(
        pattern: &R2rmlPattern,
        tm: &TriplesMap,
    ) -> Option<Vec<ResolvedConstraint>> {
        let mut checks = Vec::with_capacity(pattern.star_constraints.len());
        for (pred, constant) in &pattern.star_constraints {
            let pom = tm
                .predicate_object_maps
                .iter()
                .find(|p| p.predicate_map.as_constant() == Some(pred.as_str()))?;
            if !matches!(pom.object_map, ObjectMap::Column { .. }) {
                return None; // RefObjectMap / template constraint: keep the materialize path
            }
            checks.push(ResolvedConstraint {
                pom: pom.clone(),
                constant: constant.clone(),
                canon: decimal_canonical_of(constant),
            });
        }
        Some(checks)
    }

    /// Gather ALL of a pattern's constant-object constraints (the single-scan
    /// fact pattern and every semi-join chain pattern use this) — from
    /// `star_constraints` AND from a STANDALONE const-object
    /// member (`predicate_filter` + `object_constant`). The distinction is
    /// load-bearing: the rewrite folds a constant object into `star_constraints` only
    /// when the subject ALSO has a var-object member (the group-key branch's terminal,
    /// e.g. `?p category ?cat ; isCurrent true`); a subject with NO var-object member —
    /// the semi-join terminal `?c segment "Enterprise"` — "stays a standalone scan"
    /// (`rewrite.rs`), so its constraint is `predicate_filter`/`object_constant`, NOT
    /// `star_constraints`. Reading only `star_constraints` there would leave the
    /// membership UNFILTERED and admit every row (a silent SUM over-count). Declines
    /// (`None`) if the standalone constraint's predicate is not a scalar-column
    /// `PredicateObjectMap` — never silently ignored.
    fn resolve_pattern_constraints(
        pattern: &R2rmlPattern,
        tm: &TriplesMap,
    ) -> Option<Vec<ResolvedConstraint>> {
        let mut checks = Self::resolve_star_constraint_checks(pattern, tm)?;
        if let (Some(pred), Some(constant)) = (
            pattern.predicate_filter.as_deref(),
            pattern.object_constant.as_ref(),
        ) {
            let pom = tm
                .predicate_object_maps
                .iter()
                .find(|p| p.predicate_map.as_constant() == Some(pred))?;
            if !matches!(pom.object_map, ObjectMap::Column { .. }) {
                return None; // RefObjectMap / template constraint: cannot enforce as a scalar
            }
            checks.push(ResolvedConstraint {
                pom: pom.clone(),
                constant: constant.clone(),
                canon: decimal_canonical_of(constant),
            });
        }
        Some(checks)
    }

    /// F1 (audit F-AUD-8, the q038 ungrouped/direct-path filtered-COUNT class — the
    /// 886×-PARTIAL residual): when a subject-star carries NO variable-object
    /// member, the R2RML rewrite does NOT fold its class + constant-object members
    /// into one scan — it emits a standalone `?s a Class` class scan plus one
    /// standalone `?s pred const` scan per constraint (`rewrite.rs`, the
    /// `var_members.is_empty()` branch, whose only non-standalone route is a
    /// co-located crawl wildcard). That multi-pattern result misses the
    /// single-`[R2rml]` fused gate in `resolve_at_open`, so a bare-but-CONSTRAINED
    /// ungrouped COUNT (`SELECT (COUNT(*)) WHERE { ?s a edw:Customer ; edw:isCurrent
    /// true }`, q038) materializes at ~7k rows/s, while its GROUPED sibling (q022,
    /// which has a var-object `?seg` the rewrite folds the class + `isCurrent`
    /// constraint onto) fuses. This recombines that exact split back into ONE
    /// class-scan-carrying-`star_constraints` pattern — byte-identical to what the
    /// rewrite already produces for the var-object case — so the single-table fold
    /// applies each constraint per row via the SAME 9b machinery
    /// (`resolve_star_constraint_checks` + `row_satisfies_constraints`).
    ///
    /// Soundness (the D-c5 over-count line — the one unacceptable outcome): the
    /// recombination only re-associates patterns the rewrite split; it introduces
    /// no new semantics. It admits ONLY the exact shape — one shared subject VAR,
    /// exactly one pure class scan, every other pattern a scalar const-object
    /// equality with nothing else attached — and returns `None` for anything else
    /// (a bound subject, a var-object member, a second class, a cross-subject FK
    /// join, a RefObjectMap/template object carried on a member, a non-R2RML
    /// pattern), leaving the existing join/decline arms to handle it. Downstream,
    /// `resolve_star_constraint_checks` still DECLINES (→ materialize) any folded
    /// constraint it cannot enforce as a scalar-column check, and the manifest
    /// COUNT shortcut stays declined for the resulting non-empty `fact_constraints`
    /// (`count_shortcut_eligible`), so no constraint is ever silently dropped or
    /// over-counted. This adds NO new constraint source — the const-object members
    /// route through the same `star_constraints` field the var-object star already
    /// fills. Rides `FLUREE_FUSED_R2RML_AGG`: with the fold off,
    /// `detect_fused_r2rml_aggregate` returns `None`, the fused operator is never
    /// built, and q038 reverts to the materialized path (this widening is off).
    fn combine_constrained_class_scan(patterns: &[Pattern]) -> Option<R2rmlPattern> {
        // A lone class scan is already the single-`[R2rml]` arm; a single const
        // scan has no class to resolve its TriplesMap against. The shape is a class
        // + at least one constraint, i.e. ≥ 2 patterns.
        if patterns.len() < 2 {
            return None;
        }
        let mut r2rml: Vec<&R2rmlPattern> = Vec::with_capacity(patterns.len());
        for p in patterns {
            match p {
                Pattern::R2rml(rp) => r2rml.push(rp),
                _ => return None, // a non-R2RML pattern present → not this shape
            }
        }
        // One shared subject VARIABLE (an absent/bound subject → decline: this is a
        // subject-star, not a bound-subject crawl or a cross-subject FK join).
        let subject = r2rml[0].subject_var?;
        if r2rml
            .iter()
            .any(|rp| rp.subject_var != Some(subject) || rp.subject_constant.is_some())
        {
            return None;
        }
        let mut class_base: Option<R2rmlPattern> = None;
        let mut constraints: Vec<(String, ObjectConstant)> = Vec::new();
        for rp in &r2rml {
            // A pure class scan: a class filter and NOTHING else attached.
            let is_pure_class = rp.class_filter.is_some()
                && rp.predicate_filter.is_none()
                && rp.object_var.is_none()
                && rp.object_constant.is_none()
                && rp.predicate_var.is_none()
                && rp.type_var.is_none()
                && rp.triples_map_iri.is_none()
                && rp.class_prune_hint.is_none()
                && rp.star_bindings.is_empty()
                && rp.star_constraints.is_empty();
            // A scalar const-object equality: predicate + object constant only (the
            // standalone shape the rewrite emits for a const member with no
            // var-object base to fold onto).
            let is_const_object = rp.predicate_filter.is_some()
                && rp.object_constant.is_some()
                && rp.class_filter.is_none()
                && rp.object_var.is_none()
                && rp.predicate_var.is_none()
                && rp.type_var.is_none()
                && rp.triples_map_iri.is_none()
                && rp.class_prune_hint.is_none()
                && rp.star_bindings.is_empty()
                && rp.star_constraints.is_empty();
            if is_pure_class {
                if class_base.is_some() {
                    return None; // two class scans → ambiguous base → decline
                }
                class_base = Some((*rp).clone());
            } else if is_const_object {
                constraints.push((rp.predicate_filter.clone()?, rp.object_constant.clone()?));
            } else {
                return None; // a var-object / mixed / RefObjectMap member → not this shape
            }
        }
        let mut base = class_base?; // must be exactly one pure class scan
        if constraints.is_empty() {
            return None; // no constraint to fold (a lone class is the single arm)
        }
        base.star_constraints = constraints;
        Some(base)
    }

    /// E2: whether a row satisfies EVERY resolved constraint — the existence-filter
    /// semantics of the normal scan (`operator.rs:2019`): each constraint predicate
    /// must materialize an object equal to its constant; a null/missing object
    /// fails. Reuses `materialize_object_from_batch` + `object_column_is_numeric` +
    /// `rdf_term_eq_object_constant_cached`, so a fused constraint is byte-parity
    /// with the materialized answer.
    fn row_satisfies_constraints(
        checks: &[ResolvedConstraint],
        batch: &ColumnBatch,
        row: usize,
    ) -> Result<bool> {
        for c in checks {
            let numeric = object_column_is_numeric(&c.pom, batch);
            let matched = materialize_object_from_batch(&c.pom.object_map, batch, row)?
                .is_some_and(|term| {
                    rdf_term_eq_object_constant_cached(
                        &term,
                        &c.constant,
                        numeric,
                        c.canon.as_deref(),
                    )
                });
            if !matched {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// FAMILY-C: the single chain pattern that owns EVERY variable a FILTER
    /// references — the pattern whose scan phase can evaluate the residual — or
    /// `None` to DECLINE the fuse. Mirrors [`Self::route_group_key_sources`]: for
    /// each filter var, exactly one chain pattern must bind it as a scalar object.
    /// - 0 matches → the var is not a scalar object on the chain (e.g. it is a
    ///   subject, or bound only outside the join) → decline;
    /// - ≥2 matches → the var is an object in two patterns, a cross-source
    ///   value-equality the single-scan fold cannot enforce → decline;
    /// - the filter references vars owned by ≥2 DIFFERENT patterns → the residual
    ///   spans more than one scan phase (fact fold vs a dim map-build) and cannot
    ///   be applied in one pass without materializing the join → decline.
    ///
    /// The caller further restricts the owner to the FACT (index 0) or the
    /// TERMINAL dim (last index); an interior-dim owner declines (symmetric with
    /// the interior-dim group-key decline in `route_group_key_sources`). A var
    /// that routes here but is a `RefObjectMap`/template object still declines
    /// downstream in `build_filter_plan` (`object_map_for_var`).
    fn route_filter_source(chain: &[&R2rmlPattern], filter_vars: &[VarId]) -> Option<usize> {
        let mut owner: Option<usize> = None;
        for v in filter_vars {
            let mut src: Option<usize> = None;
            for (i, p) in chain.iter().enumerate() {
                if Self::predicate_for_var(p, *v).is_some() {
                    if src.is_some() {
                        return None; // var bound as an object on ≥2 patterns
                    }
                    src = Some(i);
                }
            }
            let src = src?; // var bound nowhere on the chain
            match owner {
                None => owner = Some(src),
                Some(o) if o == src => {}
                Some(_) => return None, // filter spans ≥2 patterns
            }
        }
        owner
    }

    /// FAMILY-C: evaluate a resolved [`FilterPlan`] against one row of a scanned
    /// batch, exactly as `next_batch` evaluates `Resolved.filter` over the fact
    /// batch — so a DIM-side filter (applied during the FK→GKey map build) is
    /// byte-parity with the fact-side filter, the single-table filter, and the
    /// materialized `FilterOperator`.
    ///
    /// A referenced column that is NULL/absent materializes no term: the R2RML
    /// star emits no triple for it, so the BGP member is unbound and the row
    /// DROPS (`Ok(false)`) — the same row-drop the single-table path enforces via
    /// `validity_cols` before its filter runs, applied here inline BECAUSE the dim
    /// scan does not otherwise null-check a non-group-key filter column. This
    /// preserves error semantics for `!BOUND`/`COALESCE`-style filters (a naive
    /// "null → Unbound → let the boolean demote" would wrongly KEEP a
    /// `FILTER(!BOUND(?x))` row the materialized BGP drops). Non-null rows evaluate
    /// the prepared expression non-strict: a demotable error ⇒ `false` ⇒ excluded,
    /// identical to the materialized operator and `passes_filters`.
    fn row_passes_filter_plan(
        fp: &FilterPlan,
        batch: &ColumnBatch,
        row: usize,
        ctx: &ExecutionContext<'_>,
    ) -> Result<bool> {
        let mut binds: Vec<Binding> = Vec::with_capacity(fp.eval_objmaps.len());
        for om in &fp.eval_objmaps {
            match materialize_object_from_batch(om, batch, row)? {
                Some(term) => binds.push(fp.encoder.encode(&term)),
                None => return Ok(false), // null filter-member column ⇒ BGP row-drop
            }
        }
        let rv = BindingRow::new(&fp.eval_vars, &binds);
        fp.prepared.eval_to_bool_non_strict(&rv, Some(ctx))
    }

    async fn resolve_join_at_open(
        &self,
        ctx: &ExecutionContext<'_>,
        pats: &[&R2rmlPattern],
        mapping: &CompiledR2rmlMapping,
    ) -> Result<Option<Resolved>> {
        // FAMILY-C: a row-level FILTER over the join is NO LONGER a blanket decline.
        // It is routed (below, once the chain + TriplesMaps are known) to the single
        // pattern that owns every filter var and applied in that pattern's scan
        // phase — a FACT-side filter in the fact fold (`next_batch`, via
        // `Resolved.filter`), a TERMINAL-dim filter during the FK→GKey map build.
        // Anything the port cannot resolve soundly still declines (`Ok(None)` →
        // materialize); see `route_filter_source` + `build_filter_plan` and the
        // decline enumeration at the routing site. (HAVING is still applied by a
        // wrapping operator, not here.) This widening rides
        // `FLUREE_FUSED_R2RML_AGG_JOIN` — with the join sub-switch off, this method
        // is never reached and a filtered join reverts to materialize.
        //
        // E2 (slice-1.5): a folded constant-object constraint (star_constraints,
        // e.g. a dim `?prod ex:isCurrent true` or a fact-side flag) is no longer a
        // blanket decline — the fold APPLIES it (dim-side while building the FK→GKey
        // map, fact-side in the value fold), resolved below once the TriplesMaps are
        // known. A constraint that does not resolve to a scalar column still
        // declines (in `resolve_star_constraint_checks`).
        // Order the patterns into a linear `fact → dim1 → … → dimk` chain (single
        // ref-join per hop, no branch, no cycle). `join_vars[h]` is dim_{h+1}'s
        // subject var — the object bound by the hop-`h` RefObjectMap.
        let (chain, join_vars) = match Self::order_chain(pats) {
            Some(c) => c,
            None => {
                // P3: a non-linear shape may be the branching-star multi-fact join
                // (crt_join_reorder class). Gated by the P3 switch, the branching
                // resolver builds the SEMI-JOIN membership + the GROUP-KEY linear
                // resolution and FUSES; it declines (`Ok(None)` → materialize) on any
                // shape outside the admitted class. With the switch OFF this is the
                // pre-P3 decline (byte-identical), so a branching shape reverts to the
                // generic pipeline wholesale.
                if self.multifact {
                    if let Some(star) =
                        Self::decompose_branching_star(pats, &self.group_by, self.multifact_gen)
                    {
                        return self
                            .resolve_branching_star_at_open(ctx, mapping, star)
                            .await;
                    }
                }
                return Ok(None);
            }
        };
        self.resolve_linear_chain_at_open(ctx, mapping, chain, join_vars, &[], Vec::new())
            .await
    }

    /// Resolve a fused aggregate over an already-ordered linear `fact → dim1 → … →
    /// dimk` FK chain. Shared by the pure-linear join path
    /// ([`Self::resolve_join_at_open`]) and the P3 branching-star's GROUP-KEY branch
    /// ([`Self::resolve_branching_star_at_open`]).
    ///
    /// `strip_fact_fk_vars` are fact object vars that are FK roots of OTHER branches
    /// (the SEMI-JOIN branches) — they are covered by `semi_joins` (membership probes),
    /// NOT scalar/group objects, so they are excluded from the fact's required-object
    /// validity here (their FK child columns are still null-dropped + projected via each
    /// set's `fact_fk_cols`). `semi_joins` carries one resolved SEMI-JOIN membership set
    /// per semi-join branch (one for #1582's K=1, ≥2 for S1), threaded into the returned
    /// `Resolved` for the fold probe. Both are empty on the pure-linear path, making it
    /// byte-identical to pre-P3.
    async fn resolve_linear_chain_at_open(
        &self,
        ctx: &ExecutionContext<'_>,
        mapping: &CompiledR2rmlMapping,
        chain: Vec<&R2rmlPattern>,
        join_vars: Vec<VarId>,
        strip_fact_fk_vars: &[VarId],
        semi_joins: Vec<SemiJoinSet>,
    ) -> Result<Option<Resolved>> {
        let fact_p = chain[0];
        let terminal_p = *chain.last().expect("order_chain returns ≥2 patterns");
        let Some(fact_tm) = Self::resolve_triples_map(fact_p, mapping) else {
            return Ok(None);
        };

        // Resolve each hop's single-column FK: `hops[h]` connects `chain[h]` →
        // `chain[h+1]` via a RefObjectMap on `chain[h]`'s TriplesMap. Each entry is
        // (child cols on the source table, parent join cols on the next dim, next
        // dim's TriplesMap). The next dim's TM is the RefObjectMap's authoritative
        // `parent_triples_map` (correct even under a shared group-attr predicate).
        let mut hops: Vec<(Vec<String>, Vec<String>, &TriplesMap)> =
            Vec::with_capacity(join_vars.len());
        let mut src_tm = fact_tm;
        for (h, &jv) in join_vars.iter().enumerate() {
            let Some(join_pred) = Self::predicate_for_var(chain[h], jv) else {
                return Ok(None);
            };
            let rom = src_tm.predicate_object_maps.iter().find_map(|pom| {
                if pom.predicate_map.as_constant() == Some(join_pred) {
                    if let ObjectMap::RefObjectMap(rom) = &pom.object_map {
                        return Some(rom);
                    }
                }
                None
            });
            let Some(rom) = rom else {
                return Ok(None);
            };
            // Single-column FK per hop (the 6b constraint).
            if rom.join_conditions.len() != 1 {
                return Ok(None);
            }
            let Some(parent_tm) = mapping.triples_maps.get(&rom.parent_triples_map) else {
                return Ok(None);
            };
            hops.push((
                rom.child_columns()
                    .iter()
                    .map(|s| (*s).to_string())
                    .collect(),
                rom.parent_columns()
                    .iter()
                    .map(|s| (*s).to_string())
                    .collect(),
                parent_tm,
            ));
            src_tm = parent_tm;
        }
        let terminal_tm = hops.last().expect("≥1 hop for a join").2;

        // E2: resolve each participating pattern's folded constant-object
        // constraints to per-row scalar-column checks against its TriplesMap.
        // `fact_checks` guards the fact fold; `dim_checks[h]` guards `chain[h+1]`
        // (the dim reached by hop `h`). A constraint that does not resolve to a
        // scalar column declines the fuse (falls back to the materialize path), so
        // a shape the fold cannot enforce is never silently ignored (no over-count).
        let Some(fact_checks) = Self::resolve_star_constraint_checks(fact_p, fact_tm) else {
            return Ok(None);
        };
        let mut dim_checks: Vec<Vec<ResolvedConstraint>> = Vec::with_capacity(hops.len());
        for (h, hop) in hops.iter().enumerate() {
            let Some(checks) = Self::resolve_star_constraint_checks(chain[h + 1], hop.2) else {
                return Ok(None);
            };
            dim_checks.push(checks);
        }

        // W4-2: GROUP BY keys may resolve on FACT columns AND/OR the terminal dim's
        // attribute columns (a MIXED rollup like #7's `shipMethod` (fact) + `yearNum`
        // (dim)). Route each key to its single source (gate Q1: exactly one
        // participating pattern, else decline — `route_group_key_sources`), then
        // resolve its column on that pattern's TriplesMap. `group_cols` holds one
        // GroupCol per GROUP BY position (used for BOTH the output binding and a
        // fact-inline `key_at`); `group_key_plan` tags each position Fact/Dim; the
        // dim-subset (`dim_group_cols`/`dim_attr_cols`) feeds the FK→GKey map, and
        // the fact-subset columns (`fact_key_cols`) join the fact scan projection.
        let Some(sources) = Self::route_group_key_sources(&chain, &self.group_by) else {
            return Ok(None);
        };
        let last_idx = chain.len() - 1;
        let mut group_cols = Vec::with_capacity(self.group_by.len());
        let mut group_key_plan = Vec::with_capacity(self.group_by.len());
        let mut dim_group_cols: Vec<GroupCol> = Vec::new();
        let mut dim_attr_cols: Vec<String> = Vec::new();
        let mut fact_key_cols: Vec<String> = Vec::new();
        for (gv, &src) in self.group_by.iter().zip(&sources) {
            // v1: the source is the FACT (chain index 0) or the TERMINAL dim (last).
            let is_fact = src == 0;
            let (src_p, src_tm): (&R2rmlPattern, &TriplesMap) = if is_fact {
                (fact_p, fact_tm)
            } else {
                debug_assert_eq!(src, last_idx, "route admits only fact or terminal");
                (terminal_p, terminal_tm)
            };
            let Some((col, datatype)) = Self::scalar_column_for_var(src_p, src_tm, *gv) else {
                return Ok(None);
            };
            // Q2 lang/IRI admission gate, applied on the KEY'S OWN source pattern
            // (fact OR dim): the `xsd:string` default below is a PLAIN-LITERAL
            // assumption; a language-tagged (rdf:langString) or IRI-/blank-node-typed
            // key would be mis-encoded as an xsd:string literal, disagreeing with the
            // materialized term. Decline (decline-only) — symmetric across sources.
            if !Self::group_key_col_is_plain_literal(src_p, src_tm, *gv) {
                return Ok(None);
            }
            // A column ObjectMap with no `rr:datatype` maps to `xsd:string` (the
            // R2RML natural mapping for an un-annotated plain-literal column); the
            // generic materialize path's `LiteralEncoder` applies the same default,
            // so the group key is byte-identical (parity by construction).
            let dt_iri = datatype.as_deref().unwrap_or(fluree_vocab::xsd::STRING);
            let Some(kind) = group_kind(Some(dt_iri)) else {
                return Ok(None);
            };
            let Some(dt_sid) = ctx.encode_iri(dt_iri) else {
                return Ok(None);
            };
            let gcol = GroupCol {
                column: col.clone(),
                kind,
                dt_sid,
            };
            if is_fact {
                group_key_plan.push(KeySource::Fact);
                fact_key_cols.push(col);
            } else {
                // The join path has ONE resolver (the terminal dim's FK→GKey map);
                // every dim-sourced key is a slot within it (resolver 0).
                group_key_plan.push(KeySource::Dim {
                    resolver: 0,
                    slot: dim_group_cols.len(),
                });
                dim_attr_cols.push(col);
                dim_group_cols.push(gcol.clone());
            }
            group_cols.push(gcol);
        }
        // A join fold must actually group (an implicit aggregate over a join is
        // not this shape).
        if group_cols.is_empty() {
            return Ok(None);
        }

        // FAMILY-C: route the row-level FILTER (if any) to the single participating
        // pattern that owns EVERY referenced variable, and build its FilterPlan
        // there. Two sound placements, one owner:
        //   - the FACT (chain index 0) → applied per fact row in `next_batch` via
        //     the returned `Resolved.filter` (the exact machinery the single-table
        //     path uses; the fact row-validity already null-drops the filter's
        //     member columns before the filter, BGP parity), OR
        //   - the TERMINAL dim (last index) → applied per dim row during the
        //     FK→GKey map build below (`row_passes_filter_plan`), so a fact row
        //     probing a filtered-out dim key drops.
        // DECLINES (Ok(None) → materialize) — each a soundness line, enumerated:
        //   (a) a var-free/constant filter (no per-row residual we model);
        //   (b) a filter var bound as an object on ≥2 chain patterns, or spanning
        //       ≥2 patterns (fact AND dim, or two dims) — `route_filter_source`;
        //   (c) an INTERIOR-dim owner (v1, symmetric with the interior-dim
        //       group-key decline);
        //   (d) a filter var that is a `RefObjectMap` FK / template / constant /
        //       multi-valued object — `build_filter_plan` → `object_map_for_var`;
        //   (e) EXISTS/NOT-EXISTS/subquery filters and any expression the
        //       single-table `PreparedBoolExpression` cannot evaluate never reach
        //       here soundly: `detect_fused_r2rml_aggregate` only captures a single
        //       `Pattern::Filter(expr)` that embeds no EXISTS (a standalone
        //       FILTER EXISTS lowers to a sub-pattern, not a `Pattern::Filter`, so
        //       the GRAPH body carries a non-Triple/Filter pattern and detection
        //       returns None), and language-/IRI-typed comparisons demote exactly
        //       as they do on the single-table path (same evaluator, same encoder).
        let mut fact_filter: Option<FilterPlan> = None;
        let mut fact_filter_cols: Vec<String> = Vec::new();
        let mut terminal_dim_filter: Option<FilterPlan> = None;
        let mut terminal_filter_cols: Vec<String> = Vec::new();
        if let Some(expr) = &self.filter {
            let fvars = expr.referenced_vars();
            if fvars.is_empty() {
                return Ok(None); // (a)
            }
            let Some(src) = Self::route_filter_source(&chain, &fvars) else {
                return Ok(None); // (b)
            };
            if src == 0 {
                let Some(fp) =
                    Self::build_filter_plan(fact_p, fact_tm, expr, ctx, &mut fact_filter_cols)
                else {
                    return Ok(None); // (d) on the fact
                };
                fact_filter = Some(fp);
            } else if src == last_idx {
                let Some(fp) = Self::build_filter_plan(
                    terminal_p,
                    terminal_tm,
                    expr,
                    ctx,
                    &mut terminal_filter_cols,
                ) else {
                    return Ok(None); // (d) on the terminal dim
                };
                terminal_dim_filter = Some(fp);
            } else {
                return Ok(None); // (c) interior-dim filter
            }
        }

        // Aggregates fold from the FACT scan.
        let mut projection: Vec<String> = Vec::new();
        let mut minmax_folds: Vec<MinMaxFold> = Vec::new();
        let Some((folds, expr_folds)) =
            self.resolve_agg_folds(fact_p, fact_tm, &mut projection, &mut minmax_folds)
        else {
            return Ok(None);
        };
        // MIN/MAX candidate terms materialize from the FACT scan, so the encoder is
        // built from the fact TriplesMap (same datatype Sids the generic path uses).
        let minmax_encoder =
            (!minmax_folds.is_empty()).then(|| LiteralEncoder::build(fact_tm, ctx.active_snapshot));

        // Fact-side row-validity: the subject template columns, the first hop's FK
        // child columns (a null FK ⇒ no ref triple ⇒ row drops), and every scalar
        // measure/object column EXCEPT the first join var (a RefObjectMap object,
        // covered by the FK cols).
        let fact_fk_cols = hops[0].0.clone();
        let first_join_var = join_vars[0];
        let mut validity_cols: Vec<String> = fact_tm
            .subject_map
            .template
            .as_deref()
            .map(extract_template_columns)
            .unwrap_or_default();
        if let Some(c) = &fact_tm.subject_map.column {
            validity_cols.push(c.clone());
        }
        validity_cols.extend(fact_fk_cols.iter().cloned());
        let mut fact_obj_vars: Vec<VarId> = fact_p.object_var.into_iter().collect();
        fact_obj_vars.extend(fact_p.star_bindings.iter().map(|(_, v)| *v));
        for v in fact_obj_vars {
            // Skip this chain's own FK to dim1 (a RefObjectMap object, covered by the
            // FK cols) and — P3/S1 — any other branch's FK root (a SEMI-JOIN FK, covered
            // by that set's `fact_fk_cols` below). Both are FK objects, not scalars.
            if v == first_join_var || strip_fact_fk_vars.contains(&v) {
                continue;
            }
            let Some((col, _)) = Self::scalar_column_for_var(fact_p, fact_tm, v) else {
                return Ok(None);
            };
            validity_cols.push(col);
        }
        // P3 + S1: each SEMI-JOIN branch FK is a fact object (an FK to that branch's
        // root), stripped from the scalar/group objects above. Every set's child columns
        // must still null-drop the fact row (a null FK ⇒ no branch triple ⇒ the inner
        // join drops the row) and be projected so `next_batch` can read them to probe the
        // membership sets. Empty (no-op) on the pure-linear path.
        for sj in &semi_joins {
            validity_cols.extend(sj.fact_fk_cols.iter().cloned());
        }
        for c in &validity_cols {
            projection.push(c.clone());
        }
        validity_cols.sort();
        validity_cols.dedup();
        // E2: scan the fact-side constraint columns so the fold can enforce them.
        for c in &fact_checks {
            projection.push(c.column().to_string());
        }
        // W4-2: scan the fact-side group-key columns so `key_at` reads them inline.
        // (A fact group key is a fact object var, hence already in validity_cols +
        // projection above; pushed explicitly so the fold's key read never relies on
        // that coincidence, and a null fact key still drops via validity_cols.)
        for c in &fact_key_cols {
            projection.push(c.clone());
        }
        // FAMILY-C: scan the fact-side FILTER columns so `next_batch` can evaluate
        // the residual per fact row. (A fact filter var is a fact object var, hence
        // already in validity_cols + projection; pushed explicitly for the same
        // reason as the group-key columns above. Empty unless the filter is
        // fact-owned.)
        for c in &fact_filter_cols {
            projection.push(c.clone());
        }
        projection.sort();
        projection.dedup();

        let Some(fact_table) = fact_tm.table_name().map(str::to_string) else {
            return Ok(None);
        };
        let table_provider = ctx.r2rml_table_provider.ok_or_else(|| {
            QueryError::InvalidQuery("R2RML table provider not configured".to_string())
        })?;
        let as_of_t = if ctx.explicit_dataset().is_some() {
            None
        } else {
            Some(ctx.to_t)
        };
        let gs = &fact_p.graph_source_id;

        // PR-8 slice 1: warm the whole chain's catalog contexts CONCURRENTLY
        // before the serial dim + fact scans below, so the per-table `loadTable`
        // GETs overlap instead of summing (measured cold: q008's 3 GETs ~4.99s
        // serial). Best-effort (see `prefetch_tables`); the dim scans here and the
        // fact scan in `next_batch` share `self.session`, so one warm covers every
        // scan in this operator.
        if super::parallel_catalog_resolution_enabled() {
            let mut chain_tables: Vec<String> = Vec::with_capacity(hops.len() + 1);
            chain_tables.push(fact_table.clone());
            for (_, _, dim_tm) in &hops {
                if let Some(t) = dim_tm.table_name() {
                    chain_tables.push(t.to_string());
                }
            }
            table_provider.prefetch_tables(gs, &chain_tables).await;
        }

        // Build the composed group-key resolver, scanning each small dim ONCE from
        // the terminal dim back toward the fact. A dim row is kept only when its
        // join key AND (terminal) its group attrs / (interior) its FK-to-next are
        // all non-null and the next hop resolved — so a fact-row probe miss folds
        // "dangling FK at any hop" and "null group attr" into one drop, exactly as
        // the chained inner join does.
        //
        // Terminal dim: its join key (last hop's parent cols) → group-key GKeys.
        let (_, terminal_parent_cols, _) = hops.last().expect("≥1 hop");
        let terminal_parent_cols = terminal_parent_cols.clone();
        let Some(terminal_table) = terminal_tm.table_name().map(str::to_string) else {
            return Ok(None);
        };
        let mut terminal_proj = terminal_parent_cols.clone();
        terminal_proj.extend(dim_attr_cols.iter().cloned());
        // E2: scan the terminal dim's constraint columns (a dim flag lives here).
        for c in dim_checks.last().expect("≥1 hop") {
            terminal_proj.push(c.column().to_string());
        }
        // FAMILY-C: scan the terminal dim's FILTER columns so `row_passes_filter_plan`
        // can evaluate the residual per dim row below. Empty unless the filter is
        // terminal-dim-owned.
        for c in &terminal_filter_cols {
            terminal_proj.push(c.clone());
        }
        terminal_proj.sort();
        terminal_proj.dedup();
        let mut map = DimLookup::new();
        {
            let mut s = scan_for_lookup(
                ctx,
                table_provider,
                gs,
                &terminal_table,
                &terminal_proj,
                &[],
                as_of_t,
            )
            .await?;
            while let Some(batch) = s.next().await {
                // Checkpoint the terminal-dim drain (deadline + memory budget): the
                // FK→GKey `map` is fully retained to probe the fact scan, so a large dim
                // aborts typed before OOM instead of buffering unbounded.
                ctx.checkpoint()?;
                let batch = batch?;
                let map_before = map.len();
                // W4-2: read only the DIM-subset group keys (`dim_group_cols`) here;
                // fact-subset keys are read inline from the fact batch at fold time.
                // An all-fact plan leaves this empty, so the map stores `[]` per FK
                // and degenerates to a join-existence set (invariant #1).
                let attr_cols: Vec<Option<KeyColumn>> = dim_group_cols
                    .iter()
                    .map(|g| g.key_column(&batch))
                    .collect();
                let filter_on_cells = terminal_dim_filter
                    .as_ref()
                    .and_then(|fp| CellFilter::of(fp, &batch));
                let keys = KeyColumns::of(&terminal_parent_cols, &batch);
                for row in 0..batch.num_rows {
                    let Some(key) = keys.at(row) else {
                        continue;
                    };
                    // E2: skip a terminal dim row that fails its folded constraint
                    // (a dim flag, e.g. `isCurrent true`); its join key never enters
                    // the map, so fact rows probing it drop — the inner-join +
                    // constraint semantics, applied before the group key is read.
                    if !Self::row_satisfies_constraints(
                        dim_checks.last().expect("≥1 hop"),
                        &batch,
                        row,
                    )? {
                        continue;
                    }
                    // FAMILY-C: skip a terminal dim row that fails the routed
                    // dim-side FILTER (its attributes are functionally determined by
                    // the dim PK, so applying the residual here — before the join key
                    // enters the map — equals applying it post-join; a null filter
                    // member drops the row, BGP parity). No-op unless the filter is
                    // terminal-dim-owned.
                    if let Some(fp) = &terminal_dim_filter {
                        let passes = match &filter_on_cells {
                            Some(on_cells) => on_cells.passes(row)?,
                            None => Self::row_passes_filter_plan(fp, &batch, row, ctx)?,
                        };
                        if !passes {
                            continue;
                        }
                    }
                    let mut gkeys = Vec::with_capacity(dim_group_cols.len());
                    let mut any_null = false;
                    for (g, c) in dim_group_cols.iter().zip(&attr_cols) {
                        let k = g.key_at(c.as_ref(), row);
                        if matches!(k, GKey::Null) {
                            any_null = true;
                            break;
                        }
                        gkeys.push(k);
                    }
                    if any_null {
                        continue;
                    }
                    // Decline the fused plan on ANY duplicate dim join-key (B1: an
                    // equal-value duplicate also under-counts the materialized fan-out,
                    // so it declines too — see `DimLookup::insert_new` for the argument).
                    if !map.insert_new(key, gkeys) {
                        return Ok(None);
                    }
                }
                ctx.record_alloc((map.len() - map_before) * crate::context::GROUP_EST_BYTES);
            }
        }
        // Interior dims: compose from the hop before the terminal back to the fact.
        // `chain[h+1]` is keyed by hop-`h`'s parent cols (its join key) and carries
        // hop-`(h+1)`'s child cols (its FK to the next dim).
        for h in (0..hops.len() - 1).rev() {
            let inter_tm = hops[h].2;
            let Some(inter_table) = inter_tm.table_name().map(str::to_string) else {
                return Ok(None);
            };
            let key_cols = hops[h].1.clone();
            let fk_next_cols = hops[h + 1].0.clone();
            let mut proj = key_cols.clone();
            proj.extend(fk_next_cols.iter().cloned());
            // E2: scan this interior dim's constraint columns.
            for c in &dim_checks[h] {
                proj.push(c.column().to_string());
            }
            proj.sort();
            proj.dedup();
            let mut next_map = DimLookup::new();
            let mut s =
                scan_for_lookup(ctx, table_provider, gs, &inter_table, &proj, &[], as_of_t).await?;
            while let Some(batch) = s.next().await {
                // Checkpoint the interior-dim drain (deadline + memory budget). This is
                // the loop that builds the potentially multi-million-row interior FK→GKey
                // map (`next_map`), so it must be under the same query budget — a large
                // interior dim aborts typed before OOM.
                ctx.checkpoint()?;
                let batch = batch?;
                let next_before = next_map.len();
                let (keys, next_keys) = (
                    KeyColumns::of(&key_cols, &batch),
                    KeyColumns::of(&fk_next_cols, &batch),
                );
                for row in 0..batch.num_rows {
                    let Some(pk) = keys.at(row) else {
                        continue;
                    };
                    let Some(fk_next) = next_keys.at(row) else {
                        continue;
                    };
                    // E2: skip an interior dim row that fails its folded constraint.
                    if !Self::row_satisfies_constraints(&dim_checks[h], &batch, row)? {
                        continue;
                    }
                    if let Some(gkeys) = map.get(&fk_next) {
                        // Same any-duplicate soundness as the terminal scan (B1).
                        if !next_map.insert_new(pk, gkeys.to_vec()) {
                            return Ok(None);
                        }
                    }
                }
                ctx.record_alloc((next_map.len() - next_before) * crate::context::GROUP_EST_BYTES);
            }
            map = next_map;
        }

        // A FILTER the terminal dim owns names no column of the fact's.
        let fact_scan_filters = Self::fold_scan_filters(
            fact_p,
            fact_tm,
            self.filter.as_ref().filter(|_| fact_filter.is_some()),
        );
        let counted_where = (fact_filter.is_none() && fact_checks.is_empty()).then(Vec::new);
        Ok(Some(Resolved {
            pattern: fact_p.clone(),
            table_name: fact_table,
            projection,
            group_cols,
            folds,
            // FAMILY-C: a FACT-side filter is applied per fact row in `next_batch`;
            // `None` when the filter was terminal-dim-owned (already applied during
            // the map build) or absent.
            filter: fact_filter,
            expr_folds,
            validity_cols,
            // The COUNT(*) manifest shortcut is single-table only.
            count_non_null_cols: Vec::new(),
            scan_filters: fact_scan_filters,
            counted_where,
            // The join path is a single terminal-dim resolver (resolver index 0),
            // matching the `KeySource::Dim { resolver: 0, .. }` plan above.
            group_resolvers: vec![GroupKeyResolver {
                fact_fk_cols,
                map: map.built(),
            }],
            semi_joins,
            group_key_plan,
            fact_constraints: fact_checks,
            minmax_folds,
            minmax_encoder,
            // Only a single-table fold deduplicates; a join is admitted only
            // over maps whose rows are distinct solutions.
            dedupe: None,
        }))
    }

    /// P3 (crt_join_reorder class) + S1 (K≥2 generality): resolve a fused aggregate over
    /// a decomposed BRANCHING-STAR join — a fact root with exactly one GROUP-KEY branch
    /// and one-or-more SEMI-JOIN branches (`decompose_branching_star`). Builds one
    /// SEMI-JOIN membership set PER semi-join branch (`build_semi_join_membership`),
    /// then resolves the GROUP-KEY branch as a linear
    /// chain `[root, group_branch.chain…]` via the shared
    /// [`Self::resolve_linear_chain_at_open`], with EVERY semi-join branch's root FK
    /// stripped from the fact's required objects and the membership sets threaded in for
    /// the fold probe (which ANDs them — a fact row survives iff it is a member of every
    /// set). Declines (`Ok(None)` → materialize) on any sub-shape the linear resolver or
    /// any membership build cannot handle soundly. Each set is an independent inner-join
    /// existence test on a distinct root FK, so K sets compose exactly as K chained inner
    /// joins; #1583 (each FK single-valued) applies per set (see [`SemiJoinSet`]).
    async fn resolve_branching_star_at_open(
        &self,
        ctx: &ExecutionContext<'_>,
        mapping: &CompiledR2rmlMapping,
        star: BranchingStar<'_>,
    ) -> Result<Option<Resolved>> {
        let root = star.root;
        // decompose_branching_star's admission guarantees exactly one GROUP-KEY and ≥1
        // SEMI-JOIN; gather them defensively (decline if the group-key is absent).
        let mut group_branch: Option<&Branch> = None;
        let mut semi_branches: Vec<&Branch> = Vec::new();
        for b in &star.branches {
            match b {
                JoinBranch::GroupKey(br) => group_branch = Some(br),
                JoinBranch::SemiJoin(br) => semi_branches.push(br),
            }
        }
        let Some(group_branch) = group_branch else {
            return Ok(None);
        };
        if semi_branches.is_empty() {
            return Ok(None);
        }
        let Some(root_tm) = Self::resolve_triples_map(root, mapping) else {
            return Ok(None);
        };
        // Build every SEMI-JOIN branch's membership set first. A
        // branch it cannot resolve soundly declines the whole fuse. The strip set is
        // every semi-join branch's root FK var — all covered by the membership probes,
        // not scalar/group objects.
        let mut semi_joins: Vec<SemiJoinSet> = Vec::with_capacity(semi_branches.len());
        let mut strip: Vec<VarId> = Vec::with_capacity(semi_branches.len());
        // KNOWN CEILING (id=3717398042, non-blocking): two semi-branches touching the
        // SAME dim table each scan it independently and hold their own key map. Unlike
        // the S2 ref-IRI dedup above, a semi-join membership SET's contents depend on the
        // branch's own constraints (the s1_same_table shape filters buyer='Enterprise' vs
        // seller='SMB' on the SAME Customer table), so a (parent_tm, parent_cols) share is
        // NOT sound here — a sound dedup needs a full-signature key (constraints + next-hop)
        // or a scan-once-build-N-filtered-sets refactor. Left as a tracked follow-on (the
        // independent builds are sound; see s1_same_table_semi_branches_independent) rather
        // than folded into this PR. See also the ScanFilter-pushdown ceiling: the membership
        // scan intentionally passes no filters/top-k — it must see ALL of a key's rows to
        // tell whether they mint one subject and agree BEFORE the constraint filter, so a
        // full resident dim scan + resident key map is a structural cost of this approach.
        for semi_branch in &semi_branches {
            let Some(sj) = self
                .build_semi_join_membership(ctx, mapping, root, root_tm, semi_branch)
                .await?
            else {
                return Ok(None);
            };
            semi_joins.push(sj);
            strip.push(semi_branch.root_join_var);
        }
        // The GROUP-KEY branch resolves as the linear chain [root, group_branch.chain…]
        // (root → group_branch.head via group_branch.root_join_var, then the branch's
        // own within-chain joins). Every SEMI-JOIN root FK var is stripped from the
        // fact's required scalar objects — each is covered by a membership probe.
        let mut chain: Vec<&R2rmlPattern> = Vec::with_capacity(group_branch.chain.len() + 1);
        chain.push(root);
        chain.extend(group_branch.chain.iter().copied());
        let mut join_vars: Vec<VarId> = Vec::with_capacity(group_branch.join_vars.len() + 1);
        join_vars.push(group_branch.root_join_var);
        join_vars.extend(group_branch.join_vars.iter().copied());
        self.resolve_linear_chain_at_open(ctx, mapping, chain, join_vars, &strip, semi_joins)
            .await
    }

    /// P3 SEMI-JOIN membership build (crt_join_reorder class).
    ///
    /// The branch is a linear FK sub-chain `root ─root_join_var→ chain[0] ─…→
    /// chain[m-1]`, its terminal carrying the membership constraint (e.g.
    /// `order → customer[segment="Enterprise"]`). Returns the set of ROOT-FK join keys
    /// whose chain — resolved the way the generic pipeline resolves it — satisfies
    /// every constraint. The generic pipeline joins each FK to every subject its parent
    /// key matches (`build_parent_lookup`), so a fact row counts once per joined
    /// subject; a set counts it once, so each level admits only a key whose rows all
    /// mint ONE subject and agree on its constraint result and next-hop FK, and
    /// declines otherwise. Composed terminal→root: admit a key iff its row passes its
    /// own constraints AND (interior) its next-hop FK is in the next level's admitted
    /// set.
    ///
    /// Bounded: each level's key map is charged via `record_alloc` and the scan
    /// loop `checkpoint`s per batch, so an oversized branch aborts typed
    /// (`MemoryBudgetExceeded`, 507) before OOM — the same fail-loud shape
    /// `build_parent_lookup` uses. Declines (`Ok(None)` → materialize) on any hop that
    /// is not a single-column `RefObjectMap`, a missing parent TM/table, or a
    /// constraint not reducible to a scalar column.
    ///
    /// The build DECLINES a key minting two subjects (#1583, see [`SemiJoinSet`]) and a
    /// same-key/same-subject SCD-2 collision whose rows disagree on the constraint
    /// result or next-hop FK (id=3717339904) — keeping one row would let scan order
    /// decide the answer. It declines exactly when some key's rows are not all alike,
    /// so whether it declines does not depend on the order a level's rows arrive in.
    async fn build_semi_join_membership(
        &self,
        ctx: &ExecutionContext<'_>,
        mapping: &CompiledR2rmlMapping,
        root: &R2rmlPattern,
        root_tm: &TriplesMap,
        branch: &Branch<'_>,
    ) -> Result<Option<SemiJoinSet>> {
        use std::collections::hash_map::Entry;
        let table_provider = ctx.r2rml_table_provider.ok_or_else(|| {
            QueryError::InvalidQuery("R2RML table provider not configured".to_string())
        })?;
        let as_of_t = if ctx.explicit_dataset().is_some() {
            None
        } else {
            Some(ctx.to_t)
        };
        let gs = &root.graph_source_id;

        let chain = &branch.chain;
        let m = chain.len();
        if m == 0 {
            return Ok(None); // a branch with no dim is not a semi-join (defensive)
        }
        // A chain pattern's VAR-OBJECT members OTHER than its next-hop FK impose a BGP
        // existence requirement (the object column must be non-null for the triple to
        // match) — and, across two branches sharing the object var, a cross-branch
        // equality — NEITHER of which this membership build honors: it projects
        // only join / subject / constraint / next-FK columns and never consults a bound
        // object member. Silently dropping one OVER-ADMITS the root FK (e.g.
        // `?c :segment "Enterprise" ; :region ?r` with a null region admits a customer
        // the generic BGP excludes). The rewrite's subject-star fold puts the FIRST
        // var-object member in `object_var` and only ADDITIONAL members in
        // `star_bindings` (rewrite.rs; pinned by
        // `rewrite_emits_single_var_member_semijoin_terminal_as_object_var`), so BOTH
        // fields must be checked — a star_bindings-only guard misses the common
        // single-member shape. The ONLY var-object member a chain pattern may carry is
        // the FK to its next hop — a branch join var, consumed by the hop resolution
        // below. Any other declines to the generic path (never over-admit); this also
        // closes the K>=2 cross-branch shared-var correlation case for both fields.
        // Honoring one is a follow-on (project the column + a per-column non-null drop +
        // a cross-branch shared-var equality pass). Declining HERE — before the
        // chain-constraint gather and projection below — is why neither needs
        // object_var handling.
        if chain.iter().any(|p| {
            p.object_var.is_some_and(|v| !branch.join_vars.contains(&v))
                || p.star_bindings
                    .iter()
                    .any(|(_, v)| !branch.join_vars.contains(v))
        }) {
            return Ok(None);
        }
        // Per-hop FK resolution. hop `h` connects source `h` (index 0 = root, then
        // chain[0..m-1]) to chain[h] via join var (root_join_var, then branch.join_vars):
        // (child cols on the source, parent cols on chain[h], chain[h]'s TM). Single-
        // column FK per hop (the 6b constraint). `chain_tms[h]` is chain[h]'s TM.
        let mut hop_join_vars: Vec<VarId> = Vec::with_capacity(m);
        hop_join_vars.push(branch.root_join_var);
        hop_join_vars.extend(branch.join_vars.iter().copied());
        if hop_join_vars.len() != m {
            return Ok(None); // malformed branch (decompose guarantees this shape)
        }
        let mut src_pats: Vec<&R2rmlPattern> = Vec::with_capacity(m);
        src_pats.push(root);
        src_pats.extend(chain.iter().take(m - 1).copied());
        let mut hops: Vec<(Vec<String>, Vec<String>)> = Vec::with_capacity(m);
        let mut chain_tms: Vec<&TriplesMap> = Vec::with_capacity(m);
        let mut src_tm = root_tm;
        for h in 0..m {
            let Some(join_pred) = Self::predicate_for_var(src_pats[h], hop_join_vars[h]) else {
                return Ok(None);
            };
            let rom = src_tm.predicate_object_maps.iter().find_map(|pom| {
                if pom.predicate_map.as_constant() == Some(join_pred) {
                    if let ObjectMap::RefObjectMap(rom) = &pom.object_map {
                        return Some(rom);
                    }
                }
                None
            });
            let Some(rom) = rom else {
                return Ok(None);
            };
            if rom.join_conditions.len() != 1 {
                return Ok(None); // single-column FK per hop (6b)
            }
            let Some(parent_tm) = mapping.triples_maps.get(&rom.parent_triples_map) else {
                return Ok(None);
            };
            hops.push((
                rom.child_columns()
                    .iter()
                    .map(|s| (*s).to_string())
                    .collect(),
                rom.parent_columns()
                    .iter()
                    .map(|s| (*s).to_string())
                    .collect(),
            ));
            chain_tms.push(parent_tm);
            src_tm = parent_tm;
        }
        // Each chain pattern's folded constant-object constraints, resolved to scalar-
        // column checks against ITS TM (a constraint that is not a scalar column
        // declines the fuse — never silently dropped, so no over-admission).
        let mut chain_checks: Vec<Vec<ResolvedConstraint>> = Vec::with_capacity(m);
        for h in 0..m {
            // Gather star_constraints AND the standalone const-object form: the
            // semi-join terminal's constraint (`?c segment "Enterprise"`) is emitted
            // standalone by the rewrite, so reading only star_constraints would admit
            // every row (silent over-count). Declines if a constraint can't resolve to
            // a scalar column.
            let Some(checks) = Self::resolve_pattern_constraints(chain[h], chain_tms[h]) else {
                return Ok(None);
            };
            chain_checks.push(checks);
        }

        // Build the admitted key set per level, terminal (m-1) → root (0). `admitted`
        // after level `i` = the set of hop[i].parent-key values whose chain from
        // chain[i] onward satisfies every constraint.
        let mut admitted: std::collections::HashSet<Vec<String>> = std::collections::HashSet::new();
        for level in (0..m).rev() {
            let tm = chain_tms[level];
            let Some(table) = tm.table_name().map(str::to_string) else {
                return Ok(None);
            };
            let is_terminal = level == m - 1;
            // This level's own join key (the columns hop `level` probes it by).
            let parent_cols = hops[level].1.clone();
            // chain[level]'s FK to the NEXT hop (interior levels only).
            let next_fk_cols: Vec<String> = if is_terminal {
                Vec::new()
            } else {
                hops[level + 1].0.clone()
            };
            let checks = &chain_checks[level];

            let mut proj = parent_cols.clone();
            if let Some(t) = tm.subject_map.template.as_deref() {
                proj.extend(extract_template_columns(t));
            }
            if let Some(c) = &tm.subject_map.column {
                proj.push(c.clone());
            }
            for c in checks {
                proj.push(c.column().to_string());
            }
            proj.extend(next_fk_cols.iter().cloned());
            proj.sort();
            proj.dedup();

            // key → its one subject's row bookkeeping.
            let mut kept: std::collections::HashMap<Vec<String>, KeptChainRow> =
                std::collections::HashMap::new();
            let mut s =
                scan_for_lookup(ctx, table_provider, gs, &table, &proj, &[], as_of_t).await?;
            while let Some(batch) = s.next().await {
                // Bound the build: charge each new key + checkpoint per batch,
                // so an oversized branch aborts typed before OOM (build_parent_lookup
                // parity).
                ctx.checkpoint()?;
                let batch = batch?;
                let kept_before = kept.len();
                for row in 0..batch.num_rows {
                    let Some(key) = get_join_key_from_batch(&parent_cols, &batch, row) else {
                        continue; // null join key → never matched (skip, as build_parent_lookup does)
                    };
                    let subject = match materialize_subject_from_batch(&tm.subject_map, &batch, row)
                    {
                        Ok(Some(t)) => t,
                        _ => continue, // null / non-materializable subject → skip
                    };
                    let passes_own = Self::row_satisfies_constraints(checks, &batch, row)?;
                    let next_fk = if is_terminal {
                        None
                    } else {
                        get_join_key_from_batch(&next_fk_cols, &batch, row)
                    };
                    // One subject per key: a membership set counts a fact row once,
                    // while the generic join counts it once per subject its key
                    // matches (#1583), so a key minting a second subject declines.
                    // The kept row's `passes_own` + `next_fk` decide membership.
                    match kept.entry(key) {
                        Entry::Vacant(v) => {
                            v.insert(KeptChainRow {
                                subject,
                                passes_own,
                                next_fk,
                            });
                        }
                        Entry::Occupied(e) => {
                            // id=3717339904 (SCD-2 same-key/same-subject gap): two dim
                            // rows sharing the join key that mint the SAME subject but
                            // disagree on `passes_own` (the constraint result) or
                            // `next_fk` (the next hop) are the normal SCD-2 case (multiple
                            // versions per key, same subject template, differing on
                            // IS_CURRENT / a versioned FK). Keeping one row per key would
                            // keep whichever row the scan hit first — a scan-order-dependent
                            // ANSWER (the generic chained join materializes every version's
                            // triples; this fold tests one).
                            // Decline to the generic path. An IDENTICAL duplicate (same
                            // subject, same constraint result, same next FK) is benign.
                            if subject != e.get().subject
                                || passes_own != e.get().passes_own
                                || next_fk != e.get().next_fk
                            {
                                return Ok(None);
                            }
                        }
                    }
                }
                ctx.record_alloc((kept.len() - kept_before) * crate::context::GROUP_EST_BYTES);
            }

            // Reduce the kept rows to this level's admitted set.
            let prev_admitted = std::mem::take(&mut admitted);
            let mut level_admitted: std::collections::HashSet<Vec<String>> =
                std::collections::HashSet::new();
            for (key, k) in kept {
                if !k.passes_own {
                    continue; // kept row fails its own constraint → key excluded
                }
                let ok = if is_terminal {
                    true
                } else {
                    match &k.next_fk {
                        Some(fk) => prev_admitted.contains(fk),
                        None => false, // null next-hop FK → chain breaks → excluded
                    }
                };
                if ok {
                    level_admitted.insert(key);
                }
            }
            admitted = level_admitted;
        }

        Ok(Some(SemiJoinSet {
            // The fact probes with the root→branch first-hop CHILD columns; the level-0
            // build keyed by the matching PARENT columns, same stringified join value.
            fact_fk_cols: hops[0].0.clone(),
            membership: admitted,
        }))
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_raw_key_is_exact_only_where_the_coercion_keeps_values_apart() {
        use fluree_vocab::xsd;
        let ints = Column::Int64(vec![Some(1)]);
        let strs = Column::String(vec![Some("01".to_string())]);
        let floats = Column::Float64(vec![Some(1.0)]);
        let rendered = RawTerm::of_object(None, None).unwrap();
        assert!(rendered.exact_for(&ints) && rendered.exact_for(&strs));
        assert!(!rendered.exact_for(&floats), "float text is not one-to-one");
        // "01" and "1" are one integer: a string column under xsd:integer is not exact.
        let integer = RawTerm::of_object(Some(xsd::INTEGER), None).unwrap();
        assert!(integer.exact_for(&ints) && !integer.exact_for(&strs));
        assert!(RawTerm::of_object(Some(xsd::DOUBLE), None).is_none());
        assert_eq!(
            RawTerm::of_object(Some(xsd::INTEGER), Some("en")),
            Some(RawTerm::Rendered)
        );
        // One integer whether a file stores it in 32 or 64 bits.
        let (mut a, mut b) = (Vec::new(), Vec::new());
        assert!(put_raw_value(&Column::Int32(vec![Some(7)]), 0, &mut a));
        assert!(put_raw_value(&Column::Int64(vec![Some(7)]), 0, &mut b));
        assert_eq!(a, b);
        // Strings are length-prefixed: ("ab","c") is not ("a","bc").
        let (mut x, mut y) = (Vec::new(), Vec::new());
        for (out, parts) in [(&mut x, ["ab", "c"]), (&mut y, ["a", "bc"])] {
            for part in parts {
                put_raw_value(&Column::String(vec![Some(part.to_string())]), 0, out);
            }
        }
        assert_ne!(x, y);
        assert!(!put_raw_value(&floats, 0, &mut Vec::new()));
    }

    /// A NULL keys apart from every value, the type's default included, and
    /// alike with another NULL of any type.
    #[test]
    fn a_raw_key_tags_null_apart_from_the_default() {
        let key = |column: Column, row: usize| {
            let mut out = Vec::new();
            assert!(put_raw_value(&column, row, &mut out));
            out
        };
        for (null, default) in [
            (Column::Int32(vec![None]), Column::Int32(vec![Some(0)])),
            (Column::Int64(vec![None]), Column::Int64(vec![Some(0)])),
            (
                Column::String(vec![None]),
                Column::String(vec![Some(String::new())]),
            ),
            (Column::Date(vec![None]), Column::Date(vec![Some(0)])),
            (
                Column::Boolean(vec![None]),
                Column::Boolean(vec![Some(false)]),
            ),
        ] {
            assert_ne!(key(null.clone(), 0), key(default, 0), "{null:?}");
            assert_eq!(key(null, 0), [0u8]);
        }
    }

    #[test]
    fn a_fold_deduplicates_only_a_single_pattern_it_can_key_exactly() {
        use fluree_db_r2rml::mapping::PredicateMap;
        const NAME: &str = "http://example.org/name";
        let pom = |column: &str, datatype: Option<&str>| PredicateObjectMap {
            predicate_map: PredicateMap::constant(NAME),
            object_map: ObjectMap::Column {
                column: column.to_string(),
                datatype: datatype.map(str::to_string),
                language: None,
                term_type: TermType::Literal,
            },
        };
        let history = |template: &str, datatype: Option<&str>| {
            TriplesMap::new("#History", "history")
                .with_subject_template(template)
                .with_predicate_object(pom("name", datatype))
        };
        let pattern = || R2rmlPattern::new("gs", VarId(0), Some(VarId(1))).with_predicate(NAME);
        let plan = |maps: Vec<TriplesMap>, p: R2rmlPattern| {
            FusedR2rmlAggregateOperator::fold_dedupe_plan(
                &[Pattern::R2rml(p)],
                &CompiledR2rmlMapping::new(maps),
            )
            .map(|d| d.columns)
        };
        assert_eq!(
            plan(vec![history("http://ex/c/{id}", None)], pattern()),
            Some(vec![
                ("id".to_string(), RawTerm::Rendered),
                ("name".to_string(), RawTerm::Rendered)
            ])
        );
        // Two placeholders separated by a character the escape passes through.
        assert!(plan(vec![history("http://ex/c/{a}-{b}", None)], pattern()).is_none());
        // An integer coercion is admitted here; whether the column's values
        // keep apart under it (an integer column, not a string one) is checked
        // against each batch (`RawTerm::exact_for`), which hands a string
        // column to the generic pipeline.
        assert_eq!(
            plan(
                vec![history(
                    "http://ex/c/{id}",
                    Some(fluree_vocab::xsd::INTEGER)
                )],
                pattern()
            )
            .map(|c| c[1].1),
            Some(RawTerm::Integer)
        );
        // A coercion that is never one-to-one declines here.
        assert!(plan(
            vec![history("http://ex/c/{id}", Some(fluree_vocab::xsd::DOUBLE))],
            pattern()
        )
        .is_none());
        // Two candidate maps.
        let other = TriplesMap::new("#Other", "other")
            .with_subject_template("http://ex/o/{id}")
            .with_predicate_object(pom("name", None));
        assert!(plan(vec![history("http://ex/c/{id}", None), other], pattern()).is_none());
        // A constant folded from another pattern is checked against its own row.
        let mut constrained = pattern();
        constrained.star_constraints = vec![(
            "http://example.org/city".to_string(),
            ObjectConstant::Scalar(crate::r2rml::ScanValue::Str("Miami".to_string())),
        )];
        assert!(plan(vec![history("http://ex/c/{id}", None)], constrained).is_none());
    }

    use super::*;
    use crate::ir::grouping::AggregateSpec;

    /// C5 slice-1.5 (item 9b, the q038 class): a single-table COUNT carrying a
    /// folded constant-object constraint (`star_constraints`, e.g.
    /// `?s edw:isCurrent true`) is NO LONGER a blanket decline — the fold resolves
    /// the constraint to a scalar-column check and APPLIES it per row (the same
    /// `resolve_star_constraint_checks` / `row_satisfies_constraints` machinery the
    /// join path uses), so the constrained count excludes the non-matching rows
    /// exactly as the materialized answer does. The over-count hazard the slice-1
    /// decline guarded is now closed by APPLICATION (this test) + the fused-vs-native
    /// corpus parity (q022/q038/q061 + a multi-constraint member) rather than by
    /// declining. A constraint the fold cannot enforce (a RefObjectMap object) still
    /// declines — see `e2_resolve_star_constraint_checks_scalar_vs_ref`.
    #[test]
    fn slice_1_5_admits_and_applies_a_single_table_flag_constraint() {
        use crate::r2rml::{ObjectConstant, ScanValue};
        use fluree_db_r2rml::mapping::{ObjectMap, PredicateMap, PredicateObjectMap};
        let flag = "http://ex/isCurrent";
        let tm =
            TriplesMap::new("#Cust", "DIM_CUSTOMER").with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant(flag),
                object_map: ObjectMap::column("IS_CURRENT"),
            });
        // The q038 shape: a scalar-column `isCurrent true` flag folded onto the star.
        let mut constrained = R2rmlPattern::new("gs:main", VarId(1), None);
        constrained.star_constraints = vec![(
            flag.to_string(),
            ObjectConstant::Scalar(ScanValue::Bool(true)),
        )];
        // Slice-1.5: it now RESOLVES (admits) with exactly one per-row check applied
        // in the fold — no longer a decline, no longer a silent over-count.
        let checks = FusedR2rmlAggregateOperator::resolve_star_constraint_checks(&constrained, &tm);
        assert_eq!(
            checks.map(|v| v.len()),
            Some(1),
            "the q038 `isCurrent true` flag resolves to one applied scalar check"
        );
        // A non-empty `fact_constraints` set keeps the COUNT(*) manifest shortcut
        // declined in `next_batch` (it requires `fact_constraints.is_empty()`), so a
        // constrained count is never answered from the delete-blind `record_count`.
        let plain = R2rmlPattern::new("gs:main", VarId(1), None);
        assert_eq!(
            FusedR2rmlAggregateOperator::resolve_star_constraint_checks(&plain, &tm)
                .map(|v| v.len()),
            Some(0),
            "an unconstrained star resolves to zero checks (shortcut stays eligible)"
        );
    }

    /// C5 O2 mixed-dataset guard (the `dataset_is_single_source` core): the fused
    /// single-`graph_iri` scan is sound ONLY when every constituent graph resolves
    /// to the SAME source. The deployed `FROM <gs>` shape lists the graph source as
    /// both a default and a named graph (both the same ledger_id) → one distinct
    /// ledger → admit. A genuinely mixed dataset (native + graph-source, or two
    /// graph sources) → ≥2 distinct ledgers → DECLINE (the single-scan fold would
    /// UNDER-COUNT vs the DatasetOperator union). An empty dataset → 0 → decline
    /// (materialize, the safe default).
    #[test]
    fn o2_single_source_admits_deployed_shape_declines_mixed() {
        let gs = "enterprise-sf01-v:main";
        // Deployed FROM <gs>: default + named graph, SAME ledger, same to_t, no policy.
        assert!(
            dataset_views_are_single_source([(gs, 0, None), (gs, 0, None)]),
            "one graph source listed as both default+named must admit"
        );
        // Single member.
        assert!(dataset_views_are_single_source([(gs, 0, None)]));
        // Mixed: graph source unioned with a native ledger → decline.
        assert!(
            !dataset_views_are_single_source([(gs, 0, None), ("native-orders:main", 0, None)]),
            "a native member alongside the graph source must decline (else under-count)"
        );
        // Two distinct graph sources over the same class → decline.
        assert!(!dataset_views_are_single_source([
            ("gs-a:main", 0, None),
            ("gs-b:main", 0, None)
        ]));
        // Q1 residual: the SAME ledger at two different to_t views → decline
        // (materialize would union both snapshots).
        assert!(!dataset_views_are_single_source([
            (gs, 0, None),
            (gs, 5, None)
        ]));
        // Q1 residual: the SAME ledger+to_t under two different policy enforcers →
        // decline (materialize would union both filtered views).
        assert!(!dataset_views_are_single_source([
            (gs, 0, Some(0x1111)),
            (gs, 0, Some(0x2222))
        ]));
        // Empty dataset → decline (materialize).
        assert!(!dataset_views_are_single_source(std::iter::empty()));
    }

    /// C5 slice-1/Q2 parity-by-construction: the None→xsd:string default's group
    /// key encodes to the SAME lexical term the materialize path emits. A String
    /// column reads its raw value as `GKey::Str` (→ an xsd:string literal via the
    /// dt_sid resolved from `encode_iri(xsd::STRING)`, the same fallback the
    /// materialize `LiteralEncoder` uses for an un-annotated column); a NULL value
    /// reads as `GKey::Null` (→ `Binding::Unbound` → validity-drop == BGP
    /// exclusion, so a null-keyed row forms no group, matching materialize). The
    /// int/decimal and null-decimal cases are locked by
    /// `key_at_reads_integer_group_key_from_decimal`; this locks the string default
    /// + string-null + the binding forms.
    #[test]
    fn default_string_group_key_lexical_parity() {
        // The default classification: an un-annotated column carries no kind on its
        // own (`None`), and the applied xsd:string default classifies as String.
        assert!(group_kind(None).is_none());
        assert!(matches!(
            group_kind(Some(fluree_vocab::xsd::STRING)),
            Some(GKind::String)
        ));

        let gc = GroupCol {
            column: "SEGMENT".to_string(),
            kind: GKind::String,
            dt_sid: Sid::new(1, "string"),
        };
        let col = Column::String(vec![Some("SMB".to_string()), None]);
        let col = gc.key_column_of(&col);
        // Present value → the raw string, the xsd:string lexical form materialize emits.
        assert_eq!(gc.key_at(Some(&col), 0), GKey::Str("SMB".to_string()));
        // NULL value and a missing column both read as Null (row drops == BGP exclusion).
        assert_eq!(gc.key_at(Some(&col), 1), GKey::Null);
        assert_eq!(gc.key_at(None, 0), GKey::Null);
        // Binding forms: a present key binds a literal; Null binds Unbound (drop).
        assert!(!matches!(
            gc.binding(&GKey::Str("SMB".into())),
            Binding::Unbound
        ));
        assert!(matches!(gc.binding(&GKey::Null), Binding::Unbound));
    }

    fn gc_str() -> GroupCol {
        GroupCol {
            column: "K".to_string(),
            kind: GKind::String,
            dt_sid: Sid::new(1, "string"),
        }
    }
    fn gc_int() -> GroupCol {
        GroupCol {
            column: "K".to_string(),
            kind: GKind::Integer,
            dt_sid: Sid::new(1, "integer"),
        }
    }

    /// N1 value-identity guard: the BORROWED key read (`key_ref_at`) must agree
    /// with the owned read (`key_at`) for every Column kind, null, out-of-bounds,
    /// wrong-type, and the NUMBER(n,0) physical-Decimal integer coercion (scale 0 /
    /// scale>0 divisible / non-divisible / null). `None` must correspond EXACTLY to
    /// `GKey::Null` (the row-drop). If these agree, the vector fold reads identical
    /// keys and therefore groups identically to the owned-key fold.
    #[test]
    fn key_ref_at_matches_key_at() {
        let cases: Vec<(GroupCol, Column, usize)> = vec![
            (gc_str(), Column::String(vec![Some("A".into()), None]), 0),
            (gc_str(), Column::String(vec![Some("A".into()), None]), 1),
            (gc_str(), Column::String(vec![Some("A".into())]), 5),
            (gc_str(), Column::Int64(vec![Some(7)]), 0), // rendered: "7"
            (gc_int(), Column::Int64(vec![Some(42), None]), 0),
            (gc_int(), Column::Int64(vec![Some(42), None]), 1),
            (gc_int(), Column::Int32(vec![Some(-3)]), 0),
            (
                gc_int(),
                Column::Decimal {
                    values: vec![Some(50)],
                    precision: 5,
                    scale: 0,
                },
                0,
            ),
            (
                gc_int(),
                Column::Decimal {
                    values: vec![Some(500)],
                    precision: 5,
                    scale: 2,
                },
                0,
            ), // divisible -> 5
            (
                gc_int(),
                Column::Decimal {
                    values: vec![Some(543)],
                    precision: 5,
                    scale: 2,
                },
                0,
            ), // non-divisible -> Null
            (
                gc_int(),
                Column::Decimal {
                    values: vec![None],
                    precision: 5,
                    scale: 2,
                },
                0,
            ),
        ];
        for (gc, col, row) in &cases {
            let col = gc.key_column_of(col);
            let owned = gc.key_at(Some(&col), *row);
            let borrowed = gc
                .key_ref_at(Some(&col), *row)
                .map(GKeyRef::to_owned_key)
                .unwrap_or(GKey::Null);
            assert_eq!(owned, borrowed, "kind {:?} row {}", gc.kind, row);
            if let Some(r) = gc.key_ref_at(Some(&col), *row) {
                assert!(r.eq_owned(&owned), "eq_owned disagrees for {owned:?}");
            }
        }
        assert_eq!(gc_str().key_at(None, 0), GKey::Null);
        assert!(gc_str().key_ref_at(None, 0).is_none());
    }

    /// An `xsd:string` key over a column the batch holds in another physical
    /// type reads the materializer's rendering of each cell, owned and borrowed,
    /// and a null cell still drops the row. Cells that compare equal as numbers
    /// but render differently (`-0.0` / `0.0`) stay apart, as their strings do.
    #[test]
    fn string_key_over_any_physical_type_reads_the_rendered_value() {
        let cases: Vec<(Column, &[Option<&str>])> = vec![
            (Column::Int32(vec![Some(10), None]), &[Some("10"), None]),
            (
                Column::Int64(vec![Some(-3), Some(9)]),
                &[Some("-3"), Some("9")],
            ),
            (
                Column::Float32(vec![Some(-0.0), Some(0.0)]),
                &[Some("-0"), Some("0")],
            ),
            (
                Column::Float64(vec![Some(f64::NAN), Some(1e21)]),
                &[Some("NaN"), Some("1000000000000000000000")],
            ),
            (
                Column::Boolean(vec![Some(true), Some(false)]),
                &[Some("true"), Some("false")],
            ),
            (
                Column::Date(vec![Some(-1), Some(0)]),
                &[Some("1969-12-31"), Some("1970-01-01")],
            ),
            (
                Column::Timestamp(vec![Some(1), Some(0)]),
                &[
                    Some("1970-01-01T00:00:00.000001Z"),
                    Some("1970-01-01T00:00:00Z"),
                ],
            ),
            (
                Column::TimestampTz(vec![Some(-1), None]),
                &[Some("1969-12-31T23:59:59.999999Z"), None],
            ),
            (
                Column::Bytes(vec![Some(vec![0, 1]), Some(vec![])]),
                &[Some("0001"), Some("")],
            ),
            (
                Column::Decimal {
                    values: vec![Some(50_000_000), Some(-500_000_000)],
                    precision: 38,
                    scale: 9,
                },
                &[Some("0.050000000"), Some("-0.500000000")],
            ),
        ];
        let gc = gc_str();
        for (col, expected) in &cases {
            let key_col = gc.key_column_of(col);
            for (row, want) in expected.iter().enumerate() {
                let want = want.map_or(GKey::Null, |s| GKey::Str(s.to_string()));
                assert_eq!(gc.key_at(Some(&key_col), row), want, "{col:?} row {row}");
                let borrowed = gc
                    .key_ref_at(Some(&key_col), row)
                    .map_or(GKey::Null, GKeyRef::to_owned_key);
                assert_eq!(borrowed, want, "{col:?} row {row} (borrowed)");
            }
        }
    }

    /// N1 hash-consistency invariant (the resize-safety guard): the borrowed probe
    /// hash MUST equal the owned rehash hash for the equal key. If this ever drifts,
    /// a `HashTable` grow re-buckets keys away from the probe and splits groups (the
    /// bug the live A/B caught before this test was hardened).
    #[test]
    fn key_hash_borrowed_matches_owned() {
        let keys: Vec<Vec<GKey>> = vec![
            vec![GKey::Str("Mobile".into())],
            vec![GKey::Str(String::new())],
            vec![GKey::Int(-42), GKey::Str("x".into())],
            vec![GKey::Str("web".into()), GKey::Int(9_000_000_000)],
        ];
        for k in &keys {
            let refs: Vec<GKeyRef> = k.iter().map(|g| GKeyRef::from_owned(g).unwrap()).collect();
            assert_eq!(
                hash_key_refs(&refs),
                gkeys_hash(k),
                "borrowed vs owned hash differ for {k:?}"
            );
        }
    }

    /// N1: the dense `HashTable` dict groups a row sequence into EXACTLY the same
    /// partition and per-group counts as the owned-key `HashMap<Vec<GKey>, _>`, using
    /// the SAME production probe/rehash functions. Uses ENOUGH distinct keys (2000+)
    /// to force multiple table grows, so a probe/rehash hash mismatch (the
    /// split-group bug) would surface here, not only in the live A/B.
    #[test]
    fn vector_fold_grouping_matches_owned_map() {
        // Build a long row stream: many distinct composite keys, each repeated a
        // varying number of times, interleaved so grows happen mid-stream.
        let mut rows: Vec<Vec<GKey>> = Vec::new();
        for i in 0..2500u32 {
            let reps = 1 + (i % 4);
            for _ in 0..reps {
                rows.push(vec![
                    GKey::Str(format!("chan{}", i % 37)),
                    GKey::Int(i as i128),
                ]);
            }
        }
        // A few pure-string and pure-int keys too.
        for i in 0..300u32 {
            rows.push(vec![GKey::Str(format!("s{}", i % 11))]);
        }

        let mut owned: std::collections::HashMap<Vec<GKey>, u64> = Default::default();
        for k in &rows {
            *owned.entry(k.clone()).or_insert(0) += 1;
        }

        let mut dict: hashbrown::HashTable<(Vec<GKey>, u32)> = hashbrown::HashTable::new();
        let mut counts: Vec<u64> = Vec::new();
        for k in &rows {
            let refs: Vec<GKeyRef> = k.iter().map(|g| GKeyRef::from_owned(g).unwrap()).collect();
            let hash = hash_key_refs(&refs);
            let id = match dict.entry(
                hash,
                |(kk, _)| kk.len() == refs.len() && refs.iter().zip(kk).all(|(r, o)| r.eq_owned(o)),
                |(kk, _)| gkeys_hash(kk),
            ) {
                hashbrown::hash_table::Entry::Occupied(o) => o.get().1,
                hashbrown::hash_table::Entry::Vacant(v) => {
                    let id = counts.len() as u32;
                    v.insert((k.clone(), id));
                    counts.push(0);
                    id
                }
            };
            counts[id as usize] += 1;
        }
        assert_eq!(dict.len(), owned.len(), "group count differs");
        for (key, id) in &dict {
            assert_eq!(counts[*id as usize], owned[key], "count for {key:?}");
        }
    }

    /// E2: resolve_star_constraint_checks admits a SCALAR-column constraint (the
    /// fold can enforce it) and DECLINES a ref-object or missing-predicate
    /// constraint (which needs the operator's parent lookups the fold does not run
    /// — declining falls back to materialize, never a silent over-count).
    #[test]
    fn e2_resolve_star_constraint_checks_scalar_vs_ref() {
        use crate::r2rml::ScanValue;
        use fluree_db_r2rml::mapping::{ObjectMap, PredicateMap, PredicateObjectMap, RefObjectMap};
        let flag = "http://ex/isCurrent";
        let refp = "http://ex/geography";
        let tm = TriplesMap::new("#Cust", "DIM_CUSTOMER")
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant(flag),
                object_map: ObjectMap::column("IS_CURRENT"),
            })
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant(refp),
                object_map: ObjectMap::RefObjectMap(RefObjectMap::new(
                    "#Geo", "GEO_KEY", "GEO_KEY",
                )),
            });
        let constrained = |pred: &str, c: ObjectConstant| {
            let mut p = R2rmlPattern::new("gs", VarId(0), None);
            p.star_constraints = vec![(pred.to_string(), c)];
            p
        };
        // Scalar column flag → resolves to one check.
        let scalar = constrained(flag, ObjectConstant::Scalar(ScanValue::Bool(true)));
        assert_eq!(
            FusedR2rmlAggregateOperator::resolve_star_constraint_checks(&scalar, &tm)
                .map(|v| v.len()),
            Some(1)
        );
        // Ref-object constraint → declines.
        let refc = constrained(refp, ObjectConstant::Iri("http://ex/geo/1".into()));
        assert!(
            FusedR2rmlAggregateOperator::resolve_star_constraint_checks(&refc, &tm).is_none(),
            "a RefObjectMap constraint must decline (fold can't enforce it)"
        );
        // Missing predicate → declines.
        let missing = constrained(
            "http://ex/nope",
            ObjectConstant::Scalar(ScanValue::Bool(true)),
        );
        assert!(
            FusedR2rmlAggregateOperator::resolve_star_constraint_checks(&missing, &tm).is_none()
        );
        // No constraints → admitted with an empty check set.
        let plain = R2rmlPattern::new("gs", VarId(0), None);
        assert_eq!(
            FusedR2rmlAggregateOperator::resolve_star_constraint_checks(&plain, &tm)
                .map(|v| v.len()),
            Some(0)
        );
    }

    /// E2: row_satisfies_constraints enforces a boolean flag (`isCurrent true`) with
    /// the NORMAL scan's equality primitives — a true row passes, a false or null
    /// row fails. So the fused-join constrained fold keeps exactly the flagged rows
    /// (parity with the materialized CONSTRAINED count; no over-count).
    #[test]
    fn e2_row_satisfies_boolean_flag() {
        use crate::r2rml::ScanValue;
        use fluree_db_r2rml::mapping::{ObjectMap, PredicateMap, PredicateObjectMap};
        use fluree_db_tabular::{BatchSchema, FieldInfo, FieldType};
        let constant = ObjectConstant::Scalar(ScanValue::Bool(true));
        let check = ResolvedConstraint {
            canon: decimal_canonical_of(&constant),
            pom: PredicateObjectMap {
                predicate_map: PredicateMap::constant("http://ex/isCurrent"),
                object_map: ObjectMap::column("IS_CURRENT"),
            },
            constant,
        };
        let schema = Arc::new(BatchSchema::new(vec![FieldInfo {
            name: "IS_CURRENT".to_string(),
            field_type: FieldType::Boolean,
            nullable: true,
            field_id: 1,
        }]));
        let batch = ColumnBatch::new(
            schema,
            vec![Column::Boolean(vec![Some(true), Some(false), None])],
        )
        .unwrap();
        let checks = [check];
        let ok = |row| {
            FusedR2rmlAggregateOperator::row_satisfies_constraints(&checks, &batch, row).unwrap()
        };
        assert!(ok(0), "isCurrent=true row is kept");
        assert!(!ok(1), "isCurrent=false row is dropped");
        assert!(!ok(2), "isCurrent=null row is dropped (existence filter)");
        // No constraints → every row satisfied (a no-op).
        assert!(FusedR2rmlAggregateOperator::row_satisfies_constraints(&[], &batch, 1).unwrap());
    }

    /// Item 9b MULTI-constraint boundary (the D-c5 lesson): with TWO folded
    /// constant-object constraints a row is kept iff it satisfies BOTH (AND
    /// semantics), so a constrained COUNT excludes any row failing EITHER — no
    /// over-count. This is the shape of corpus member q077 (isCurrent true AND
    /// segment=Enterprise); the fused single-table path routes through this same
    /// `row_satisfies_constraints`, so the member's native oracle and this test pin
    /// the same guarantee at two levels.
    #[test]
    fn multi_constraint_requires_all_to_match() {
        use crate::r2rml::ScanValue;
        use fluree_db_r2rml::mapping::{ObjectMap, PredicateMap, PredicateObjectMap};
        use fluree_db_tabular::{BatchSchema, FieldInfo, FieldType};
        let flag = ObjectConstant::Scalar(ScanValue::Bool(true));
        let seg = ObjectConstant::Scalar(ScanValue::Str("Enterprise".to_string()));
        let checks = [
            ResolvedConstraint {
                canon: decimal_canonical_of(&flag),
                pom: PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/isCurrent"),
                    object_map: ObjectMap::column("IS_CURRENT"),
                },
                constant: flag,
            },
            ResolvedConstraint {
                canon: decimal_canonical_of(&seg),
                pom: PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/segment"),
                    object_map: ObjectMap::column("SEGMENT"),
                },
                constant: seg,
            },
        ];
        let schema = Arc::new(BatchSchema::new(vec![
            FieldInfo {
                name: "IS_CURRENT".to_string(),
                field_type: FieldType::Boolean,
                nullable: true,
                field_id: 1,
            },
            FieldInfo {
                name: "SEGMENT".to_string(),
                field_type: FieldType::String,
                nullable: true,
                field_id: 2,
            },
        ]));
        // rows: (both match), (flag matches, segment wrong), (flag wrong, segment
        // matches), (segment null).
        let batch = ColumnBatch::new(
            schema,
            vec![
                Column::Boolean(vec![Some(true), Some(true), Some(false), Some(true)]),
                Column::String(vec![
                    Some("Enterprise".to_string()),
                    Some("Consumer".to_string()),
                    Some("Enterprise".to_string()),
                    None,
                ]),
            ],
        )
        .unwrap();
        let ok = |row| {
            FusedR2rmlAggregateOperator::row_satisfies_constraints(&checks, &batch, row).unwrap()
        };
        assert!(ok(0), "both constraints satisfied → kept");
        assert!(!ok(1), "segment mismatch → dropped (no over-count)");
        assert!(!ok(2), "flag mismatch → dropped (no over-count)");
        assert!(!ok(3), "null segment → dropped (existence filter)");
    }

    /// FAMILY-C admission matrix: `route_filter_source` routes a FILTER to the
    /// single chain pattern that owns EVERY referenced variable, and declines
    /// (`None`) the shapes the port cannot resolve in one scan phase. Both P4
    /// production shapes route to the FACT (Q1 `?status`; Q2 `?onHand`/`?reorder`);
    /// a dim-attribute filter routes to the dim; a filter spanning fact AND dim,
    /// a variable bound as an object on two patterns, and an unbound variable all
    /// decline. (The FACT/TERMINAL-vs-interior restriction and the
    /// RefObjectMap/non-scalar decline are asserted separately, below.)
    #[test]
    fn family_c_route_filter_source_admits_and_declines() {
        let status = VarId(1);
        let cust = VarId(2);
        let segment = VarId(3);
        let onhand = VarId(4);
        let reorder = VarId(5);
        // fact(SupportTicket/InventorySnapshot merged for the fixture): fact-side
        // scalar members + the FK object var `?cust`.
        let mut fact = R2rmlPattern::new("gs", VarId(0), None);
        fact.star_bindings = vec![
            ("http://ex/status".to_string(), status),
            ("http://ex/onHandQty".to_string(), onhand),
            ("http://ex/reorderPoint".to_string(), reorder),
            ("http://ex/customer".to_string(), cust), // the RefObjectMap FK object
        ];
        // dim(Customer): `?cust` is its SUBJECT (not an object → not routed here);
        // `?segment` is its attribute.
        let mut dim = R2rmlPattern::new("gs", cust, None);
        dim.star_bindings = vec![("http://ex/segment".to_string(), segment)];
        let chain = vec![&fact, &dim];

        // Q1: a fact-side inequality var → the fact (index 0).
        assert_eq!(
            FusedR2rmlAggregateOperator::route_filter_source(&chain, &[status]),
            Some(0)
        );
        // Q2: a fact-side var-to-var pair → the fact (both owned there).
        assert_eq!(
            FusedR2rmlAggregateOperator::route_filter_source(&chain, &[onhand, reorder]),
            Some(0)
        );
        // A dim-attribute filter → the terminal dim (index 1).
        assert_eq!(
            FusedR2rmlAggregateOperator::route_filter_source(&chain, &[segment]),
            Some(1)
        );
        // Spans fact AND dim → declines (two scan phases, cannot apply in one pass).
        assert_eq!(
            FusedR2rmlAggregateOperator::route_filter_source(&chain, &[status, segment]),
            None
        );
        // An unbound variable → declines.
        assert_eq!(
            FusedR2rmlAggregateOperator::route_filter_source(&chain, &[VarId(99)]),
            None
        );

        // A variable bound as an OBJECT on two patterns (cross-source equality) →
        // declines (fresh fixture so the shared member is on both).
        let shared = VarId(7);
        let mut fact2 = R2rmlPattern::new("gs", VarId(0), None);
        fact2.star_bindings = vec![("http://ex/shared".to_string(), shared)];
        let mut dim2 = R2rmlPattern::new("gs", VarId(0), None);
        dim2.star_bindings = vec![("http://ex/shared".to_string(), shared)];
        let chain2 = vec![&fact2, &dim2];
        assert_eq!(
            FusedR2rmlAggregateOperator::route_filter_source(&chain2, &[shared]),
            None
        );
    }

    /// FAMILY-C: `build_filter_plan` (the shared single-table/join construction)
    /// ADMITS a filter over a scalar column — resolving its object map and
    /// projecting the column — and DECLINES (`None`) a filter over a `RefObjectMap`
    /// FK object var (the fold materializes no parent join), exactly as the
    /// single-table path did inline. The decline is the D-c5 line: an un-resolvable
    /// filter var must fall back to materialize, never be silently ignored.
    #[test]
    fn family_c_build_filter_plan_projects_scalar_declines_ref() {
        use crate::context::ExecutionContext;
        use crate::var_registry::VarRegistry;
        use fluree_db_core::LedgerSnapshot;
        use fluree_db_r2rml::mapping::{ObjectMap, PredicateMap, PredicateObjectMap, RefObjectMap};

        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let ctx = ExecutionContext::new(&snapshot, &vars);

        let tm = TriplesMap::new("#Ticket", "FACT_SUPPORT_TICKET")
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant("http://ex/status"),
                object_map: ObjectMap::column("STATUS"),
            })
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant("http://ex/customer"),
                object_map: ObjectMap::RefObjectMap(RefObjectMap::new(
                    "#Cust", "CUST_KEY", "CUST_KEY",
                )),
            });
        let status = VarId(1);
        let cust = VarId(2);
        let mut pat = R2rmlPattern::new("gs", VarId(0), None);
        pat.star_bindings = vec![
            ("http://ex/status".to_string(), status),
            ("http://ex/customer".to_string(), cust),
        ];

        // Scalar-column filter var → admits, and its column is projected.
        let mut proj = Vec::new();
        let scalar_filter = Expression::ne(
            Expression::Var(status),
            Expression::Const(FlakeValue::String("Closed".to_string())),
        );
        let fp = FusedR2rmlAggregateOperator::build_filter_plan(
            &pat,
            &tm,
            &scalar_filter,
            &ctx,
            &mut proj,
        );
        assert!(fp.is_some(), "a scalar-column filter var admits");
        assert!(
            proj.contains(&"STATUS".to_string()),
            "the filter's column is projected into the scan"
        );

        // A filter over the RefObjectMap FK object var → declines.
        let mut proj_ref = Vec::new();
        let ref_filter = Expression::ne(
            Expression::Var(cust),
            Expression::Const(FlakeValue::String("x".to_string())),
        );
        assert!(
            FusedR2rmlAggregateOperator::build_filter_plan(
                &pat,
                &tm,
                &ref_filter,
                &ctx,
                &mut proj_ref
            )
            .is_none(),
            "a filter over a RefObjectMap FK object var declines (fold has no parent join)"
        );
    }

    /// FAMILY-C fact-side NULL defense (R-1528 hardening item 1): the FACT filter in
    /// `next_batch` routes through the SAME `row_passes_filter_plan` as the dim side,
    /// so a NULL fact filter-member column EXCLUDES the row (Q1's `?status != "Closed"`
    /// with a NULL status is NOT counted as "not Closed"). In production `validity_cols`
    /// already null-drops the member before the filter runs, making this unreachable —
    /// this test bypasses that path (calls the helper directly) to prove the defense is
    /// fail-safe should a future refactor ever erode the validity coverage. Exercises the
    /// exact fact filter arm with Q1's production STATUS shape.
    #[test]
    fn family_c_fact_filter_null_member_excludes_failsafe() {
        use crate::context::ExecutionContext;
        use crate::var_registry::VarRegistry;
        use fluree_db_core::LedgerSnapshot;
        use fluree_db_r2rml::mapping::{ObjectMap, PredicateMap, PredicateObjectMap};
        use fluree_db_tabular::{BatchSchema, FieldInfo, FieldType};

        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let ctx = ExecutionContext::new(&snapshot, &vars);

        let status = VarId(1);
        let tm = TriplesMap::new("#Ticket", "FACT_SUPPORT_TICKET").with_predicate_object(
            PredicateObjectMap {
                predicate_map: PredicateMap::constant("http://ex/status"),
                object_map: ObjectMap::column("STATUS"),
            },
        );
        let mut pat = R2rmlPattern::new("gs", VarId(0), None);
        pat.star_bindings = vec![("http://ex/status".to_string(), status)];
        let mut proj = Vec::new();
        let ne_filter = Expression::ne(
            Expression::Var(status),
            Expression::Const(FlakeValue::String("Closed".to_string())),
        );
        let fp =
            FusedR2rmlAggregateOperator::build_filter_plan(&pat, &tm, &ne_filter, &ctx, &mut proj)
                .expect("scalar filter admits");
        let schema = Arc::new(BatchSchema::new(vec![FieldInfo {
            name: "STATUS".to_string(),
            field_type: FieldType::String,
            nullable: true,
            field_id: 1,
        }]));
        // rows: Open (!= Closed → kept), Closed (== Closed → dropped), NULL (excluded).
        let batch = ColumnBatch::new(
            schema,
            vec![Column::String(vec![
                Some("Open".to_string()),
                Some("Closed".to_string()),
                None,
            ])],
        )
        .unwrap();
        let pass = |row| {
            FusedR2rmlAggregateOperator::row_passes_filter_plan(&fp, &batch, row, &ctx).unwrap()
        };
        assert!(pass(0), "status=Open → `!=` true → kept");
        assert!(!pass(1), "status=Closed → `!=` false → dropped");
        assert!(
            !pass(2),
            "status=NULL → unbound BGP member → EXCLUDED fail-safe (NOT counted as 'not Closed')"
        );
    }

    /// FAMILY-C null/comparison semantics — THE D-c5 correctness crux. Evaluated
    /// through `row_passes_filter_plan`, the exact per-row eval the fused fold
    /// runs (dim-side directly; fact-side via the same `FilterPlan` in
    /// `next_batch`). Covers all three required shapes with NULL-bearing rows:
    ///
    /// - Q1 `?status != "Closed"` (a dim-side variant here, `?category`): a NULL
    ///   value is an unbound BGP member ⇒ the row is EXCLUDED — it does NOT count
    ///   as "not Closed"/"not Electronics". This is the one wrong-count outcome the
    ///   task calls unacceptable.
    /// - Q2 `?onHand < ?reorder`: var-to-var with a NULL on EACH side excludes the
    ///   row (either operand unbound ⇒ excluded); a genuine `<` decides the rest.
    ///
    /// The exclusion matches the materialized `FilterOperator` two ways at once:
    /// the null-member row-drop (BGP `validity` parity — here the `None`
    /// short-circuit) AND `eval_to_bool_non_strict` demoting a comparison error to
    /// `false`. Both agree; the row is excluded either way.
    #[test]
    fn family_c_row_passes_filter_plan_null_excludes_and_compares() {
        use crate::context::ExecutionContext;
        use crate::var_registry::VarRegistry;
        use fluree_db_core::LedgerSnapshot;
        use fluree_db_r2rml::mapping::{ObjectMap, PredicateMap, PredicateObjectMap};
        use fluree_db_tabular::{BatchSchema, FieldInfo, FieldType};

        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let ctx = ExecutionContext::new(&snapshot, &vars);

        // Q1 shape (dim-side variant): `?category != "Electronics"` over DIM_PRODUCT.
        let category = VarId(1);
        let tm_cat =
            TriplesMap::new("#Prod", "DIM_PRODUCT").with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant("http://ex/category"),
                object_map: ObjectMap::column("CATEGORY"),
            });
        let mut pat_cat = R2rmlPattern::new("gs", VarId(0), None);
        pat_cat.star_bindings = vec![("http://ex/category".to_string(), category)];
        let mut proj = Vec::new();
        let ne_filter = Expression::ne(
            Expression::Var(category),
            Expression::Const(FlakeValue::String("Electronics".to_string())),
        );
        let fp_cat = FusedR2rmlAggregateOperator::build_filter_plan(
            &pat_cat, &tm_cat, &ne_filter, &ctx, &mut proj,
        )
        .expect("scalar filter admits");
        let schema_cat = Arc::new(BatchSchema::new(vec![FieldInfo {
            name: "CATEGORY".to_string(),
            field_type: FieldType::String,
            nullable: true,
            field_id: 1,
        }]));
        let batch_cat = ColumnBatch::new(
            schema_cat,
            vec![Column::String(vec![
                Some("Electronics".to_string()),
                Some("Toys".to_string()),
                None,
            ])],
        )
        .unwrap();
        let pass_cat = |row| {
            FusedR2rmlAggregateOperator::row_passes_filter_plan(&fp_cat, &batch_cat, row, &ctx)
                .unwrap()
        };
        assert!(!pass_cat(0), "category=Electronics → `!=` false → excluded");
        assert!(pass_cat(1), "category=Toys → `!=` true → kept");
        assert!(
            !pass_cat(2),
            "category=NULL → unbound BGP member → EXCLUDED (must NOT count as 'not Electronics')"
        );

        // Q2 shape: `?onHand < ?reorder`, both fact-side xsd:integer columns.
        let onhand = VarId(1);
        let reorder = VarId(2);
        let tm_inv = TriplesMap::new("#Snap", "FACT_INVENTORY_SNAPSHOT")
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant("http://ex/onHandQty"),
                object_map: ObjectMap::column_typed("ON_HAND", fluree_vocab::xsd::INTEGER),
            })
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant("http://ex/reorderPoint"),
                object_map: ObjectMap::column_typed("REORDER", fluree_vocab::xsd::INTEGER),
            });
        let mut pat_inv = R2rmlPattern::new("gs", VarId(0), None);
        pat_inv.star_bindings = vec![
            ("http://ex/onHandQty".to_string(), onhand),
            ("http://ex/reorderPoint".to_string(), reorder),
        ];
        let mut proj_inv = Vec::new();
        let lt_filter = Expression::lt(Expression::Var(onhand), Expression::Var(reorder));
        let fp_inv = FusedR2rmlAggregateOperator::build_filter_plan(
            &pat_inv,
            &tm_inv,
            &lt_filter,
            &ctx,
            &mut proj_inv,
        )
        .expect("var-to-var filter admits");
        let schema_inv = Arc::new(BatchSchema::new(vec![
            FieldInfo {
                name: "ON_HAND".to_string(),
                field_type: FieldType::Int64,
                nullable: true,
                field_id: 1,
            },
            FieldInfo {
                name: "REORDER".to_string(),
                field_type: FieldType::Int64,
                nullable: true,
                field_id: 2,
            },
        ]));
        // rows: (5<10 keep), (10<5 drop), (NULL on-hand → drop), (NULL reorder → drop).
        let batch_inv = ColumnBatch::new(
            schema_inv,
            vec![
                Column::Int64(vec![Some(5), Some(10), None, Some(10)]),
                Column::Int64(vec![Some(10), Some(5), Some(10), None]),
            ],
        )
        .unwrap();
        let pass_inv = |row| {
            FusedR2rmlAggregateOperator::row_passes_filter_plan(&fp_inv, &batch_inv, row, &ctx)
                .unwrap()
        };
        assert!(pass_inv(0), "5 < 10 → kept");
        assert!(!pass_inv(1), "10 < 5 → excluded");
        assert!(
            !pass_inv(2),
            "NULL onHand → unbound operand → EXCLUDED (not 'less than')"
        );
        assert!(
            !pass_inv(3),
            "NULL reorder → unbound operand → EXCLUDED (not 'less than')"
        );
    }

    /// Each row's verdict from its cell and from its term, or `None` where
    /// the FILTER is not evaluated on cells.
    fn cell_and_term_verdicts(
        column: Column,
        datatype: Option<&str>,
        filter: &dyn Fn(Expression) -> Expression,
    ) -> Option<Vec<(bool, bool)>> {
        let (by_cell, by_term) = verdicts(column, datatype, filter);
        Some(by_cell?.into_iter().zip(by_term).collect())
    }

    /// Each row's verdict from its cell, where the FILTER is evaluated on
    /// cells, and from its term.
    fn verdicts(
        column: Column,
        datatype: Option<&str>,
        filter: &dyn Fn(Expression) -> Expression,
    ) -> (Option<Vec<bool>>, Vec<bool>) {
        use crate::context::ExecutionContext;
        use crate::var_registry::VarRegistry;
        use fluree_db_core::LedgerSnapshot;
        use fluree_db_r2rml::mapping::{ObjectMap, PredicateMap, PredicateObjectMap};
        use fluree_db_tabular::{BatchSchema, FieldInfo};

        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let ctx = ExecutionContext::new(&snapshot, &vars);
        let value = VarId(1);
        let tm = TriplesMap::new("#T", "T").with_predicate_object(PredicateObjectMap {
            predicate_map: PredicateMap::constant("http://ex/v"),
            object_map: match datatype {
                Some(datatype) => ObjectMap::column_typed("V", datatype),
                None => ObjectMap::column("V"),
            },
        });
        let mut pattern = R2rmlPattern::new("gs", VarId(0), None);
        pattern.star_bindings = vec![("http://ex/v".to_string(), value)];
        let plan = FusedR2rmlAggregateOperator::build_filter_plan(
            &pattern,
            &tm,
            &filter(Expression::Var(value)),
            &ctx,
            &mut Vec::new(),
        )
        .expect("the fold takes the filter");
        let rows = column.len();
        let schema = Arc::new(BatchSchema::new(vec![FieldInfo {
            name: "V".to_string(),
            field_type: column.field_type(),
            nullable: true,
            field_id: 1,
        }]));
        let batch = ColumnBatch::new(schema, vec![column]).unwrap();
        let by_cell = CellFilter::of(&plan, &batch)
            .map(|on_cells| (0..rows).map(|row| on_cells.passes(row).unwrap()).collect());
        let by_term = (0..rows)
            .map(|row| {
                FusedR2rmlAggregateOperator::row_passes_filter_plan(&plan, &batch, row, &ctx)
                    .unwrap()
            })
            .collect();
        (by_cell, by_term)
    }

    /// The SUM of each row of `column` alone, read under `datatype`: as the
    /// fold accumulates the cell (`None` where it leaves the row to the
    /// generic pipeline), and as the generic pipeline sums the cell's term.
    fn cell_and_term_sums(column: Column, datatype: &str) -> Vec<(Option<Binding>, Binding)> {
        use crate::aggregate::binding_to_numeric;
        use crate::context::ExecutionContext;
        use crate::var_registry::VarRegistry;
        use fluree_db_core::LedgerSnapshot;
        use fluree_db_r2rml::mapping::{ObjectMap, PredicateMap, PredicateObjectMap};
        use fluree_db_tabular::{BatchSchema, FieldInfo};

        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let ctx = ExecutionContext::new(&snapshot, &vars);
        let value = VarId(1);
        let tm = TriplesMap::new("#T", "T").with_predicate_object(PredicateObjectMap {
            predicate_map: PredicateMap::constant("http://ex/v"),
            object_map: ObjectMap::column_typed("V", datatype),
        });
        let mut pattern = R2rmlPattern::new("gs", VarId(0), None);
        pattern.star_bindings = vec![("http://ex/v".to_string(), value)];
        let bound = Expression::Call {
            func: Function::Bound,
            args: vec![Expression::Var(value)],
        };
        let plan = FusedR2rmlAggregateOperator::build_filter_plan(
            &pattern,
            &tm,
            &bound,
            &ctx,
            &mut Vec::new(),
        )
        .expect("the fold takes the filter");
        let rows = column.len();
        let schema = Arc::new(BatchSchema::new(vec![FieldInfo {
            name: "V".to_string(),
            field_type: column.field_type(),
            nullable: true,
            field_id: 1,
        }]));
        let batch = ColumnBatch::new(schema, vec![column]).unwrap();
        (0..rows)
            .map(|row| {
                let term = materialize_object_from_batch(&plan.eval_objmaps[0], &batch, row)
                    .unwrap()
                    .expect("a cell");
                let mut generic = NumericAcc::new();
                generic.add(binding_to_numeric(&plan.encoder.encode(&term)).expect("a number"));
                let (mut sum, mut count) = (0.0, 0);
                let folded = accumulate_double_row(
                    &batch.columns[0],
                    datatype == fluree_vocab::xsd::FLOAT,
                    row,
                    &mut sum,
                    &mut count,
                )
                .then(|| NumericAcc::from_double_total(sum, count).finalize_sum());
                (folded, generic.finalize_sum())
            })
            .collect()
    }

    #[test]
    fn a_floating_sum_adds_the_values_its_terms_have() {
        use fluree_db_tabular::FieldType;
        use fluree_vocab::xsd;
        let columns = || {
            vec![
                Column::Float32(
                    [
                        0.1,
                        19.99,
                        1e-7,
                        16_777_216.0,
                        -0.0,
                        3.4e38,
                        1.17e-38,
                        7.038_531e-26,
                    ]
                    .map(Some)
                    .to_vec(),
                ),
                Column::Float64(
                    [
                        0.1,
                        19.99,
                        1e300,
                        0.1 + 0.2,
                        -0.0,
                        16_777_217.0,
                        1e-320,
                        0.3,
                    ]
                    .map(Some)
                    .to_vec(),
                ),
                Column::Int64(
                    [1, -7, 16_777_217, (1 << 53) + 1, i64::MAX]
                        .map(Some)
                        .to_vec(),
                ),
                Column::Int32([1, -7, 16_777_217, i32::MAX].map(Some).to_vec()),
                Column::Decimal {
                    values: [1, -5, 16_777_217, 999_999_999_999_999, BEYOND_A_DOUBLE]
                        .map(Some)
                        .to_vec(),
                    precision: 38,
                    scale: 2,
                },
                Column::String(
                    [
                        "0.1",
                        "0.30000000000000004",
                        "1e300",
                        "-INF",
                        "16777217",
                        "NaN",
                    ]
                    .map(|text| Some(text.to_string()))
                    .to_vec(),
                ),
            ]
        };
        // More digits than a double keeps: left to the generic pipeline.
        const BEYOND_A_DOUBLE: i128 = 123_456_789_012_345_678_901_234_567_890;
        let decimal = FieldType::Decimal {
            precision: 38,
            scale: 2,
        };
        for datatype in [xsd::DOUBLE, xsd::FLOAT] {
            for column in columns() {
                let kind = column.field_type();
                for (row, (folded, generic)) in
                    cell_and_term_sums(column, datatype).into_iter().enumerate()
                {
                    let case = format!("{kind:?} as {datatype}, row {row}");
                    match folded {
                        // As text, so that a NaN is itself.
                        Some(folded) => {
                            assert_eq!(format!("{folded:?}"), format!("{generic:?}"), "{case}");
                        }
                        None => assert_eq!((kind, row), (decimal, 4), "{case}"),
                    }
                }
            }
        }
    }

    fn decimal_constant(numeral: &str) -> FlakeValue {
        FlakeValue::Decimal(Box::new(numeral.parse().unwrap()))
    }

    #[test]
    fn a_filter_on_cells_keeps_the_rows_its_terms_pass() {
        use fluree_vocab::xsd;

        let floats = [
            0.1_f32,
            0.45,
            f32::from_bits(0.45_f32.to_bits() + 1),
            f32::from_bits(0.45_f32.to_bits() - 1),
            -0.0,
            0.0,
            5.0,
            16_777_216.0,
            1e14,
            f32::MAX,
            f32::NAN,
            f32::INFINITY,
            f32::NEG_INFINITY,
        ];
        let doubles = [
            0.1_f64,
            f64::from(0.1_f32),
            0.45,
            f64::from(0.45_f32),
            f64::from_bits(0.45_f64.to_bits() + 1),
            -0.0,
            0.0,
            5.0,
            16_777_217.0,
            1e14,
            100_000_000_376_832.0,
            f64::MAX,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
        ];
        let longs = [
            0,
            5,
            -5,
            16_777_215,
            16_777_216,
            16_777_217,
            1 << 53,
            (1 << 53) + 1,
            i64::MAX,
            i64::MIN,
        ];
        let float_column =
            || Column::Float32(floats.iter().copied().map(Some).chain([None]).collect());
        let double_column =
            || Column::Float64(doubles.iter().copied().map(Some).chain([None]).collect());
        let long_column = || Column::Int64(longs.iter().copied().map(Some).chain([None]).collect());
        let int_column = || Column::Int32(vec![Some(0), Some(5), Some(-5), Some(i32::MAX), None]);
        let decimal_column = || Column::Decimal {
            values: vec![
                Some(999),
                Some(1000),
                Some(1001),
                Some(-1000),
                Some(0),
                Some(10_i128.pow(17)),
                None,
            ],
            precision: 18,
            scale: 2,
        };
        let fractions = || {
            vec![
                FlakeValue::Double(0.45),
                FlakeValue::Double(f64::from(0.45_f32)),
                FlakeValue::Double(0.1),
                FlakeValue::Double(-0.0),
                FlakeValue::Double(1e14),
                FlakeValue::Double(f64::INFINITY),
                FlakeValue::Long(0),
                FlakeValue::Long(5),
                FlakeValue::Long(16_777_217),
                FlakeValue::Long(100_000_000_000_000),
                FlakeValue::Long(100_000_000_376_832),
                decimal_constant("0.1"),
                decimal_constant("0.45"),
                decimal_constant("0.450000017881393"),
            ]
        };
        let wholes = || {
            vec![
                FlakeValue::Long(0),
                FlakeValue::Long(5),
                FlakeValue::Long(-5),
                FlakeValue::Long(16_777_216),
                FlakeValue::Long(16_777_217),
                FlakeValue::Long(1 << 53),
                FlakeValue::Long((1 << 53) + 1),
                FlakeValue::Long(i64::MAX),
            ]
        };
        let amounts = || {
            vec![
                FlakeValue::Long(10),
                FlakeValue::Long(0),
                FlakeValue::Long(-10),
                decimal_constant("10.00"),
                decimal_constant("10.005"),
                decimal_constant("9.99"),
                decimal_constant("1000000000000000"),
            ]
        };
        let cases: Vec<(&str, Column, &str, Vec<FlakeValue>)> = vec![
            ("float", float_column(), xsd::FLOAT, fractions()),
            ("float", float_column(), xsd::DOUBLE, fractions()),
            ("double", double_column(), xsd::DOUBLE, fractions()),
            ("double", double_column(), xsd::FLOAT, fractions()),
            ("long", long_column(), xsd::LONG, wholes()),
            ("long", long_column(), xsd::INTEGER, wholes()),
            ("long", long_column(), xsd::DECIMAL, wholes()),
            ("long", long_column(), xsd::FLOAT, wholes()),
            ("long", long_column(), xsd::DOUBLE, wholes()),
            ("int", int_column(), xsd::INT, wholes()),
            ("int", int_column(), xsd::LONG, wholes()),
            ("decimal", decimal_column(), xsd::DECIMAL, amounts()),
        ];
        type Comparison = fn(Expression, Expression) -> Expression;
        let comparisons: [(&str, Comparison); 6] = [
            ("=", Expression::eq),
            ("!=", Expression::ne),
            ("<", Expression::lt),
            ("<=", Expression::le),
            (">", Expression::gt),
            (">=", Expression::ge),
        ];

        let mut on_cells = 0;
        for (column_type, column, datatype, constants) in &cases {
            let before = on_cells;
            for constant in constants {
                for (symbol, comparison) in comparisons {
                    let filter =
                        |cell: Expression| comparison(cell, Expression::Const(constant.clone()));
                    let Some(verdicts) =
                        cell_and_term_verdicts(column.clone(), Some(datatype), &filter)
                    else {
                        continue;
                    };
                    on_cells += 1;
                    for (row, (by_cell, by_term)) in verdicts.into_iter().enumerate() {
                        assert_eq!(
                            by_cell, by_term,
                            "row {row} of a {column_type} column as {datatype}, {symbol} {constant:?}"
                        );
                    }
                }
            }
            let members = constants
                .iter()
                .take(3)
                .cloned()
                .map(Expression::Const)
                .collect::<Vec<_>>();
            let among = |cell: Expression| Expression::Call {
                func: Function::In,
                args: std::iter::once(cell).chain(members.clone()).collect(),
            };
            if let Some(verdicts) = cell_and_term_verdicts(column.clone(), Some(datatype), &among) {
                on_cells += 1;
                for (row, (by_cell, by_term)) in verdicts.into_iter().enumerate() {
                    assert_eq!(
                        by_cell, by_term,
                        "row {row} of a {column_type} column as {datatype}, IN {members:?}"
                    );
                }
            }
            // A double read as `xsd:float` is rounded, so it is never its cell.
            let rounded = *column_type == "double" && *datatype == xsd::FLOAT;
            assert_eq!(
                on_cells - before > constants.len(),
                !rounded,
                "a {column_type} column as {datatype}"
            );
        }
    }

    /// Under a datatype that rounds a column's cells, the range a scan is
    /// given keeps every row the FILTER keeps, and leaves others out.
    #[test]
    fn a_range_for_rounded_terms_keeps_every_row_the_filter_keeps() {
        use crate::r2rml::cells::on_cells;
        use crate::r2rml::{ScanCmpOp, ScanValue};
        use fluree_db_tabular::FieldType;
        use fluree_vocab::xsd;

        let decimal = |text: &str, unscaled: i128, scale: i8| {
            (
                decimal_constant(text),
                ScanValue::Decimal { unscaled, scale },
            )
        };
        let long = |n: i64| (FlakeValue::Long(n), ScanValue::Int(n));
        let double = |d: f64| (FlakeValue::Double(d), ScanValue::Double(d));
        let constants = [
            decimal("-0.05", -5, 2),
            decimal("99.1", 991, 1),
            decimal("0.450000017881393", 450_000_017_881_393, 15),
            decimal("16777217.01", 1_677_721_701, 2),
            decimal("9007199254740993.5", 90_071_992_547_409_935, 1),
            long(0),
            long(99),
            long(-3),
            long(16_777_217),
            long((1 << 53) + 1),
            double(0.1),
            double(-0.05),
            double(f64::from(99.1_f32)),
            double(1e15),
            double(3e38),
            double(1e39),
            double(-1e39),
            double(1e-46),
        ];
        // Decimal cells of scale 2 around each constant, and doubles around
        // the floats beside it and the points halfway between them.
        let mut decimals: Vec<Option<i128>> = vec![None, Some(0), Some(1), Some(-1)];
        let mut doubles: Vec<Option<f64>> = vec![
            None,
            Some(0.0),
            Some(-0.0),
            Some(f64::NAN),
            Some(f64::INFINITY),
            Some(f64::NEG_INFINITY),
            Some(f64::MAX),
            Some(1e300),
        ];
        for (constant, _) in &constants {
            let value = match constant {
                FlakeValue::Long(n) => *n as f64,
                FlakeValue::Double(d) => *d,
                other => other.to_string().parse().unwrap(),
            };
            let at_scale = value * 100.0;
            if at_scale.abs() < 1e30 {
                let step = ((at_scale.abs() * 2f64.powi(-24)) as i128).max(1);
                for steps in -6..=6 {
                    decimals.push(Some(at_scale as i128 + steps * step));
                    decimals.push(Some(at_scale as i128 + steps));
                }
            }
            let mut float = value as f32;
            for _ in 0..5 {
                float = float.next_down();
            }
            for _ in 0..11 {
                let above = float.next_up();
                let halfway = f64::midpoint(f64::from(float), f64::from(above));
                for cell in [f64::from(float), halfway] {
                    doubles.extend([cell.next_down(), cell, cell.next_up()].map(Some));
                }
                float = above;
            }
        }
        let decimal_column = Column::Decimal {
            values: decimals,
            precision: 38,
            scale: 2,
        };
        let double_column = Column::Float64(doubles);
        let cases = [
            (
                decimal_column.clone(),
                FieldType::Decimal {
                    precision: 38,
                    scale: 2,
                },
                xsd::FLOAT,
            ),
            (
                decimal_column,
                FieldType::Decimal {
                    precision: 38,
                    scale: 2,
                },
                xsd::DOUBLE,
            ),
            (double_column, FieldType::Float64, xsd::FLOAT),
        ];
        type Comparison = fn(Expression, Expression) -> Expression;
        let comparisons: [(ScanCmpOp, Comparison); 5] = [
            (ScanCmpOp::Eq, Expression::eq),
            (ScanCmpOp::Lt, Expression::lt),
            (ScanCmpOp::LtEq, Expression::le),
            (ScanCmpOp::Gt, Expression::gt),
            (ScanCmpOp::GtEq, Expression::ge),
        ];
        let (mut stated, mut kept_rows, mut left_out) = (0, 0, 0);
        let mut check = |column: &Column,
                         field_type: FieldType,
                         datatype: &str,
                         op: ScanCmpOp,
                         value: &ScanValue,
                         filter: &dyn Fn(Expression) -> Expression| {
            let (by_cell, by_term) = verdicts(column.clone(), Some(datatype), filter);
            assert!(by_cell.is_none(), "a rounded term is not its cell");
            let Some(range) = on_cells(field_type, Some(datatype), op, value) else {
                return;
            };
            assert!(!range.exact);
            stated += 1;
            for (row, by_term) in by_term.into_iter().enumerate() {
                let in_range = range
                    .tests
                    .iter()
                    .all(|test| test.passes(column, row).expect("the column's kind"));
                assert!(
                    in_range || !by_term,
                    "row {row} passes {op:?} {value:?} as {datatype} and is outside {range:?}"
                );
                kept_rows += usize::from(by_term);
                left_out += usize::from(!in_range);
            }
        };
        for (column, field_type, datatype) in &cases {
            for (constant, value) in &constants {
                for (op, comparison) in comparisons {
                    let filter =
                        |cell: Expression| comparison(cell, Expression::Const(constant.clone()));
                    check(column, *field_type, datatype, op, value, &filter);
                }
            }
            // Whole numbers, which a rounded term can equal.
            let members: Vec<(FlakeValue, ScanValue)> = constants[5..8].to_vec();
            let among = |cell: Expression| Expression::Call {
                func: Function::In,
                args: std::iter::once(cell)
                    .chain(members.iter().map(|(c, _)| Expression::Const(c.clone())))
                    .collect(),
            };
            let set = ScanValue::Set(members.iter().map(|(_, v)| v.clone()).collect());
            check(column, *field_type, datatype, ScanCmpOp::In, &set, &among);
        }
        assert!(stated > 200, "{stated} ranges were stated");
        assert!(kept_rows > 5000, "{kept_rows} rows passed a filter");
        assert!(left_out > 5000, "{left_out} rows were outside a range");
    }

    #[test]
    fn a_filter_is_evaluated_on_cells_only_where_the_cells_are_its_terms() {
        use fluree_vocab::xsd;

        let longs = || Column::Int64(vec![Some(3), Some(5), Some(16_777_217), None]);
        let five = || Expression::Const(FlakeValue::Long(5));
        let under_five = |cell: Expression| Expression::lt(cell, five());
        let on_cells =
            |column: Column, datatype: Option<&str>, filter: &dyn Fn(Expression) -> Expression| {
                cell_and_term_verdicts(column, datatype, filter).map(|verdicts| {
                    verdicts
                        .into_iter()
                        .map(|(by_cell, _)| by_cell)
                        .collect::<Vec<_>>()
                })
            };

        assert_eq!(
            on_cells(longs(), Some(xsd::LONG), &under_five),
            Some(vec![true, false, false, false])
        );
        assert_eq!(
            on_cells(longs(), Some(xsd::LONG), &|cell| Expression::and(vec![
                Expression::gt(cell.clone(), Expression::Const(FlakeValue::Long(3))),
                Expression::lt(cell, Expression::Const(FlakeValue::Long(16_777_217))),
            ])),
            Some(vec![false, true, false, false])
        );
        assert_eq!(
            on_cells(longs(), Some(xsd::FLOAT), &under_five),
            Some(vec![true, false, false, false])
        );

        // A term that is no number, or one many cells share.
        assert_eq!(on_cells(longs(), None, &under_five), None);
        assert_eq!(on_cells(longs(), Some(xsd::STRING), &under_five), None);
        assert_eq!(on_cells(longs(), Some(xsd::BYTE), &under_five), None);
        assert_eq!(
            on_cells(longs(), Some(xsd::FLOAT), &|cell| Expression::eq(
                cell,
                Expression::Const(FlakeValue::Long(16_777_216))
            )),
            None
        );
        // More than comparisons of a column with a constant.
        assert_eq!(
            on_cells(longs(), Some(xsd::LONG), &|cell| Expression::or(vec![
                Expression::lt(cell.clone(), five()),
                Expression::gt(cell, five()),
            ])),
            None
        );
        assert_eq!(
            on_cells(longs(), Some(xsd::LONG), &|cell| Expression::lt(
                Expression::add(cell, Expression::Const(FlakeValue::Long(0))),
                five()
            )),
            None
        );
        assert_eq!(
            on_cells(longs(), Some(xsd::LONG), &|cell| Expression::lt(
                cell.clone(),
                cell
            )),
            None
        );
        // A column or a constant that is no number, and a value no cell holds.
        assert_eq!(
            on_cells(
                Column::String(vec![Some("5".to_string())]),
                Some(xsd::STRING),
                &|cell| Expression::eq(
                    cell,
                    Expression::Const(FlakeValue::String("5".to_string()))
                )
            ),
            None
        );
        assert_eq!(
            on_cells(longs(), Some(xsd::LONG), &|cell| Expression::lt(
                cell,
                Expression::Const(FlakeValue::Double(5.5))
            )),
            None
        );
        assert_eq!(
            on_cells(
                Column::Decimal {
                    values: vec![Some(1000)],
                    precision: 18,
                    scale: 2
                },
                Some(xsd::DECIMAL),
                &|cell| Expression::eq(cell, Expression::Const(decimal_constant("10.005")))
            ),
            None
        );
    }

    /// FAMILY-C multi-constraint + filter combined (the p3+filter shape): a
    /// terminal dim row must pass BOTH its folded constant-object constraint (a
    /// flag, `row_satisfies_constraints`) AND the routed dim-side FILTER
    /// (`row_passes_filter_plan`) to enter the FK→GKey map — the conjunction the
    /// terminal-dim scan loop applies. A row failing EITHER is dropped (no
    /// over-count); this pins the combined gate the loop enforces in sequence.
    #[test]
    fn family_c_constraint_and_filter_are_conjunctive() {
        use crate::context::ExecutionContext;
        use crate::r2rml::ScanValue;
        use crate::var_registry::VarRegistry;
        use fluree_db_core::LedgerSnapshot;
        use fluree_db_r2rml::mapping::{ObjectMap, PredicateMap, PredicateObjectMap};
        use fluree_db_tabular::{BatchSchema, FieldInfo, FieldType};

        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let ctx = ExecutionContext::new(&snapshot, &vars);

        // Dim carrying BOTH an `isCurrent true` flag (constraint) and a `?segment`
        // attribute the filter constrains.
        let flag = "http://ex/isCurrent";
        let seg_pred = "http://ex/segment";
        let tm = TriplesMap::new("#Cust", "DIM_CUSTOMER")
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant(flag),
                object_map: ObjectMap::column("IS_CURRENT"),
            })
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant(seg_pred),
                object_map: ObjectMap::column("SEGMENT"),
            });
        let segment = VarId(1);
        let mut pat = R2rmlPattern::new("gs", VarId(0), None);
        pat.star_bindings = vec![(seg_pred.to_string(), segment)];

        let flag_const = ObjectConstant::Scalar(ScanValue::Bool(true));
        let checks = [ResolvedConstraint {
            canon: decimal_canonical_of(&flag_const),
            pom: PredicateObjectMap {
                predicate_map: PredicateMap::constant(flag),
                object_map: ObjectMap::column("IS_CURRENT"),
            },
            constant: flag_const,
        }];
        let mut proj = Vec::new();
        let seg_filter = Expression::ne(
            Expression::Var(segment),
            Expression::Const(FlakeValue::String("SMB".to_string())),
        );
        let fp =
            FusedR2rmlAggregateOperator::build_filter_plan(&pat, &tm, &seg_filter, &ctx, &mut proj)
                .expect("scalar filter admits");

        let schema = Arc::new(BatchSchema::new(vec![
            FieldInfo {
                name: "IS_CURRENT".to_string(),
                field_type: FieldType::Boolean,
                nullable: true,
                field_id: 1,
            },
            FieldInfo {
                name: "SEGMENT".to_string(),
                field_type: FieldType::String,
                nullable: true,
                field_id: 2,
            },
        ]));
        // rows: (current + Enterprise → keep), (current + SMB → filter drops),
        // (not current + Enterprise → constraint drops).
        let batch = ColumnBatch::new(
            schema,
            vec![
                Column::Boolean(vec![Some(true), Some(true), Some(false)]),
                Column::String(vec![
                    Some("Enterprise".to_string()),
                    Some("SMB".to_string()),
                    Some("Enterprise".to_string()),
                ]),
            ],
        )
        .unwrap();
        // The loop keeps a row iff it satisfies the constraint AND the filter.
        let kept = |row| {
            FusedR2rmlAggregateOperator::row_satisfies_constraints(&checks, &batch, row).unwrap()
                && FusedR2rmlAggregateOperator::row_passes_filter_plan(&fp, &batch, row, &ctx)
                    .unwrap()
        };
        assert!(kept(0), "current AND segment≠SMB → kept");
        assert!(!kept(1), "current but segment=SMB → filter drops");
        assert!(!kept(2), "segment≠SMB but not current → constraint drops");
    }

    /// Item 9b decline invariant (D-c5): the row-count shortcut fires ONLY for a
    /// COUNT whose every row condition is an equality on a cell the provider is
    /// handed — it DECLINES for a grouped or non-`CountRows` plan, and for a
    /// condition that is anything else, because a record count cannot see
    /// per-group partitions or a per-row match it was not given. A false positive
    /// here is exactly the over-count R-1522 named as the unacceptable outcome;
    /// this pins the predicate directly.
    #[test]
    fn count_shortcut_declines_uncounted_conditions_group_and_non_count() {
        use crate::r2rml::{ScanCmpOp, ScanFilter, ScanValue};
        use fluree_db_r2rml::mapping::{PredicateMap, PredicateObjectMap};
        const IS_CURRENT: &str = "http://ex/isCurrent";
        const REGION: &str = "http://ex/region";
        const YEAR: &str = "http://ex/year";
        const LABEL: &str = "http://ex/label";
        const NAME: &str = "http://ex/name";
        let pom = |predicate: &str, object_map: ObjectMap| PredicateObjectMap {
            predicate_map: PredicateMap::constant(predicate),
            object_map,
        };
        let column =
            |name: &str, datatype: Option<&str>, language: Option<&str>| ObjectMap::Column {
                column: name.to_string(),
                datatype: datatype.map(str::to_string),
                language: language.map(str::to_string),
                term_type: TermType::Literal,
            };
        let xsd_integer = fluree_vocab::xsd::INTEGER;
        let tm = TriplesMap::new("#Reading", "READING")
            .with_subject_template("http://ex/reading/{ID}")
            .with_predicate_object(pom(IS_CURRENT, ObjectMap::column("IS_CURRENT")))
            .with_predicate_object(pom(REGION, ObjectMap::column("REGION")))
            .with_predicate_object(pom(YEAR, column("YEAR", Some(xsd_integer), None)))
            .with_predicate_object(pom(LABEL, column("LABEL", None, Some("en"))))
            // One predicate over two columns: a row may match by either.
            .with_predicate_object(pom(NAME, ObjectMap::column("FIRST")))
            .with_predicate_object(pom(NAME, ObjectMap::column("LAST")));
        let pattern = R2rmlPattern::new("gs:main", VarId(0), None);
        let constraint = |predicate: &str, value: ScanValue| {
            let constant = ObjectConstant::Scalar(value);
            ResolvedConstraint {
                canon: decimal_canonical_of(&constant),
                pom: tm
                    .predicate_object_maps
                    .iter()
                    .find(|pom| pom.predicate_map.as_constant() == Some(predicate))
                    .unwrap()
                    .clone(),
                constant,
            }
        };
        let counted = |constraints: &[ResolvedConstraint]| {
            FusedR2rmlAggregateOperator::counted_where(&pattern, &tm, constraints, None)
        };
        let equal = |column: &str, value: ScanValue| ScanFilter {
            column: column.to_string(),
            op: ScanCmpOp::Eq,
            value,
            datatype: None,
        };
        let text = |s: &str| ScanValue::Str(s.to_string());

        // No condition: a bare COUNT.
        assert_eq!(counted(&[]), Some(vec![]));
        // A plain string and an integer are equalities on their cells; the
        // integer's canonical text is the integer.
        assert_eq!(
            counted(&[
                constraint(REGION, text("west")),
                constraint(YEAR, text("2024")),
            ]),
            Some(vec![
                equal("REGION", text("west")),
                equal("YEAR", ScanValue::Int(2024)),
            ])
        );
        assert_eq!(
            counted(&[constraint(YEAR, ScanValue::Int(2024))]),
            Some(vec![equal("YEAR", ScanValue::Int(2024))])
        );
        // Not the cell's own value: a boolean matched by its renderings (the
        // q038/9b line), an integer written another way, a string under a
        // datatype or a language, and a predicate over two columns.
        assert_eq!(
            counted(&[constraint(IS_CURRENT, ScanValue::Bool(true))]),
            None
        );
        assert_eq!(counted(&[constraint(YEAR, text("02024"))]), None);
        assert_eq!(counted(&[constraint(YEAR, ScanValue::Date(19_723))]), None);
        assert_eq!(counted(&[constraint(LABEL, text("west"))]), None);
        assert_eq!(counted(&[constraint(NAME, text("west"))]), None);
        // One uncounted condition declines the rest with it.
        assert_eq!(
            counted(&[
                constraint(REGION, text("west")),
                constraint(IS_CURRENT, ScanValue::Bool(true)),
            ]),
            None
        );

        // A FILTER compares the term itself: an integer or a date mapped with
        // no datatype is a string, and an integer past its declared width no
        // number. A constant object matches each by its text.
        let xsd_byte = fluree_vocab::xsd::BYTE;
        let xsd_date = fluree_vocab::xsd::DATE;
        let is_counted = |object_map: ObjectMap, value: ScanValue, equality| {
            equal_cell(&object_map, &value, equality).is_some()
        };
        for (datatype, value, as_values, as_text) in [
            (None, text("west"), true, true),
            (None, ScanValue::Int(7), false, true),
            (Some(xsd_integer), ScanValue::Int(7), true, true),
            (Some(xsd_byte), ScanValue::Int(7), true, true),
            (Some(xsd_byte), ScanValue::Int(300), false, true),
            (None, ScanValue::Date(20_148), false, true),
            (Some(xsd_date), ScanValue::Date(20_148), true, true),
            (Some(xsd_date), ScanValue::Int(7), false, false),
            (Some(xsd_integer), text("7"), false, false),
        ] {
            let counted =
                |equality| is_counted(column("C", datatype, None), value.clone(), equality);
            assert_eq!(
                counted(Equality::OfValues),
                as_values,
                "{datatype:?} {value:?}"
            );
            assert_eq!(counted(Equality::OfText), as_text, "{datatype:?} {value:?}");
        }

        let by_region = [equal("REGION", text("west"))];
        // Eligible: a single CountRows fold, no group, every condition counted.
        assert!(count_shortcut_eligible(Some(&[]), &[], &[Fold::CountRows]));
        assert!(count_shortcut_eligible(
            Some(&by_region),
            &[],
            &[Fold::CountRows]
        ));
        // Declines: a condition the provider would not be told.
        assert!(
            !count_shortcut_eligible(None, &[], &[Fold::CountRows]),
            "a COUNT with an uncounted condition must decline the shortcut"
        );
        // Declines: a GROUP BY key is present.
        let gcol = GroupCol {
            column: "SEG".into(),
            kind: GKind::String,
            dt_sid: Sid::new(2, "string"),
        };
        assert!(!count_shortcut_eligible(
            Some(&[]),
            &[gcol],
            &[Fold::CountRows]
        ));
        // Declines: not a bare CountRows fold (COUNT(col) / SUM / MIN / two folds / none).
        assert!(!count_shortcut_eligible(
            Some(&[]),
            &[],
            &[Fold::CountColumn("C".into())]
        ));
        assert!(!count_shortcut_eligible(
            Some(&[]),
            &[],
            &[Fold::CountRows, Fold::CountRows]
        ));
        assert!(!count_shortcut_eligible(Some(&[]), &[], &[]));
    }

    /// F1 (F-AUD-8, the q038 ungrouped/direct-path filtered-COUNT class): the
    /// recombination admits ONLY a same-subject `class scan + scalar const-object
    /// constraint scans` split (what the rewrite emits for a subject-star with no
    /// var-object member) and folds the constraints onto the class scan as
    /// `star_constraints`. Every other multi-pattern shape declines (`None`), so the
    /// existing join/decline arms still own it and no over-count is possible.
    #[test]
    fn f1_combine_constrained_class_scan_admission() {
        use crate::r2rml::{ObjectConstant, ScanValue};
        const CUST: &str = "http://ns.fluree.dev/edw#Customer";
        const OTHER: &str = "http://ns.fluree.dev/edw#Order";
        const IS_CURRENT: &str = "http://ns.fluree.dev/edw#isCurrent";
        const SEGMENT: &str = "http://ns.fluree.dev/edw#segment";
        let s = VarId(0);
        let other_s = VarId(9);
        let bool_true = || ObjectConstant::Scalar(ScanValue::Bool(true));
        let seg_ent = || ObjectConstant::Scalar(ScanValue::Str("Enterprise".to_string()));
        let class_scan = |subj: VarId, class: &str| {
            let mut p = R2rmlPattern::new("gs:main", subj, None);
            p.class_filter = Some(class.to_string());
            Pattern::R2rml(p)
        };
        let const_scan = |subj: VarId, pred: &str, c: ObjectConstant| {
            let mut p = R2rmlPattern::new("gs:main", subj, None);
            p.predicate_filter = Some(pred.to_string());
            p.object_constant = Some(c);
            Pattern::R2rml(p)
        };
        let var_member = |subj: VarId, pred: &str, obj: VarId| {
            let mut p = R2rmlPattern::new("gs:main", subj, Some(obj));
            p.predicate_filter = Some(pred.to_string());
            Pattern::R2rml(p)
        };
        let combine = FusedR2rmlAggregateOperator::combine_constrained_class_scan;

        // q038 shape: class + one const-object constraint → folds (either order).
        let folded = combine(&[class_scan(s, CUST), const_scan(s, IS_CURRENT, bool_true())])
            .expect("class + 1 const folds");
        assert_eq!(folded.class_filter.as_deref(), Some(CUST));
        assert_eq!(folded.star_constraints.len(), 1);
        assert_eq!(folded.star_constraints[0].0, IS_CURRENT);
        assert!(combine(&[const_scan(s, IS_CURRENT, bool_true()), class_scan(s, CUST)]).is_some());

        // q078/q077 shape: class + TWO const-object constraints (multi-constraint AND).
        let multi = combine(&[
            class_scan(s, CUST),
            const_scan(s, IS_CURRENT, bool_true()),
            const_scan(s, SEGMENT, seg_ent()),
        ])
        .expect("class + 2 const folds");
        assert_eq!(multi.star_constraints.len(), 2);

        // Declines: a lone class (the single-`[R2rml]` arm owns it).
        assert!(combine(&[class_scan(s, CUST)]).is_none());
        // Declines: a single const scan (no class to resolve a TriplesMap against).
        assert!(combine(&[const_scan(s, IS_CURRENT, bool_true())]).is_none());
        // Declines: two const scans, no class base.
        assert!(combine(&[
            const_scan(s, IS_CURRENT, bool_true()),
            const_scan(s, SEGMENT, seg_ent()),
        ])
        .is_none());
        // Declines: a var-object member present (a real star, not this shape).
        assert!(combine(&[class_scan(s, CUST), var_member(s, SEGMENT, VarId(2))]).is_none());
        // Declines: a cross-subject FK-join shape (the join arm owns it).
        assert!(combine(&[
            class_scan(s, CUST),
            const_scan(other_s, IS_CURRENT, bool_true())
        ])
        .is_none());
        // Declines: two class scans → ambiguous base.
        assert!(combine(&[
            class_scan(s, CUST),
            class_scan(s, OTHER),
            const_scan(s, IS_CURRENT, bool_true()),
        ])
        .is_none());
        // Declines: a bound-subject member (subject_constant set, no subject var).
        let mut bound_class = R2rmlPattern::new("gs:main", s, None);
        bound_class.subject_var = None;
        bound_class.subject_constant = Some("http://ex/cust/1".to_string());
        bound_class.class_filter = Some(CUST.to_string());
        assert!(combine(&[
            Pattern::R2rml(bound_class),
            const_scan(s, IS_CURRENT, bool_true()),
        ])
        .is_none());
        // Declines: a non-R2RML pattern present.
        assert!(combine(&[class_scan(s, CUST), Pattern::Filter(Expression::Var(s))]).is_none());
    }

    /// F1 diagnosis + fix, end to end through the REAL rewrite: the direct-path
    /// ungrouped constrained COUNT `?s a Customer ; isCurrent true` (q038) rewrites
    /// to TWO separate R2rml patterns (a class scan + a standalone `isCurrent=true`
    /// scan) — the split that misses the single-`[R2rml]` fused gate and forces a
    /// materialize. Its GROUPED sibling q022 (which adds a var-object `?seg`)
    /// already rewrites to ONE fused pattern. `combine_constrained_class_scan`
    /// re-folds the q038 split into one class-scan-with-`star_constraints` pattern
    /// whose constraint the single-table 9b fold resolves — and the resulting
    /// non-empty `fact_constraints` keeps the delete-blind manifest COUNT shortcut
    /// declined. The multi-constraint direct-path variant (the new q078 member)
    /// folds two.
    #[test]
    fn f1_rewrite_splits_then_combine_refolds() {
        use crate::ir::triple::{Ref, Term, TriplePattern};
        use fluree_db_core::LedgerSnapshot;
        use fluree_db_r2rml::mapping::{PredicateMap, PredicateObjectMap};
        const TYPE: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type";
        const CUST: &str = "http://ns.fluree.dev/edw#Customer";
        const IS_CURRENT: &str = "http://ns.fluree.dev/edw#isCurrent";
        const SEGMENT: &str = "http://ns.fluree.dev/edw#segment";

        let customer = TriplesMap::new("#Customer", "DIM_CUSTOMER")
            .with_subject_template("http://ns.fluree.dev/edw/customer/{CUSTOMER_KEY}")
            .with_class(CUST)
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant(IS_CURRENT),
                object_map: ObjectMap::column("IS_CURRENT"),
            })
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant(SEGMENT),
                object_map: ObjectMap::column("SEGMENT"),
            });
        let mapping = CompiledR2rmlMapping::new(vec![customer]);
        let snapshot = LedgerSnapshot::genesis("test:main");
        let tm = mapping.triples_maps.values().next().unwrap();

        let s = VarId(0);
        let seg = VarId(1);
        let triple = |p: Ref, o: Term| Pattern::Triple(TriplePattern::new(Ref::Var(s), p, o));
        let type_tp = triple(Ref::Iri(Arc::from(TYPE)), Term::Iri(Arc::from(CUST)));
        let flag_tp = triple(
            Ref::Iri(Arc::from(IS_CURRENT)),
            Term::Value(FlakeValue::Boolean(true)),
        );
        let seg_var_tp = triple(Ref::Iri(Arc::from(SEGMENT)), Term::Var(seg));
        let seg_const_tp = triple(
            Ref::Iri(Arc::from(SEGMENT)),
            Term::Value(FlakeValue::String("Enterprise".to_string())),
        );
        let rewrite = |pats: &[Pattern]| {
            rewrite_patterns_for_r2rml(
                pats,
                "gs:main",
                &snapshot,
                Some(&mapping),
                &crate::r2rml::set_semantics::TableKeyEvidence::assume_keyed_by_subjects(&mapping),
                false,
                false,
            )
            .patterns
        };

        // q038: the direct-path ungrouped constrained COUNT splits into 2 patterns.
        let q038 = rewrite(&[type_tp.clone(), flag_tp.clone()]);
        assert_eq!(
            q038.len(),
            2,
            "q038 (no var-object member) rewrites to a split class + const scan — the fusion gap"
        );
        let folded = FusedR2rmlAggregateOperator::combine_constrained_class_scan(&q038)
            .expect("F1 recombines the q038 split");
        assert_eq!(folded.class_filter.as_deref(), Some(CUST));
        assert_eq!(folded.star_constraints.len(), 1);
        // The 9b fold resolves the folded constraint to one scalar-column check ...
        let checks = FusedR2rmlAggregateOperator::resolve_star_constraint_checks(&folded, tm)
            .expect("scalar column constraint resolves");
        assert_eq!(checks.len(), 1);
        // ... and a boolean matched by its renderings is no equality on a cell,
        // which keeps the row-count shortcut declined.
        let counted = FusedR2rmlAggregateOperator::counted_where(&folded, tm, &checks, None);
        assert!(
            !count_shortcut_eligible(counted.as_deref(), &[], &[Fold::CountRows]),
            "the constrained COUNT must not take the row-count shortcut"
        );

        // q022 (grouped, adds var-object ?seg) already fuses in the rewrite: ONE
        // pattern carrying the class + the isCurrent star_constraint. combine is a
        // no-op for it (the single-`[R2rml]` arm owns it).
        let q022 = rewrite(&[type_tp.clone(), flag_tp.clone(), seg_var_tp.clone()]);
        assert_eq!(q022.len(), 1, "q022 fuses in the rewrite (var-object base)");
        assert!(FusedR2rmlAggregateOperator::combine_constrained_class_scan(&q022).is_none());

        // Multi-constraint direct path (the new q078 member): class + 2 const → 3
        // split patterns → combine refolds to one pattern with 2 constraints.
        let q078 = rewrite(&[type_tp.clone(), flag_tp.clone(), seg_const_tp.clone()]);
        assert_eq!(q078.len(), 3, "multi-constraint direct path splits into 3");
        let folded_multi = FusedR2rmlAggregateOperator::combine_constrained_class_scan(&q078)
            .expect("F1 recombines the multi-constraint split");
        assert_eq!(folded_multi.star_constraints.len(), 2);
        let checks_multi =
            FusedR2rmlAggregateOperator::resolve_star_constraint_checks(&folded_multi, tm)
                .expect("both scalar constraints resolve");
        assert_eq!(checks_multi.len(), 2);
    }

    /// Item 9 MIN/MAX admission scope: only numeric and date/timestamp datatypes
    /// fold; string (collation), boolean, custom, and un-annotated (→ xsd:string)
    /// columns decline to the generic pipeline. Parity of the fold itself comes from
    /// materializing the same term + `compare_bindings`; this gate only scopes the
    /// mechanism to the audit item's covered types (F-AUD-8).
    #[test]
    fn minmax_admissible_datatype_scope() {
        use fluree_vocab::xsd;
        for dt in [
            xsd::INTEGER,
            xsd::LONG,
            xsd::INT,
            xsd::DECIMAL,
            xsd::DOUBLE,
            xsd::FLOAT,
            xsd::DATE,
            xsd::DATE_TIME,
        ] {
            assert!(minmax_admissible_datatype(Some(dt)), "{dt} should fold");
        }
        for dt in [xsd::STRING, xsd::BOOLEAN, "http://ex/custom"] {
            assert!(
                !minmax_admissible_datatype(Some(dt)),
                "{dt} should decline (collation / non-orderable / out of scope)"
            );
        }
        assert!(
            !minmax_admissible_datatype(None),
            "an un-annotated column (→ xsd:string) declines"
        );
    }

    /// Item 9 MIN/MAX tie-break parity (R-1522): the fold must resolve an
    /// equal-BUT-differently-rendered extreme the SAME way the generic
    /// `agg_min`/`agg_max` do — MIN keeps the FIRST of the ties, MAX keeps the LAST
    /// (`min_by`/`max_by` semantics). The reachable concrete case is a double column
    /// carrying both `+0.0` and `-0.0`: they compare Equal but render "0" vs "-0",
    /// so picking the wrong one on a tie breaks byte-parity. (A single decimal column
    /// has a fixed scale, so it can't hold two renderings of one value — but the same
    /// `Equal`-by-value rule covers `1.50` vs `1.5` if such a pair ever reached the
    /// fold; the pure-logic assertions below pin that rule directly.)
    #[test]
    fn minmax_tie_break_matches_generic_agg() {
        use crate::sort::compare_bindings;
        use std::cmp::Ordering;
        // The replace predicate == min_by (first) / max_by (last) tie-breaking.
        assert!(
            !minmax_should_replace(false, Ordering::Equal),
            "MIN keeps the FIRST on a tie"
        );
        assert!(
            minmax_should_replace(true, Ordering::Equal),
            "MAX keeps the LAST on a tie"
        );
        assert!(minmax_should_replace(false, Ordering::Less));
        assert!(!minmax_should_replace(false, Ordering::Greater));
        assert!(minmax_should_replace(true, Ordering::Greater));
        assert!(!minmax_should_replace(true, Ordering::Less));

        // Concrete reachable case: ±0.0 compare Equal but render differently.
        let pos = Binding::lit(FlakeValue::Double(0.0), Sid::xsd_double());
        let neg = Binding::lit(FlakeValue::Double(-0.0), Sid::xsd_double());
        assert_eq!(
            compare_bindings(&pos, &neg),
            Ordering::Equal,
            "+0.0 and -0.0 compare Equal"
        );
        let bits = |b: &Binding| match b {
            Binding::Lit {
                val: FlakeValue::Double(d),
                ..
            } => d.to_bits(),
            _ => panic!("expected a double lit"),
        };
        // Fold over [+0.0, -0.0] in scan order: MAX must end on -0.0 (the LAST,
        // matching agg_max); MIN must end on +0.0 (the FIRST, matching agg_min).
        // Under the old first-on-ties MAX this would keep +0.0 and diverge.
        for (is_max, generic) in [
            (
                true,
                AggregateFn::Max(VarId(0)).apply(&Binding::Grouped(vec![pos.clone(), neg.clone()])),
            ),
            (
                false,
                AggregateFn::Min(VarId(0)).apply(&Binding::Grouped(vec![pos.clone(), neg.clone()])),
            ),
        ] {
            let mut best = pos.clone();
            if minmax_should_replace(is_max, compare_bindings(&neg, &best)) {
                best = neg.clone();
            }
            assert_eq!(
                bits(&best),
                bits(&generic),
                "fused {} tie-break must match the generic aggregate",
                if is_max { "MAX" } else { "MIN" }
            );
        }
    }

    /// Q2 lang/IRI admission gate: a fused group key — the single-table key OR the
    /// join path's terminal-dim key, both of which call this SAME shared predicate
    /// before applying the `xsd:string` default — must be a PLAIN LITERAL. A
    /// language-tagged (`rdf:langString`) or IRI-/blank-node-typed column declines,
    /// because the fold's `xsd:string` default would mis-encode the materialized
    /// term (a different datatype/lang/term-type Sid) and the grouped key would
    /// disagree with the generic materialize path.
    #[test]
    fn q2_group_key_plain_literal_gate() {
        use fluree_db_r2rml::mapping::{PredicateMap, PredicateObjectMap};
        let pred = "http://ex/attr";
        let make = |om: ObjectMap| {
            let tm =
                TriplesMap::new("http://ex/TM", "T").with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant(pred),
                    object_map: om,
                });
            let mut pat = R2rmlPattern::new("gs", VarId(0), None);
            pat.star_bindings = vec![(pred.to_string(), VarId(1))];
            (pat, tm)
        };
        let col = |datatype: Option<&str>, language: Option<&str>, term_type: TermType| {
            ObjectMap::Column {
                column: "C".into(),
                datatype: datatype.map(str::to_string),
                language: language.map(str::to_string),
                term_type,
            }
        };
        let is_plain = |om: ObjectMap| {
            let (p, t) = make(om);
            FusedR2rmlAggregateOperator::group_key_col_is_plain_literal(&p, &t, VarId(1))
        };

        // Plain literal (un-annotated) and a typed literal both admit.
        assert!(is_plain(col(None, None, TermType::Literal)));
        assert!(is_plain(col(
            Some("http://www.w3.org/2001/XMLSchema#integer"),
            None,
            TermType::Literal
        )));
        // Language-tagged, IRI-typed, and blank-node-typed all decline.
        assert!(!is_plain(col(None, Some("en"), TermType::Literal)));
        assert!(!is_plain(col(None, None, TermType::Iri)));
        assert!(!is_plain(col(None, None, TermType::BlankNode)));
    }
    use crate::ir::triple::{Ref, Term, TriplePattern};
    use crate::ir::{Query, QueryOutput, ReasoningConfig};
    use fluree_db_core::Sid;
    use fluree_graph_json_ld::ParsedContext;

    fn graph_triple(s: VarId, o: VarId) -> Pattern {
        Pattern::Graph {
            name: GraphName::Iri(Arc::from("gs:main")),
            patterns: vec![Pattern::Triple(TriplePattern::new(
                Ref::Var(s),
                Ref::Sid(Sid::new(100, "p")),
                Term::Var(o),
            ))],
        }
    }

    fn count_query(
        group_by: Vec<VarId>,
        patterns: Vec<Pattern>,
        out: VarId,
        counted: VarId,
    ) -> Query {
        let agg = AggregateSpec {
            function: AggregateFn::Count(counted),
            output_var: out,
        };
        Query {
            context: ParsedContext::default(),
            orig_context: None,
            output: QueryOutput::select_all(vec![out]),
            patterns,
            reasoning: ReasoningConfig::default(),
            grouping: Grouping::assemble(group_by, vec![agg], vec![], None)
                .expect("valid grouping"),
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

    #[test]
    fn detects_graph_count_shape() {
        let (s, o, c) = (VarId(0), VarId(1), VarId(2));
        let q = count_query(vec![], vec![graph_triple(s, o)], c, o);
        assert!(detect_fused_r2rml_aggregate(&q).is_some());
    }

    #[test]
    fn dim_dup_join_key_always_declines() {
        // The dim-scan lookup's soundness gate (#1490 review, HARDENED by the R-1528
        // duplicate-parent-key item): a duplicate parent join key means the
        // materialized join FANS OUT, which one entry per key cannot represent — so
        // ANY duplicate (conflicting OR equal group-keys) declines the fused plan
        // (caller returns Ok(None) → generic pipeline). Proper star schemas have
        // unique parent keys, so this never fires there.
        let integer = |n: i64| DimKey::Int(n);
        let text = |t: &str| DimKey::Text(vec![t.to_string()]);
        let pair = |a: &str, b: &str| DimKey::Text(vec![a.to_string(), b.to_string()]);
        type Keys = [(fn() -> DimLookup, [DimKey; 3]); 3];
        let by_text = || {
            let mut lookup = DimLookup::new();
            assert!(lookup.insert_new(DimKey::Text(vec!["x".to_string()]), vec![GKey::Null]));
            lookup
        };
        let cases: Keys = [
            (DimLookup::new, [integer(1), integer(1), integer(2)]),
            (by_text, [text("1"), integer(1), text("2")]),
            (
                DimLookup::new,
                [pair("1", "a"), pair("1", "a"), pair("1", "b")],
            ),
        ];
        for (lookup, [first, again, other]) in cases {
            let mut lookup = lookup();
            let held = lookup.len();
            assert!(lookup.insert_new(first, vec![GKey::Str("A".into())]));
            assert_eq!(lookup.len(), held + 1);
            // equal-value duplicate → declines: the fan-out would under-count.
            assert!(!lookup.insert_new(
                match &again {
                    DimKey::Int(n) => DimKey::Int(*n),
                    DimKey::Text(t) => DimKey::Text(t.clone()),
                },
                vec![GKey::Str("A".into())]
            ));
            // conflicting duplicate (different attrs) → declines (mis-attribution).
            assert!(!lookup.insert_new(again, vec![GKey::Str("B".into())]));
            assert_eq!(lookup.len(), held + 1, "a declined key changes nothing");
            // a distinct key still inserts.
            assert!(lookup.insert_new(other, vec![GKey::Int(9)]));
        }
    }

    fn key_batch(columns: Vec<(&str, Column)>) -> ColumnBatch {
        use fluree_db_tabular::{BatchSchema, FieldInfo, FieldType};
        let fields = columns
            .iter()
            .enumerate()
            .map(|(i, (name, column))| FieldInfo {
                name: name.to_string(),
                field_type: match column {
                    Column::Int64(_) => FieldType::Int64,
                    Column::Int32(_) => FieldType::Int32,
                    Column::Float64(_) => FieldType::Float64,
                    Column::Boolean(_) => FieldType::Boolean,
                    _ => FieldType::String,
                },
                nullable: true,
                field_id: i as i32 + 1,
            })
            .collect();
        ColumnBatch::new(
            Arc::new(BatchSchema::new(fields)),
            columns.into_iter().map(|(_, column)| column).collect(),
        )
        .unwrap()
    }

    /// A dimension's lookup as its build makes it, and the same keys as the
    /// text they were matched by before a lookup held integers.
    fn lookup_and_text_of(
        key_cols: &[String],
        dim: &ColumnBatch,
    ) -> (DimLookup, std::collections::HashMap<Vec<String>, Vec<GKey>>) {
        let mut lookup = DimLookup::new();
        let mut by_text = std::collections::HashMap::new();
        let keys = KeyColumns::of(key_cols, dim);
        for row in 0..dim.num_rows {
            let gkeys = vec![GKey::Int((row % 2) as i128)];
            let Some(text) = get_join_key_from_batch(key_cols, dim, row) else {
                assert!(keys.at(row).is_none(), "a null key is no key");
                continue;
            };
            let new = !by_text.contains_key(&text);
            assert_eq!(
                lookup.insert_new(keys.at(row).unwrap(), gkeys.clone()),
                new,
                "row {row}: {text:?}"
            );
            by_text.entry(text).or_insert(gkeys);
        }
        (lookup, by_text)
    }

    #[test]
    fn a_lookup_by_integer_joins_the_rows_the_text_of_the_keys_joins() {
        let text = |values: &[Option<&str>]| {
            Column::String(values.iter().map(|v| v.map(str::to_string)).collect())
        };
        let dims = [
            (
                Column::Int64(vec![
                    Some(7),
                    Some(-3),
                    None,
                    Some(0),
                    Some(i64::MIN),
                    Some(7),
                ]),
                true,
            ),
            (Column::Int32(vec![Some(7), Some(-3), None, Some(0)]), true),
            (
                text(&[Some("7"), Some("07"), Some("+7"), None, Some("x")]),
                false,
            ),
            (Column::Float64(vec![Some(7.0), Some(0.5), None]), false),
            (Column::Boolean(vec![Some(true), None]), false),
        ];
        let facts = [
            Column::Int64(vec![
                Some(7),
                Some(-3),
                Some(0),
                Some(8),
                None,
                Some(i64::MIN),
            ]),
            Column::Int32(vec![Some(7), Some(-3), Some(0), Some(8), None]),
            text(&[
                Some("7"),
                Some("07"),
                Some("+7"),
                Some("-3"),
                Some("-0"),
                Some("0"),
                Some(" 7"),
                Some("7.0"),
                Some("0.5"),
                Some("true"),
                Some("x"),
                Some("-9223372036854775808"),
                Some("9223372036854775808"),
                None,
            ]),
            Column::Float64(vec![Some(7.0), Some(0.5), Some(-3.0), None]),
            Column::Boolean(vec![Some(true), Some(false), None]),
        ];
        let (key_cols, fk_cols) = (vec!["K".to_string()], vec!["FK".to_string()]);
        for (dim_col, by_integer) in dims {
            let dim = key_batch(vec![("K", dim_col)]);
            let (lookup, by_text) = lookup_and_text_of(&key_cols, &dim);
            assert_eq!(matches!(lookup, DimLookup::Int(_)), by_integer);
            assert_eq!(lookup.len(), by_text.len());
            let lookup = lookup.built();
            for fact_col in &facts {
                let fact = key_batch(vec![("FK", fact_col.clone())]);
                let integer = lookup.integer_fact_key(&fk_cols, &fact);
                assert_eq!(
                    integer.is_some(),
                    by_integer && matches!(fact_col, Column::Int64(_) | Column::Int32(_)),
                    "an integer key against an integer lookup is read as its cell"
                );
                let mut scratch = Vec::new();
                for row in 0..fact.num_rows {
                    let joined = get_join_key_from_batch(&fk_cols, &fact, row)
                        .and_then(|key| by_text.get(&key).map(Vec::as_slice));
                    assert_eq!(
                        lookup.probe(integer, &fk_cols, &fact, row, &mut scratch),
                        joined,
                        "fact row {row} of {fact_col:?} against {:?}",
                        dim.columns[0]
                    );
                }
            }
        }
    }

    #[test]
    fn a_lookup_holds_each_distinct_tuple_once_while_they_are_few() {
        let rows = 3 * INTERNED_TUPLES as i64;
        let key_cols = vec!["K".to_string()];
        let dim = key_batch(vec![("K", Column::Int64((0..rows).map(Some).collect()))]);
        let (lookup, _) = lookup_and_text_of(&key_cols, &dim);
        let DimLookup::Int(by_integer) = &lookup else {
            panic!("one integer column is held as integers");
        };
        assert_eq!(by_integer.keys.len(), rows as usize);
        assert_eq!(by_integer.tuples.len(), 2, "two tuples, however many keys");

        // A tuple per key: correct past the point where repeats stop being told.
        let mut lookup = DimLookup::new();
        for n in 0..rows {
            assert!(lookup.insert_new(DimKey::Int(n), vec![GKey::Int(i128::from(n))]));
        }
        for n in 0..rows {
            assert_eq!(
                lookup.get(&DimKey::Int(n)),
                Some(&[GKey::Int(i128::from(n))][..])
            );
        }
        let DimLookup::Int(by_integer) = &lookup else {
            panic!("one integer column is held as integers");
        };
        assert!(by_integer.places.is_none());
        assert_eq!(by_integer.tuples.len(), rows as usize);
    }

    #[test]
    fn a_key_of_several_columns_or_a_late_text_key_is_matched_as_text() {
        let (key_cols, fk_cols) = (
            vec!["A".to_string(), "B".to_string()],
            vec!["FA".to_string(), "FB".to_string()],
        );
        let dim = key_batch(vec![
            ("A", Column::Int64(vec![Some(1), Some(1), Some(2), None])),
            (
                "B",
                Column::Int32(vec![Some(10), Some(11), Some(10), Some(10)]),
            ),
        ]);
        let (lookup, by_text) = lookup_and_text_of(&key_cols, &dim);
        assert!(matches!(lookup, DimLookup::Text(_)));
        let fact = key_batch(vec![
            ("FA", Column::Int64(vec![Some(1), Some(2), Some(2), None])),
            (
                "FB",
                Column::Int64(vec![Some(11), Some(10), Some(11), Some(10)]),
            ),
        ]);
        assert!(lookup.integer_fact_key(&fk_cols, &fact).is_none());
        let mut scratch = Vec::new();
        for row in 0..fact.num_rows {
            let joined = get_join_key_from_batch(&fk_cols, &fact, row)
                .and_then(|key| by_text.get(&key).map(Vec::as_slice));
            assert_eq!(
                lookup.probe(None, &fk_cols, &fact, row, &mut scratch),
                joined
            );
        }

        // Integers first, then a key that is no integer: every key keeps its tuple.
        let mut lookup = DimLookup::new();
        assert!(lookup.insert_new(DimKey::Int(5), vec![GKey::Str("five".into())]));
        assert!(lookup.insert_new(
            DimKey::Text(vec!["05".into()]),
            vec![GKey::Str("o-five".into())]
        ));
        assert!(matches!(lookup, DimLookup::Text(_)));
        assert!(!lookup.insert_new(DimKey::Int(5), vec![GKey::Null]));
        assert_eq!(
            lookup.get(&DimKey::Int(5)),
            Some(&[GKey::Str("five".into())][..])
        );
        assert_eq!(
            lookup.get(&DimKey::Text(vec!["05".into()])),
            Some(&[GKey::Str("o-five".into())][..])
        );
    }

    /// D2 (#1514 review): this PR WIDENS fused-aggregate admission into the JOIN fold
    /// (W4-2 mixed fact+dim GROUP BY keys, and dim-side E2), which reaches
    /// `DimLookup::insert_new` via `resolve_join_at_open`'s terminal-dim scan. B1 made
    /// it decline ANY duplicate parent join key; `dim_dup_join_key_
    /// always_declines` guards that primitive. THIS test guards the other half — that
    /// the CALLER (`resolve_join_at_open`, reached only by the widened join shapes)
    /// propagates the decline to `Ok(None)` when the dim has a NON-PK (repeating) join
    /// key, so the fuse falls back to the sound materialize path instead of
    /// under-counting the fan-out. A UNIQUE-key control FUSES (`Ok(Some)`), isolating
    /// the duplicate key as the sole cause: a broken fixture would fail the control
    /// rather than pass vacuously. SF01's unique PKs mean the corpus can never raise
    /// this, which is exactly why 0 hash mismatches is not evidence here.
    ///
    /// BOUNDARY: only the JOIN fold reaches `DimLookup::insert_new`. E1 (disjoint-colocated
    /// shared-predicate class fusion), C5 (single-data-view fold), and a fact-only E2
    /// flag all take the SINGLE-scan fold (`resolve_at_open`, `scan_table` n=1) and
    /// never build a FK→GKey map — so the widened-shape concern does not extend to
    /// them. `route_group_key_sources_mixed_and_declines` covers which keys route to a
    /// dim vs the fact.
    #[tokio::test]
    async fn join_fold_declines_on_non_pk_dim_join_key() {
        use crate::r2rml::{ColumnBatchStream, R2rmlProvider, R2rmlTableProvider, ScanFilter};
        use crate::seed::EmptyOperator;
        use crate::var_registry::VarRegistry;
        use async_trait::async_trait;
        use fluree_db_core::LedgerSnapshot;
        use fluree_db_r2rml::mapping::{
            CompiledR2rmlMapping, ObjectMap, PredicateMap, PredicateObjectMap, RefObjectMap,
            TriplesMap,
        };
        use fluree_db_tabular::{BatchSchema, Column, ColumnBatch, FieldInfo, FieldType};
        use std::sync::Arc;

        // Star mapping: SALES (fact) --custRef(RefObjectMap CUST_FK->CID)--> CUSTOMER
        // (dim). Fact scalar attr `channel` (CHANNEL col), dim scalar attr `region`
        // (REGION col) — the two group keys of a W4-2 MIXED rollup.
        let mapping = Arc::new(CompiledR2rmlMapping::new(vec![
            TriplesMap::new("#Sales", "sales")
                .with_subject_template("http://ex/sale/{SID}")
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/channel"),
                    object_map: ObjectMap::column("CHANNEL"),
                })
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/custRef"),
                    object_map: ObjectMap::RefObjectMap(RefObjectMap::new(
                        "#Customer",
                        "CUST_FK",
                        "CID",
                    )),
                }),
            TriplesMap::new("#Customer", "customer")
                .with_subject_template("http://ex/cust/{CID}")
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/region"),
                    object_map: ObjectMap::column("REGION"),
                }),
        ]));

        // W4-2 patterns: fact(subj ?0) binds channel=?10 (fact key) and custRef=?1
        // (=dim subject, the join var); dim(subj ?1) binds region=?11 (dim key).
        let (s, cust, channel, region, cnt) = (VarId(0), VarId(1), VarId(10), VarId(11), VarId(20));
        let mut fact = R2rmlPattern::new("gs", s, None);
        fact.triples_map_iri = Some("#Sales".to_string());
        fact.star_bindings = vec![
            ("http://ex/channel".to_string(), channel),
            ("http://ex/custRef".to_string(), cust),
        ];
        let mut dim = R2rmlPattern::new("gs", cust, None);
        dim.triples_map_iri = Some("#Customer".to_string());
        dim.star_bindings = vec![("http://ex/region".to_string(), region)];
        let pats = [&fact, &dim];

        fn customer_batch(cids: Vec<Option<i64>>) -> ColumnBatch {
            let schema = Arc::new(BatchSchema::new(vec![
                FieldInfo {
                    name: "CID".to_string(),
                    field_type: FieldType::Int64,
                    nullable: true,
                    field_id: 1,
                },
                FieldInfo {
                    name: "REGION".to_string(),
                    field_type: FieldType::String,
                    nullable: true,
                    field_id: 2,
                },
            ]));
            let regions: Vec<Option<String>> =
                vec![Some("East".to_string()), Some("West".to_string())];
            ColumnBatch::new(schema, vec![Column::Int64(cids), Column::String(regions)]).unwrap()
        }

        // The terminal-dim provider. `dup` toggles the CUSTOMER join key from a proper
        // PK (10, 20) to a NON-PK repeat (10, 10) — the fan-out the single-entry
        // FK->GKey map cannot represent. (resolve_join_at_open scans ONLY the dim; the
        // fact scan is deferred to next_batch.)
        #[derive(Debug)]
        struct DimProvider {
            dup: bool,
        }
        #[async_trait]
        impl R2rmlTableProvider for DimProvider {
            async fn scan_table(
                &self,
                _gs: &str,
                table: &str,
                _proj: &[String],
                _filters: &[ScanFilter],
                _topk: Option<&crate::r2rml::ScanTopK>,
                _t: Option<i64>,
            ) -> Result<ColumnBatchStream> {
                assert_eq!(
                    table, "customer",
                    "the one-hop join scans only the dim here"
                );
                let cids = if self.dup {
                    vec![Some(10), Some(10)]
                } else {
                    vec![Some(10), Some(20)]
                };
                let b = customer_batch(cids);
                Ok(Box::pin(futures::stream::once(async move { Ok(b) })))
            }
        }

        #[derive(Debug)]
        struct MapProvider(Arc<CompiledR2rmlMapping>);
        #[async_trait]
        impl R2rmlProvider for MapProvider {
            async fn has_r2rml_mapping(&self, _gs: &str) -> crate::error::Result<bool> {
                Ok(true)
            }
            async fn compiled_mapping(
                &self,
                _gs: &str,
                _t: Option<i64>,
            ) -> Result<Arc<CompiledR2rmlMapping>> {
                Ok(Arc::clone(&self.0))
            }
        }

        let make_op = || {
            let plan = FusedAggregatePlan {
                graph_iri: Arc::from("gs"),
                inner_patterns: vec![],
                filter: None,
                agg_binds: vec![],
                group_by: vec![channel, region], // W4-2 MIXED: fact key + dim key
                aggregates: vec![(cnt, AggregateFn::CountAll)],
            };
            FusedR2rmlAggregateOperator::new(plan, Box::new(EmptyOperator::new()))
        };

        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let map_provider = MapProvider(Arc::clone(&mapping));

        // CONTROL: a proper PK dim → the widened W4-2 join fold RESOLVES (fuses). This
        // proves the mapping/patterns/plan are valid, so the decline below is caused by
        // the duplicate key alone.
        let unique = DimProvider { dup: false };
        let ctx_u =
            ExecutionContext::new(&snapshot, &vars).with_r2rml_providers(&map_provider, &unique);
        let resolved_u = make_op()
            .resolve_join_at_open(&ctx_u, &pats, mapping.as_ref())
            .await
            .expect("resolve must not error");
        assert!(
            resolved_u.is_some(),
            "a unique dim join key must FUSE (control: the fixture is otherwise valid)"
        );

        // A non-PK (repeating) dim join key must DECLINE the fused join fold — the
        // widened shape reaches DimLookup::insert_new, which now refuses the fan-out.
        let dup = DimProvider { dup: true };
        let ctx_d =
            ExecutionContext::new(&snapshot, &vars).with_r2rml_providers(&map_provider, &dup);
        let resolved_d = make_op()
            .resolve_join_at_open(&ctx_d, &pats, mapping.as_ref())
            .await
            .expect("resolve must not error");
        assert!(
            resolved_d.is_none(),
            "a non-PK (duplicate) dim join key must DECLINE the fused join fold \
             (fall back to the materialize path), not silently under-count"
        );
    }

    // --- P2a: RefObjectMap (IRI) group-key admission (crt_highcard shape) ---

    /// Run the fused single-table operator over `GROUP BY ?c { ?o <http://ex/custRef>
    /// ?c } COUNT(*)` against `mapping` + per-table `batches` (a mock provider serving
    /// BOTH the parent scan that builds the FK→IRI resolver AND the fact scan). Returns
    /// `(?c IRI, COUNT)` rows sorted by IRI; PANICS if the group key is not emitted as
    /// an IRI term or the count is not a Long — pinning P2a's byte-identity to the
    /// generic path (`RdfTerm::Iri => Binding::iri`, `Acc::Count => xsd:integer Long`).
    async fn run_ref_iri_group_by(
        mapping: Arc<CompiledR2rmlMapping>,
        batches: std::collections::HashMap<String, fluree_db_tabular::ColumnBatch>,
    ) -> Vec<(String, i64)> {
        try_ref_iri_group_by(mapping, batches)
            .await
            .expect("the fused ref-IRI GROUP BY must fold, not decline")
    }

    /// [`run_ref_iri_group_by`], or `None` when the fused path declines.
    async fn try_ref_iri_group_by(
        mapping: Arc<CompiledR2rmlMapping>,
        batches: std::collections::HashMap<String, fluree_db_tabular::ColumnBatch>,
    ) -> Option<Vec<(String, i64)>> {
        use crate::r2rml::{ColumnBatchStream, R2rmlProvider, R2rmlTableProvider, ScanFilter};
        use crate::seed::EmptyOperator;
        use crate::var_registry::VarRegistry;
        use async_trait::async_trait;
        use fluree_db_core::LedgerSnapshot;

        #[derive(Debug)]
        struct P {
            m: Arc<CompiledR2rmlMapping>,
            b: std::collections::HashMap<String, fluree_db_tabular::ColumnBatch>,
        }
        #[async_trait]
        impl R2rmlProvider for P {
            async fn has_r2rml_mapping(&self, _gs: &str) -> crate::error::Result<bool> {
                Ok(true)
            }
            async fn compiled_mapping(
                &self,
                _gs: &str,
                _t: Option<i64>,
            ) -> Result<Arc<CompiledR2rmlMapping>> {
                Ok(Arc::clone(&self.m))
            }
        }
        #[async_trait]
        impl R2rmlTableProvider for P {
            async fn scan_table(
                &self,
                _gs: &str,
                table: &str,
                _p: &[String],
                _f: &[ScanFilter],
                _tk: Option<&crate::r2rml::ScanTopK>,
                _t: Option<i64>,
            ) -> Result<ColumnBatchStream> {
                let b = self
                    .b
                    .get(table)
                    .cloned()
                    .unwrap_or_else(|| panic!("no batch for table {table}"));
                Ok(Box::pin(futures::stream::once(async move { Ok(b) })))
            }
        }

        let (o, c, cnt) = (VarId(0), VarId(1), VarId(20));
        // `?o <custRef> ?c` — the object var `?c` is bound by a RefObjectMap predicate,
        // so the rewrite keeps it as ONE R2rml pattern (single-table path).
        let mut fact = R2rmlPattern::new("gs", o, Some(c));
        fact.triples_map_iri = Some("#Order".to_string());
        fact.predicate_filter = Some("http://ex/custRef".to_string());
        let plan = FusedAggregatePlan {
            graph_iri: Arc::from("gs"),
            inner_patterns: vec![Pattern::R2rml(fact)], // passes through the rewrite as-is
            filter: None,
            agg_binds: vec![],
            group_by: vec![c],
            aggregates: vec![(cnt, AggregateFn::CountAll)],
        };
        let mut op = FusedR2rmlAggregateOperator::new(plan, Box::new(EmptyOperator::new()));
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let provider = P {
            m: mapping,
            b: batches,
        };
        let ctx =
            ExecutionContext::new(&snapshot, &vars).with_r2rml_providers(&provider, &provider);
        op.open(&ctx).await.expect("open");
        if op.use_fallback {
            return None;
        }
        // Drain ALL output batches: output-bounding emits a high-cardinality rollup in
        // bounded chunks across multiple next_batch calls, so a single-call consumer
        // would see only the first chunk. (This also exercises the multi-batch drain.)
        let mut out = Vec::new();
        let mut got_batch = false;
        while let Some(batch) = op.next_batch(&ctx).await.expect("next_batch") {
            got_batch = true;
            let n = batch.column(c).map(<[Binding]>::len).unwrap_or(0);
            for row in 0..n {
                let iri = match batch.get(row, c).expect("group-key binding") {
                    Binding::Iri(s) => s.to_string(),
                    other => panic!("a RefObjectMap group key MUST be an IRI term, got {other:?}"),
                };
                let count = match batch.get(row, cnt).expect("count binding") {
                    Binding::Lit {
                        val: FlakeValue::Long(n),
                        ..
                    } => *n,
                    other => panic!("COUNT must be an xsd:integer Long, got {other:?}"),
                };
                out.push((iri, count));
            }
        }
        assert!(
            got_batch,
            "the fused ref-IRI GROUP BY must produce output, not decline"
        );
        out.sort();
        Some(out)
    }

    /// A `#Order --custRef(RefObjectMap CFK->CID)--> #Customer` mapping. The customer
    /// subject template is caller-chosen so a test can key it on a column OTHER than
    /// the join column (the keep-min case).
    fn order_customer_mapping(customer_subject_template: &str) -> Arc<CompiledR2rmlMapping> {
        use fluree_db_r2rml::mapping::PredicateMap;
        Arc::new(crate::r2rml::set_semantics::keyed_by_subjects(vec![
            TriplesMap::new("#Order", "order")
                .with_subject_template("http://ex/order/{OID}")
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/custRef"),
                    object_map: ObjectMap::RefObjectMap(RefObjectMap::new(
                        "#Customer",
                        "CFK",
                        "CID",
                    )),
                }),
            TriplesMap::new("#Customer", "customer")
                .with_subject_template(customer_subject_template),
        ]))
    }

    fn i64_col(
        name: &str,
        id: i32,
        vals: Vec<Option<i64>>,
    ) -> (fluree_db_tabular::FieldInfo, Column) {
        (
            fluree_db_tabular::FieldInfo {
                name: name.to_string(),
                field_type: fluree_db_tabular::FieldType::Int64,
                nullable: true,
                field_id: id,
            },
            Column::Int64(vals),
        )
    }

    fn str_col(
        name: &str,
        id: i32,
        vals: Vec<Option<String>>,
    ) -> (fluree_db_tabular::FieldInfo, Column) {
        (
            fluree_db_tabular::FieldInfo {
                name: name.to_string(),
                field_type: fluree_db_tabular::FieldType::String,
                nullable: true,
                field_id: id,
            },
            Column::String(vals),
        )
    }

    fn batch_of(
        cols: Vec<(fluree_db_tabular::FieldInfo, Column)>,
    ) -> fluree_db_tabular::ColumnBatch {
        let (fields, columns): (Vec<_>, Vec<_>) = cols.into_iter().unzip();
        let schema = Arc::new(fluree_db_tabular::BatchSchema::new(fields));
        fluree_db_tabular::ColumnBatch::new(schema, columns).unwrap()
    }

    #[tokio::test]
    async fn ref_iri_group_key_folds_to_parent_iris_and_drops_dangling() {
        // GROUP BY the customer IRI. Orders 1,2 → cust/10; order 3 → cust/20; order 4
        // has a DANGLING FK (99, no customer) and must drop — exactly what
        // build_parent_lookup + materialize_pom_object do on the generic path.
        let mapping = order_customer_mapping("http://ex/cust/{CID}");
        let mut batches = std::collections::HashMap::new();
        batches.insert(
            "order".to_string(),
            batch_of(vec![
                i64_col("OID", 1, vec![Some(1), Some(2), Some(3), Some(4)]),
                i64_col("CFK", 2, vec![Some(10), Some(10), Some(20), Some(99)]),
            ]),
        );
        batches.insert(
            "customer".to_string(),
            batch_of(vec![i64_col("CID", 1, vec![Some(10), Some(20)])]),
        );
        let out = run_ref_iri_group_by(mapping, batches).await;
        assert_eq!(
            out,
            vec![
                ("http://ex/cust/10".to_string(), 2),
                ("http://ex/cust/20".to_string(), 1),
            ],
            "fused ref-IRI GROUP BY must equal the generic answer (dangling FK dropped)"
        );
    }

    /// B1 (review id=3717339897): an UNGROUPED aggregate (`group_by:[]`, COUNT(*))
    /// over a RefObjectMap object var (`?o <custRef> ?c`) must DECLINE the fuse. A
    /// `group_resolver` — whose per-row parent probe drops a present-but-dangling FK —
    /// is built ONLY for a RefObjectMap GROUP BY key (inside `if let Some(..) =
    /// ref_group_key`). Without a resolver the single-table fold admits the object var
    /// on FK-non-null validity alone, so a present-but-dangling FK passes and is folded
    /// in — an over-count vs the generic inner join (which drops it). Here orders carry
    /// CFK {10,10,20,99} against customers {10,20}: pre-fix `resolve_at_open` ADMITTED
    /// (would fold COUNT=4), the generic answer is 3. Every prior P2a fixture has a
    /// GROUP BY, which is exactly why this slipped. The fix declines → the generic path
    /// answers 3 (fused == generic by construction). Declining before
    /// `count_shortcut_eligible` (reached only from `next_batch` on a RESOLVED plan)
    /// also closes the secondary manifest `record_count` over-count for this shape.
    #[tokio::test]
    async fn ungrouped_ref_object_var_declines_dangling_fk_over_count() {
        use crate::seed::EmptyOperator;
        use crate::var_registry::VarRegistry;
        use fluree_db_core::LedgerSnapshot;
        let (o, c, cnt) = (VarId(0), VarId(1), VarId(20));
        // `?o <custRef> ?c` — the SAME single-table representation the grouped P2a
        // fixtures use (predicate_filter + object_var bound by a RefObjectMap), only
        // UNGROUPED.
        let mut fact = R2rmlPattern::new("gs", o, Some(c));
        fact.triples_map_iri = Some("#Order".to_string());
        fact.predicate_filter = Some("http://ex/custRef".to_string());
        let plan = FusedAggregatePlan {
            graph_iri: Arc::from("gs"),
            inner_patterns: vec![Pattern::R2rml(fact)],
            filter: None,
            agg_binds: vec![],
            group_by: vec![], // UNGROUPED — no ref_group_key, so no dangling-FK resolver
            aggregates: vec![(cnt, AggregateFn::CountAll)],
        };
        let op = FusedR2rmlAggregateOperator::new(plan, Box::new(EmptyOperator::new()));
        let mapping = order_customer_mapping("http://ex/cust/{CID}");
        let mut batches = std::collections::HashMap::new();
        batches.insert(
            "order".to_string(),
            vec![batch_of(vec![
                i64_col("OID", 1, vec![Some(1), Some(2), Some(3), Some(4)]),
                i64_col("CFK", 2, vec![Some(10), Some(10), Some(20), Some(99)]),
            ])],
        );
        batches.insert(
            "customer".to_string(),
            vec![batch_of(vec![i64_col("CID", 1, vec![Some(10), Some(20)])])],
        );
        let provider = CrtProvider { mapping, batches };
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let ctx =
            ExecutionContext::new(&snapshot, &vars).with_r2rml_providers(&provider, &provider);
        let resolved = op
            .resolve_at_open(&ctx)
            .await
            .expect("resolve must not error");
        assert!(
            resolved.is_none(),
            "an ungrouped aggregate over a RefObjectMap object var must DECLINE (no \
             resolver drops the present-but-dangling FK); pre-fix it admitted and \
             over-counted 4 vs the generic 3"
        );
    }

    /// A fold's row-validity columns hold the subject template's columns,
    /// read from the template itself: a map whose `template_columns` were never
    /// filled (any construction but the loader's, a field set directly) still
    /// drops a row whose key column is NULL, which mints no subject.
    #[tokio::test]
    async fn validity_columns_come_from_the_subject_template() {
        use crate::seed::EmptyOperator;
        use crate::var_registry::VarRegistry;
        use fluree_db_core::LedgerSnapshot;
        use fluree_db_r2rml::mapping::{ObjectMap, PredicateMap, PredicateObjectMap};
        let (s_var, v_var, cnt) = (VarId(0), VarId(1), VarId(20));
        let mut tm = TriplesMap::new("#T", "t").with_predicate_object(PredicateObjectMap {
            predicate_map: PredicateMap::constant("http://ex/v"),
            object_map: ObjectMap::column("V"),
        });
        tm.subject_map.template = Some("http://ex/t/{ID}".to_string());
        assert!(tm.subject_map.template_columns.is_empty());
        let mapping = Arc::new(CompiledR2rmlMapping::new(vec![tm]));
        let mut fact = R2rmlPattern::new("gs", s_var, Some(v_var));
        fact.triples_map_iri = Some("#T".to_string());
        fact.predicate_filter = Some("http://ex/v".to_string());
        let plan = FusedAggregatePlan {
            graph_iri: Arc::from("gs"),
            inner_patterns: vec![Pattern::R2rml(fact)],
            filter: None,
            agg_binds: vec![],
            group_by: vec![],
            aggregates: vec![(cnt, AggregateFn::CountAll)],
        };
        let op = FusedR2rmlAggregateOperator::new(plan, Box::new(EmptyOperator::new()));
        let mut batches = std::collections::HashMap::new();
        batches.insert(
            "t".to_string(),
            vec![batch_of(vec![
                i64_col("ID", 1, vec![Some(1), None]),
                i64_col("V", 2, vec![Some(5), Some(6)]),
            ])],
        );
        let provider = CrtProvider { mapping, batches };
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let ctx =
            ExecutionContext::new(&snapshot, &vars).with_r2rml_providers(&provider, &provider);
        let resolved = op
            .resolve_at_open(&ctx)
            .await
            .expect("resolve")
            .expect("a COUNT over one column fuses");
        assert!(
            resolved.validity_cols.iter().any(|c| c == "ID"),
            "the subject's key column must be a validity column: {:?}",
            resolved.validity_cols
        );
    }

    /// In a dataset the fold's two admission rules read a member's policy as
    /// the scan's gate does, through [`crate::dataset::MemberPolicy`]: a member
    /// read unfiltered folds whatever else the dataset holds, and a governed
    /// one never does, including where the dataset is that one source, which
    /// the single-source rule admits and only the gate declines. A source the
    /// dataset does not name is left to the graph operator. Asked of
    /// `resolve_at_open`, because `open` also declines whenever any graph of
    /// the dataset is filtered, which would hide either rule failing.
    #[tokio::test]
    async fn a_dataset_member_folds_only_where_the_scans_gate_reads_it_unfiltered() {
        use crate::dataset::{DataSet, GraphRef, MemberPolicy};
        use crate::policy::QueryPolicyEnforcer;
        use crate::r2rml::policy::R2rmlPolicyGate;
        use crate::seed::EmptyOperator;
        use crate::var_registry::VarRegistry;
        use fluree_db_core::{LedgerSnapshot, NoOverlay};
        use fluree_db_policy::{PolicyContext, PolicySet, PolicyWrapper};
        use fluree_db_r2rml::mapping::{ObjectMap, PredicateMap, PredicateObjectMap};
        use MemberPolicy::{Inherit, Own, Unrestricted};

        const GS: &str = "gs:main";
        let (s_var, v_var, cnt) = (VarId(0), VarId(1), VarId(20));
        let mapping = Arc::new(CompiledR2rmlMapping::new(vec![TriplesMap::new("#T", "t")
            .with_subject_template("http://ex/t/{ID}")
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant("http://ex/v"),
                object_map: ObjectMap::column("V"),
            })]));
        let mut fact = R2rmlPattern::new(GS, s_var, Some(v_var));
        fact.triples_map_iri = Some("#T".to_string());
        fact.predicate_filter = Some("http://ex/v".to_string());
        let plan = FusedAggregatePlan {
            graph_iri: Arc::from(GS),
            inner_patterns: vec![Pattern::R2rml(fact)],
            filter: None,
            agg_binds: vec![],
            group_by: vec![],
            aggregates: vec![(cnt, AggregateFn::CountAll)],
        };
        let op = FusedR2rmlAggregateOperator::new(plan, Box::new(EmptyOperator::new()));
        let provider = CrtProvider {
            mapping: Arc::clone(&mapping),
            batches: std::collections::HashMap::new(),
        };
        let enforcer = |root: bool| {
            Arc::new(QueryPolicyEnforcer::new(Arc::new(PolicyContext::new(
                PolicyWrapper::new(
                    PolicySet::default(),
                    PolicySet::default(),
                    root,
                    false,
                    std::collections::HashMap::new(),
                ),
                None,
            ))))
        };
        let (own, query, root) = (enforcer(false), enforcer(false), enforcer(true));
        let ledger = LedgerSnapshot::genesis("test:main");
        let source = LedgerSnapshot::genesis(GS);
        let vars = VarRegistry::new();
        let member = |policy: &MemberPolicy| {
            GraphRef::new(&source, 0, &NoOverlay, 0, GS).with_member_policy(policy.clone())
        };

        // The source's policy as a member, whether the query has a policy of
        // its own, and whether that governs the source.
        let cases = [
            (Unrestricted, false, false),
            (Unrestricted, true, false),
            (Inherit, false, false),
            (Inherit, true, true),
            (Own(Arc::clone(&root)), false, false),
            (Own(Arc::clone(&own)), false, true),
            (Own(Arc::clone(&own)), true, true),
        ];
        for (policy, query_has_policy, governed) in &cases {
            let alone = DataSet::new().with_named_graph(GS, member(policy));
            let beside_a_ledger = DataSet::new()
                .with_default_graph(GraphRef::new(&ledger, 0, &NoOverlay, 0, "test:main"))
                .with_named_graph(GS, member(policy));
            for (holds, dataset) in [("alone", &alone), ("beside a ledger", &beside_a_ledger)] {
                let label = format!("{policy:?}, query policy {query_has_policy}, {holds}");
                let mut ctx = ExecutionContext::new(&ledger, &vars)
                    .with_r2rml_providers(&provider, &provider)
                    .with_dataset(dataset);
                if *query_has_policy {
                    ctx = ctx.with_policy_enforcer(Arc::clone(&query));
                    ctx.set_policy_source(Some(Arc::from("test:main")));
                }
                let gate =
                    R2rmlPolicyGate::build(&ctx.with_active_graph(Arc::from(GS)), &mapping, GS)
                        .await
                        .expect("gate");
                assert_eq!(gate.is_some(), *governed, "the scan's gate: {label}");
                assert_eq!(
                    op.dataset_is_single_source(&ctx),
                    holds == "alone" || !governed,
                    "admitted as the one source, or as a member read unfiltered: {label}"
                );
                let fold = op.resolve_at_open(&ctx).await.expect("resolve");
                assert_eq!(fold.is_some(), !governed, "the fold: {label}");
            }
        }

        let elsewhere = DataSet::new().with_default_graph(GraphRef::new(
            &ledger,
            0,
            &NoOverlay,
            0,
            "test:main",
        ));
        let ctx = ExecutionContext::new(&ledger, &vars)
            .with_r2rml_providers(&provider, &provider)
            .with_dataset(&elsewhere);
        assert!(
            op.resolve_at_open(&ctx).await.expect("resolve").is_none(),
            "a source the dataset does not name"
        );
    }

    #[tokio::test]
    async fn ref_iri_group_key_declines_a_key_minting_two_subjects() {
        // #1583: the customer subject is keyed on SID (not the join column CID), so
        // join key 10 can mint two subjects. Then the generic path joins the order to
        // both, putting it in two groups, which the single-valued resolver cannot fold:
        // the fused path declines, in either row order. A key whose rows all mint ONE
        // subject (a history table's versions) still folds, one edge per order.
        let mapping = order_customer_mapping("http://ex/cust/{SID}");
        let batches = |sids: [&str; 2]| {
            let mut batches = std::collections::HashMap::new();
            batches.insert(
                "order".to_string(),
                batch_of(vec![
                    i64_col("OID", 1, vec![Some(1)]),
                    i64_col("CFK", 2, vec![Some(10)]),
                ]),
            );
            batches.insert(
                "customer".to_string(),
                batch_of(vec![
                    i64_col("CID", 1, vec![Some(10), Some(10)]),
                    str_col("SID", 2, sids.iter().map(|s| Some(s.to_string())).collect()),
                ]),
            );
            batches
        };
        for sids in [["b", "a"], ["a", "b"]] {
            assert!(
                try_ref_iri_group_by(Arc::clone(&mapping), batches(sids))
                    .await
                    .is_none(),
                "a key minting two subjects must decline ({sids:?})"
            );
        }
        assert_eq!(
            run_ref_iri_group_by(mapping, batches(["a", "a"])).await,
            vec![("http://ex/cust/a".to_string(), 1)],
            "a key minting one subject twice folds to one edge"
        );
    }

    #[tokio::test]
    async fn ref_iri_group_key_high_cardinality() {
        // ~100k distinct customer IRIs exercise the dense-id dict at scale (the
        // crt_highcard shape): one order per customer → 100k groups, each count 1.
        const N: i64 = 100_000;
        let mapping = order_customer_mapping("http://ex/cust/{CID}");
        let mut batches = std::collections::HashMap::new();
        batches.insert(
            "order".to_string(),
            batch_of(vec![
                i64_col("OID", 1, (0..N).map(Some).collect()),
                i64_col("CFK", 2, (0..N).map(Some).collect()),
            ]),
        );
        batches.insert(
            "customer".to_string(),
            batch_of(vec![i64_col("CID", 1, (0..N).map(Some).collect())]),
        );
        let out = run_ref_iri_group_by(mapping, batches).await;
        assert_eq!(out.len(), N as usize, "one group per distinct customer IRI");
        assert!(
            out.iter().all(|(_, count)| *count == 1),
            "each single-order customer counts exactly 1"
        );
        assert_eq!(out[0].0, "http://ex/cust/0");
    }

    // --- S2: MULTIPLE RefObjectMap (IRI) group keys (single-table, ≥2 ref keys) ---

    /// A `#Event --customerRef--> #Customer` + `--productRef--> #Product` mapping with a
    /// scalar `AMT` measure. `GROUP BY ?c ?p (SUM(?amt))` where BOTH `?c` and `?p` are
    /// referenced parent IRIs — S2's two-ref-group-key shape. Subject templates are
    /// caller-chosen so a test can key a dim on a column OTHER than its join column (the
    /// keep-min case on the 2nd ref key).
    fn event_cust_prod_mapping(
        cust_tmpl: &str,
        prod_tmpl: &str,
        amt_dt: &str,
    ) -> Arc<CompiledR2rmlMapping> {
        use fluree_db_r2rml::mapping::PredicateMap;
        Arc::new(crate::r2rml::set_semantics::keyed_by_subjects(vec![
            TriplesMap::new("#Event", "event")
                .with_subject_template("http://ex/event/{EID}")
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/customerRef"),
                    object_map: ObjectMap::RefObjectMap(RefObjectMap::new(
                        "#Customer",
                        "CFK",
                        "CID",
                    )),
                })
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/productRef"),
                    object_map: ObjectMap::RefObjectMap(RefObjectMap::new(
                        "#Product", "PFK", "PID",
                    )),
                })
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/amount"),
                    object_map: ObjectMap::column_typed("AMT", amt_dt),
                })
                // S2-interleave: a scalar FACT-column group key (plain xsd:string),
                // grouped alongside the two ref-IRI keys. Ignored by the two-ref tests.
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/device"),
                    object_map: ObjectMap::column("DEVICE"),
                }),
            TriplesMap::new("#Customer", "customer").with_subject_template(cust_tmpl),
            TriplesMap::new("#Product", "product").with_subject_template(prod_tmpl),
        ]))
    }

    /// Build the S2 fact pattern: `?e customerRef ?c ; productRef ?p ; amount ?amt`, both
    /// ref objects group keys (star_bindings), one scalar measure. GROUP BY (?c, ?p),
    /// SUM(?amt).
    fn s2_two_ref_plan() -> FusedAggregatePlan {
        use crate::ir::grouping::InputSemantics;
        let (e, c, p, amt, sum) = (VarId(0), VarId(1), VarId(2), VarId(3), VarId(20));
        let mut fact = R2rmlPattern::new("gs", e, None);
        fact.triples_map_iri = Some("#Event".to_string());
        fact.star_bindings = vec![
            ("http://ex/customerRef".into(), c),
            ("http://ex/productRef".into(), p),
            ("http://ex/amount".into(), amt),
        ];
        FusedAggregatePlan {
            graph_iri: Arc::from("gs"),
            inner_patterns: vec![Pattern::R2rml(fact)],
            filter: None,
            agg_binds: vec![],
            group_by: vec![c, p],
            aggregates: vec![(sum, AggregateFn::Sum(amt, InputSemantics::List))],
        }
    }

    /// Run the S2 two-ref-key fold, returning `(customer IRI, product IRI, SUM binding)`
    /// sorted by (customer, product). PANICS if a key is not an IRI term or the shape
    /// declines. Sets `multifact_gen = true` on the operator (the ≥2-ref gate reads the
    /// field, not process env), so no lock is needed across `open`.
    async fn run_s2_two_ref(
        mapping: Arc<CompiledR2rmlMapping>,
        batches: std::collections::HashMap<String, fluree_db_tabular::ColumnBatch>,
    ) -> Vec<(String, String, Binding)> {
        try_s2_two_ref(mapping, batches)
            .await
            .expect("the two-ref-key fold must not decline")
    }

    /// [`run_s2_two_ref`], or `None` when the fused path declines.
    async fn try_s2_two_ref(
        mapping: Arc<CompiledR2rmlMapping>,
        batches: std::collections::HashMap<String, fluree_db_tabular::ColumnBatch>,
    ) -> Option<Vec<(String, String, Binding)>> {
        use crate::r2rml::{ColumnBatchStream, R2rmlProvider, R2rmlTableProvider, ScanFilter};
        use crate::seed::EmptyOperator;
        use crate::var_registry::VarRegistry;
        use async_trait::async_trait;
        use fluree_db_core::LedgerSnapshot;

        #[derive(Debug)]
        struct P {
            m: Arc<CompiledR2rmlMapping>,
            b: std::collections::HashMap<String, fluree_db_tabular::ColumnBatch>,
        }
        #[async_trait]
        impl R2rmlProvider for P {
            async fn has_r2rml_mapping(&self, _gs: &str) -> crate::error::Result<bool> {
                Ok(true)
            }
            async fn compiled_mapping(
                &self,
                _gs: &str,
                _t: Option<i64>,
            ) -> Result<Arc<CompiledR2rmlMapping>> {
                Ok(Arc::clone(&self.m))
            }
        }
        #[async_trait]
        impl R2rmlTableProvider for P {
            async fn scan_table(
                &self,
                _gs: &str,
                table: &str,
                _p: &[String],
                _f: &[ScanFilter],
                _tk: Option<&crate::r2rml::ScanTopK>,
                _t: Option<i64>,
            ) -> Result<ColumnBatchStream> {
                let b = self
                    .b
                    .get(table)
                    .cloned()
                    .unwrap_or_else(|| panic!("no batch for table {table}"));
                Ok(Box::pin(futures::stream::once(async move { Ok(b) })))
            }
        }

        let (c, p, sum) = (VarId(1), VarId(2), VarId(20));
        let mut op =
            FusedR2rmlAggregateOperator::new(s2_two_ref_plan(), Box::new(EmptyOperator::new()));
        op.multifact_gen = true; // the ≥2-ref widening must admit
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let provider = P {
            m: mapping,
            b: batches,
        };
        let ctx =
            ExecutionContext::new(&snapshot, &vars).with_r2rml_providers(&provider, &provider);
        op.open(&ctx).await.expect("open");
        if op.use_fallback {
            return None;
        }
        let mut out = Vec::new();
        while let Some(batch) = op.next_batch(&ctx).await.expect("next_batch") {
            let n = batch.column(c).map(<[Binding]>::len).unwrap_or(0);
            for row in 0..n {
                let ci = match batch.get(row, c).expect("customer key") {
                    Binding::Iri(s) => s.to_string(),
                    other => panic!("customer group key must be an IRI, got {other:?}"),
                };
                let pi = match batch.get(row, p).expect("product key") {
                    Binding::Iri(s) => s.to_string(),
                    other => panic!("product group key must be an IRI, got {other:?}"),
                };
                out.push((ci, pi, batch.get(row, sum).expect("sum binding").clone()));
            }
        }
        out.sort_by_key(|(c, p, _)| (c.clone(), p.clone()));
        Some(out)
    }

    /// (S2-a) VALUE-IDENTITY: SUM(amount) grouped by TWO ref-IRI keys equals the generic
    /// two-inner-join answer, byte-identical. Two resolvers, one per FK; a dangling FK on
    /// EITHER key drops the row (E5 dangling customer, E6 dangling product).
    #[tokio::test]
    async fn s2_two_ref_iri_value_identity_integer() {
        let mapping = event_cust_prod_mapping(
            "http://ex/cust/{CID}",
            "http://ex/prod/{PID}",
            fluree_vocab::xsd::INTEGER,
        );
        let mut batches = std::collections::HashMap::new();
        batches.insert(
            "event".to_string(),
            batch_of(vec![
                i64_col(
                    "EID",
                    1,
                    vec![Some(1), Some(2), Some(3), Some(4), Some(5), Some(6)],
                ),
                i64_col(
                    "CFK",
                    2,
                    vec![Some(10), Some(10), Some(10), Some(20), Some(99), Some(10)],
                ),
                i64_col(
                    "PFK",
                    3,
                    vec![
                        Some(100),
                        Some(100),
                        Some(200),
                        Some(100),
                        Some(100),
                        Some(999),
                    ],
                ),
                i64_col(
                    "AMT",
                    4,
                    vec![Some(5), Some(7), Some(3), Some(4), Some(9), Some(11)],
                ),
            ]),
        );
        batches.insert(
            "customer".to_string(),
            batch_of(vec![i64_col("CID", 1, vec![Some(10), Some(20)])]),
        );
        batches.insert(
            "product".to_string(),
            batch_of(vec![i64_col("PID", 1, vec![Some(100), Some(200)])]),
        );
        let out = run_s2_two_ref(mapping, batches).await;
        assert_eq!(
            out,
            vec![
                ("http://ex/cust/10".into(), "http://ex/prod/100".into(), long_sum(12)),
                ("http://ex/cust/10".into(), "http://ex/prod/200".into(), long_sum(3)),
                ("http://ex/cust/20".into(), "http://ex/prod/100".into(), long_sum(4)),
            ],
            "two-ref-key SUM must equal the generic two-inner-join answer (both dangling FKs dropped)"
        );
    }

    /// (S2-a′) VALUE-IDENTITY, exact i128 path with two ref keys: a decimal measure folds
    /// through `Acc::Exact` while the composite (customer, product) IRI key is resolved
    /// via two FK→IRI maps. Amounts 5.25, 7.25, 3.50, 4.00.
    #[tokio::test]
    async fn s2_two_ref_iri_value_identity_decimal() {
        let mapping = event_cust_prod_mapping(
            "http://ex/cust/{CID}",
            "http://ex/prod/{PID}",
            fluree_vocab::xsd::DECIMAL,
        );
        let mut batches = std::collections::HashMap::new();
        batches.insert(
            "event".to_string(),
            batch_of(vec![
                i64_col("EID", 1, vec![Some(1), Some(2), Some(3), Some(4)]),
                i64_col("CFK", 2, vec![Some(10), Some(10), Some(10), Some(20)]),
                i64_col("PFK", 3, vec![Some(100), Some(100), Some(200), Some(100)]),
                (
                    field(
                        "AMT",
                        4,
                        FieldType::Decimal {
                            precision: 12,
                            scale: 2,
                        },
                    ),
                    Column::Decimal {
                        values: vec![Some(525), Some(725), Some(350), Some(400)],
                        precision: 12,
                        scale: 2,
                    },
                ),
            ]),
        );
        batches.insert(
            "customer".to_string(),
            batch_of(vec![i64_col("CID", 1, vec![Some(10), Some(20)])]),
        );
        batches.insert(
            "product".to_string(),
            batch_of(vec![i64_col("PID", 1, vec![Some(100), Some(200)])]),
        );
        let dec = |unscaled: i128| {
            Acc::Exact {
                sum: unscaled,
                scale: 2,
                decimal: true,
                count: 1,
                is_avg: false,
            }
            .finalize()
        };
        let out = run_s2_two_ref(mapping, batches).await;
        assert_eq!(
            out,
            vec![
                ("http://ex/cust/10".into(), "http://ex/prod/100".into(), dec(1250)), // 12.50
                ("http://ex/cust/10".into(), "http://ex/prod/200".into(), dec(350)),  // 3.50
                ("http://ex/cust/20".into(), "http://ex/prod/100".into(), dec(400)),  // 4.00
            ],
            "two-ref-key decimal SUM must be byte-identical to the exact i128 → BigDecimal finalize"
        );
    }

    /// (S2-b) The SECOND ref key (product) declines like the first: a product join key
    /// PID=100 minting two subjects (prod/b, prod/a) puts the event in two groups on
    /// the generic path (#1583), so the fused resolver declines; PID=100 minting one
    /// subject twice folds.
    #[tokio::test]
    async fn s2_two_ref_iri_declines_a_second_ref_key_minting_two_subjects() {
        let mapping = event_cust_prod_mapping(
            "http://ex/cust/{CID}",
            "http://ex/prod/{PSID}",
            fluree_vocab::xsd::INTEGER,
        );
        let batches = |psids: [&str; 2]| {
            let mut batches = std::collections::HashMap::new();
            batches.insert(
                "event".to_string(),
                batch_of(vec![
                    i64_col("EID", 1, vec![Some(1)]),
                    i64_col("CFK", 2, vec![Some(10)]),
                    i64_col("PFK", 3, vec![Some(100)]),
                    i64_col("AMT", 4, vec![Some(50)]),
                ]),
            );
            batches.insert(
                "customer".to_string(),
                batch_of(vec![i64_col("CID", 1, vec![Some(10)])]),
            );
            batches.insert(
                "product".to_string(),
                batch_of(vec![
                    str_col(
                        "PSID",
                        1,
                        psids.iter().map(|s| Some(s.to_string())).collect(),
                    ),
                    i64_col("PID", 2, vec![Some(100), Some(100)]),
                ]),
            );
            batches
        };
        assert!(
            try_s2_two_ref(Arc::clone(&mapping), batches(["b", "a"]))
                .await
                .is_none(),
            "a 2nd ref key minting two subjects must decline"
        );
        assert_eq!(
            run_s2_two_ref(mapping, batches(["a", "a"])).await,
            vec![(
                "http://ex/cust/10".into(),
                "http://ex/prod/a".into(),
                long_sum(50)
            )],
            "a 2nd ref key minting one subject twice folds"
        );
    }

    /// (S2-switch) The GEN switch OFF (`multifact_gen = false`) gates ONLY the widening: a
    /// two-ref-key single-table fold DECLINES (`resolve_at_open` → None → generic path),
    /// while a ONE-ref-key fold (P2a) STILL fuses — so OFF is byte-identical to P2a.
    /// id=3717398054: the switch is an operator FIELD the test sets directly, never process
    /// env — so no `GEN_ENV_LOCK` and no lock held across the `.await`.
    #[tokio::test]
    async fn s2_gen_switch_gates_only_the_widening() {
        use crate::r2rml::{ColumnBatchStream, R2rmlProvider, R2rmlTableProvider, ScanFilter};
        use crate::seed::EmptyOperator;
        use crate::var_registry::VarRegistry;
        use async_trait::async_trait;
        use fluree_db_core::LedgerSnapshot;

        #[derive(Debug)]
        struct P {
            m: Arc<CompiledR2rmlMapping>,
            b: std::collections::HashMap<String, fluree_db_tabular::ColumnBatch>,
        }
        #[async_trait]
        impl R2rmlProvider for P {
            async fn has_r2rml_mapping(&self, _gs: &str) -> crate::error::Result<bool> {
                Ok(true)
            }
            async fn compiled_mapping(
                &self,
                _gs: &str,
                _t: Option<i64>,
            ) -> Result<Arc<CompiledR2rmlMapping>> {
                Ok(Arc::clone(&self.m))
            }
        }
        #[async_trait]
        impl R2rmlTableProvider for P {
            async fn scan_table(
                &self,
                _gs: &str,
                table: &str,
                _p: &[String],
                _f: &[ScanFilter],
                _tk: Option<&crate::r2rml::ScanTopK>,
                _t: Option<i64>,
            ) -> Result<ColumnBatchStream> {
                let b = self
                    .b
                    .get(table)
                    .cloned()
                    .unwrap_or_else(|| panic!("no batch for table {table}"));
                Ok(Box::pin(futures::stream::once(async move { Ok(b) })))
            }
        }

        // Minimal valid batches so a fused plan resolves (empty dims are fine — we only
        // check Some/None from resolve_at_open, not the fold output).
        let mut b = std::collections::HashMap::new();
        b.insert(
            "event".to_string(),
            batch_of(vec![
                i64_col("EID", 1, vec![]),
                i64_col("CFK", 2, vec![]),
                i64_col("PFK", 3, vec![]),
                i64_col("AMT", 4, vec![]),
            ]),
        );
        b.insert(
            "customer".to_string(),
            batch_of(vec![i64_col("CID", 1, vec![])]),
        );
        b.insert(
            "product".to_string(),
            batch_of(vec![i64_col("PID", 1, vec![])]),
        );
        let mapping = event_cust_prod_mapping(
            "http://ex/cust/{CID}",
            "http://ex/prod/{PID}",
            fluree_vocab::xsd::INTEGER,
        );
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let provider = P {
            m: Arc::clone(&mapping),
            b,
        };
        let ctx =
            ExecutionContext::new(&snapshot, &vars).with_r2rml_providers(&provider, &provider);

        // One-ref-key plan (P2a): a TRUE single ref binding (customerRef -> ?c), grouped
        // by ?c. s2_two_ref_plan also binds productRef -> ?p; leaving that un-grouped ref
        // in place would (correctly, post-B1 / id=3717339897) DECLINE — a ref binding that
        // is not a GROUP BY key gets no resolver, so its dangling FKs can't be dropped and
        // fusing it would over-count. That decline is exactly what `two_off` asserts below;
        // the single-ref fuse must therefore use a plan without the second, un-grouped ref.
        let one_ref_op = || {
            let mut op = s2_two_ref_plan();
            if let Pattern::R2rml(fact) = &mut op.inner_patterns[0] {
                fact.star_bindings
                    .retain(|(pred, _)| pred.as_str() != "http://ex/productRef");
            }
            op.group_by = vec![VarId(1)];
            FusedR2rmlAggregateOperator::new(op, Box::new(EmptyOperator::new()))
        };
        let two_ref_op =
            || FusedR2rmlAggregateOperator::new(s2_two_ref_plan(), Box::new(EmptyOperator::new()));

        // id=3717398054: flip the GEN switch by SETTING THE FIELD, never process env.
        // OFF: two-ref declines, one-ref still fuses.
        let mut two_off = two_ref_op();
        two_off.multifact_gen = false;
        assert!(
            two_off
                .resolve_at_open(&ctx)
                .await
                .expect("resolve")
                .is_none(),
            "GEN off must DECLINE the ≥2 ref-key fold"
        );
        let mut one_off = one_ref_op();
        one_off.multifact_gen = false;
        assert!(
            one_off
                .resolve_at_open(&ctx)
                .await
                .expect("resolve")
                .is_some(),
            "GEN off must STILL fuse a single ref-key fold (byte-identical to P2a)"
        );
        // ON: two-ref fuses.
        let mut two_on = two_ref_op();
        two_on.multifact_gen = true;
        assert!(
            two_on
                .resolve_at_open(&ctx)
                .await
                .expect("resolve")
                .is_some(),
            "GEN on must FUSE the ≥2 ref-key fold"
        );
    }

    /// (S2-interleave) A FACT-column group key interleaved with the two ref-IRI keys:
    /// GROUP BY (device[Fact], customer[ref], product[ref]) SUM(amount). Pins the
    /// positional lockstep between `group_key_plan` positions and their sources — the
    /// Fact position reads the fact batch inline, each `Dim { resolver, slot }` position
    /// reads its OWN resolver probe. Two events sharing (customer, product) but differing
    /// in device must land in DIFFERENT groups, proving the fact-column position is part
    /// of the composite key and is not confused with a resolver slot.
    #[tokio::test]
    async fn s2_fact_col_interleaved_with_two_ref_keys() {
        use crate::ir::grouping::InputSemantics;
        use crate::var_registry::VarRegistry;
        use fluree_db_core::LedgerSnapshot;
        let (e, c, p, amt, dev, sum) =
            (VarId(0), VarId(1), VarId(2), VarId(3), VarId(4), VarId(20));
        let mut fact = R2rmlPattern::new("gs", e, None);
        fact.triples_map_iri = Some("#Event".to_string());
        fact.star_bindings = vec![
            ("http://ex/customerRef".into(), c),
            ("http://ex/productRef".into(), p),
            ("http://ex/amount".into(), amt),
            ("http://ex/device".into(), dev),
        ];
        let plan = FusedAggregatePlan {
            graph_iri: Arc::from("gs"),
            inner_patterns: vec![Pattern::R2rml(fact)],
            filter: None,
            agg_binds: vec![],
            group_by: vec![dev, c, p], // fact-column key FIRST, then the two ref keys
            aggregates: vec![(sum, AggregateFn::Sum(amt, InputSemantics::List))],
        };
        let mapping = event_cust_prod_mapping(
            "http://ex/cust/{CID}",
            "http://ex/prod/{PID}",
            fluree_vocab::xsd::INTEGER,
        );
        let mut batches = std::collections::HashMap::new();
        // Same (c=10,p=100) on E1/E2 (mobile) vs E3 (desktop) → device splits the group.
        batches.insert(
            "event".to_string(),
            vec![mk_batch(vec![
                icol("EID", 1, vec![Some(1), Some(2), Some(3), Some(4)]),
                icol("CFK", 2, vec![Some(10), Some(10), Some(10), Some(20)]),
                icol("PFK", 3, vec![Some(100), Some(100), Some(100), Some(100)]),
                icol("AMT", 4, vec![Some(5), Some(7), Some(3), Some(4)]),
                scol("DEVICE", 5, vec!["mobile", "mobile", "desktop", "mobile"]),
            ])],
        );
        batches.insert(
            "customer".to_string(),
            vec![mk_batch(vec![icol("CID", 1, vec![Some(10), Some(20)])])],
        );
        batches.insert(
            "product".to_string(),
            vec![mk_batch(vec![icol("PID", 1, vec![Some(100)])])],
        );
        let provider = CrtProvider {
            mapping: Arc::clone(&mapping),
            batches,
        };
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let ctx =
            ExecutionContext::new(&snapshot, &vars).with_r2rml_providers(&provider, &provider);
        let mut op =
            FusedR2rmlAggregateOperator::new(plan, Box::new(crate::seed::EmptyOperator::new()));
        op.multifact_gen = true; // the two-ref-key widening must admit
        op.open(&ctx).await.expect("open");
        let mut out = Vec::new();
        while let Some(batch) = op.next_batch(&ctx).await.expect("next_batch") {
            let n = batch.column(dev).map(<[Binding]>::len).unwrap_or(0);
            for row in 0..n {
                let d = match batch.get(row, dev).expect("device key") {
                    Binding::Lit {
                        val: FlakeValue::String(s),
                        ..
                    } => s.clone(),
                    other => panic!("device key must be an xsd:string literal, got {other:?}"),
                };
                let ci = match batch.get(row, c).expect("customer key") {
                    Binding::Iri(s) => s.to_string(),
                    other => panic!("customer key must be an IRI, got {other:?}"),
                };
                let pi = match batch.get(row, p).expect("product key") {
                    Binding::Iri(s) => s.to_string(),
                    other => panic!("product key must be an IRI, got {other:?}"),
                };
                out.push((d, ci, pi, batch.get(row, sum).expect("sum binding").clone()));
            }
        }
        out.sort_by_key(|(d, c, p, _)| (d.clone(), c.clone(), p.clone()));
        assert_eq!(
            out,
            vec![
                (
                    "desktop".to_string(),
                    "http://ex/cust/10".to_string(),
                    "http://ex/prod/100".to_string(),
                    long_sum(3)
                ),
                (
                    "mobile".to_string(),
                    "http://ex/cust/10".to_string(),
                    "http://ex/prod/100".to_string(),
                    long_sum(12)
                ),
                (
                    "mobile".to_string(),
                    "http://ex/cust/20".to_string(),
                    "http://ex/prod/100".to_string(),
                    long_sum(4)
                ),
            ],
            "the fact-column key must interleave positionally with the two ref-IRI keys \
             (same customer+product but different device => different groups)"
        );
    }

    #[test]
    fn declines_with_group_by() {
        // Slice 1 is implicit aggregation only.
        let (s, o, c) = (VarId(0), VarId(1), VarId(2));
        let q = count_query(vec![s], vec![graph_triple(s, o)], c, o);
        assert!(detect_fused_r2rml_aggregate(&q).is_none());
    }

    #[test]
    fn declines_non_graph_pattern() {
        // A bare triple (native ledger scan) is not the fused shape.
        let (s, o, c) = (VarId(0), VarId(1), VarId(2));
        let triple = Pattern::Triple(TriplePattern::new(
            Ref::Var(s),
            Ref::Sid(Sid::new(100, "p")),
            Term::Var(o),
        ));
        let q = count_query(vec![], vec![triple], c, o);
        assert!(detect_fused_r2rml_aggregate(&q).is_none());
    }

    #[test]
    fn allows_limit() {
        // LIMIT is applied by wrapping the fused operator, so detection still
        // fires.
        let (s, o, c) = (VarId(0), VarId(1), VarId(2));
        let mut q = count_query(vec![], vec![graph_triple(s, o)], c, o);
        q.limit = Some(1);
        assert!(detect_fused_r2rml_aggregate(&q).is_some());
    }

    #[test]
    fn detects_group_by_shape() {
        // GROUP BY ?g over a graph block with a COUNT aggregate.
        let (s, o, g, c) = (VarId(0), VarId(1), VarId(2), VarId(3));
        let agg = AggregateSpec {
            function: AggregateFn::Count(o),
            output_var: c,
        };
        let q = Query {
            context: ParsedContext::default(),
            orig_context: None,
            output: QueryOutput::select_all(vec![g, c]),
            patterns: vec![graph_triple(s, o)],
            reasoning: ReasoningConfig::default(),
            grouping: Grouping::assemble(vec![g], vec![agg], vec![], None).expect("valid grouping"),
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
        assert!(detect_fused_r2rml_aggregate(&q).is_some());
    }

    // PR-6: HAVING is admitted (applied by a wrapping HavingOperator) when its
    // lifted aggregate is already in the SELECT projection.
    #[test]
    fn admits_having_referencing_projected_aggregate() {
        let (s, o, g, c) = (VarId(0), VarId(1), VarId(2), VarId(3));
        let agg = AggregateSpec {
            function: AggregateFn::Count(o),
            output_var: c,
        };
        let q = Query {
            context: ParsedContext::default(),
            orig_context: None,
            output: QueryOutput::select_all(vec![g, c]),
            patterns: vec![graph_triple(s, o)],
            reasoning: ReasoningConfig::default(),
            // HAVING references the projected aggregate ?c (no synthetic extra) →
            // outs == projected → fused.
            grouping: Grouping::assemble(vec![g], vec![agg], vec![], Some(Expression::Var(c)))
                .expect("valid grouping"),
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
        assert!(detect_fused_r2rml_aggregate(&q).is_some());
    }

    // PR-6: the conservative HAVING admission line — a HAVING that lifts an
    // aggregate NOT in the SELECT projection makes outs ⊋ projected, so the
    // projection check declines and the query stays on the generic path.
    #[test]
    fn declines_having_over_unprojected_aggregate() {
        let (s, o, g, c, c2) = (VarId(0), VarId(1), VarId(2), VarId(3), VarId(4));
        let agg = AggregateSpec {
            function: AggregateFn::Count(o),
            output_var: c,
        };
        let agg2 = AggregateSpec {
            function: AggregateFn::Count(s),
            output_var: c2,
        };
        let q = Query {
            context: ParsedContext::default(),
            orig_context: None,
            output: QueryOutput::select_all(vec![g, c]),
            patterns: vec![graph_triple(s, o)],
            reasoning: ReasoningConfig::default(),
            grouping: Grouping::assemble(
                vec![g],
                vec![agg, agg2],
                vec![],
                Some(Expression::Var(c2)),
            )
            .expect("valid grouping"),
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
        assert!(detect_fused_r2rml_aggregate(&q).is_none());
    }

    // PR-6: the fact/dim join classifier + cycle-guard used by
    // resolve_join_at_open. A single FK direction resolves one way; an FK loop
    // resolves both ways, which the resolver's `(Some, Some)` arm declines.
    #[test]
    fn joins_via_classifies_direction_and_flags_cycle() {
        let mut fact = R2rmlPattern::new("gs", VarId(0), None);
        fact.star_bindings = vec![("p:fk".to_string(), VarId(1))];
        let dim = R2rmlPattern::new("gs", VarId(1), None);
        assert_eq!(
            FusedR2rmlAggregateOperator::joins_via(&fact, &dim),
            Some(VarId(1)),
            "fact binds dim's subject as an object → join var found"
        );
        assert_eq!(
            FusedR2rmlAggregateOperator::joins_via(&dim, &fact),
            None,
            "dim does not bind fact's subject → no reverse join"
        );

        let mut a = R2rmlPattern::new("gs", VarId(0), None);
        a.star_bindings = vec![("p".to_string(), VarId(1))];
        let mut b = R2rmlPattern::new("gs", VarId(1), None);
        b.star_bindings = vec![("p".to_string(), VarId(0))];
        assert!(FusedR2rmlAggregateOperator::joins_via(&a, &b).is_some());
        assert!(
            FusedR2rmlAggregateOperator::joins_via(&b, &a).is_some(),
            "an FK loop resolves in both directions → the classifier declines it"
        );
    }

    // PR-6b: the linear-chain ordering + its decline guards (cycle, branch).
    #[test]
    fn order_chain_orders_linear_and_declines_nonlinear() {
        let star = |subj: u16, pred: &str, obj: u16| {
            let mut p = R2rmlPattern::new("gs", VarId(subj), None);
            p.star_bindings = vec![(pred.to_string(), VarId(obj))];
            p
        };
        // fact(0)→dim1(1)→dim2(2); dim2's `attr` binds ?3 (a scalar key, no pattern).
        let fact = star(0, "customer", 1);
        let dim1 = star(1, "geography", 2);
        let dim2 = star(2, "region", 3);
        // Pass shuffled; order_chain must recover fact→dim1→dim2.
        let (chain, jvs) =
            FusedR2rmlAggregateOperator::order_chain(&[&dim2, &fact, &dim1]).expect("linear chain");
        assert_eq!(
            chain
                .iter()
                .map(|p| p.subject_var.unwrap())
                .collect::<Vec<_>>(),
            vec![VarId(0), VarId(1), VarId(2)]
        );
        assert_eq!(jvs, vec![VarId(1), VarId(2)], "one join var per hop");

        // Cycle 0→1→2→0: no root, declines (no spin).
        let (a, b, mut c) = (star(0, "p", 1), star(1, "p", 2), star(2, "p", 0));
        c.star_bindings = vec![("p".to_string(), VarId(0))];
        assert!(FusedR2rmlAggregateOperator::order_chain(&[&a, &b, &c]).is_none());

        // Branch: the fact ref-joins to TWO dims → declines (not a linear chain).
        let mut branch_fact = R2rmlPattern::new("gs", VarId(0), None);
        branch_fact.star_bindings =
            vec![("p1".to_string(), VarId(1)), ("p2".to_string(), VarId(2))];
        let d1 = R2rmlPattern::new("gs", VarId(1), None);
        let d2 = R2rmlPattern::new("gs", VarId(2), None);
        assert!(FusedR2rmlAggregateOperator::order_chain(&[&branch_fact, &d1, &d2]).is_none());
    }

    // P3 (scaffolding): the branching-star detector must DECOMPOSE crt_join_reorder's
    // shape correctly — the fact root, one group-key dim branch, one semi-join fact
    // branch — even though full admission still declines (the soundness core lands
    // separately).
    #[test]
    fn decompose_branching_star_recognizes_crt_join_reorder_shape() {
        // Synthetic crt_join_reorder join graph (predicate strings arbitrary; only
        // the subject-var edges + which branch binds the GROUP BY var matter):
        //   ?ol(0) --order--> ?o(1) --customer--> ?c(3)      (semi-join branch)
        //   ?ol(0) --product--> ?p(2)  [binds ?cat(12)]      (group-key branch)
        // GROUP BY ?cat(12); ?qty(10) is the scalar measure (not a pattern subject).
        let star = |subj: u16, binds: &[(&str, u16)]| {
            let mut p = R2rmlPattern::new("gs", VarId(subj), None);
            p.star_bindings = binds
                .iter()
                .map(|(pr, v)| ((*pr).to_string(), VarId(*v)))
                .collect();
            p
        };
        let ol = star(0, &[("order", 1), ("product", 2), ("quantity", 10)]);
        let o = star(1, &[("customer", 3)]);
        let c = star(3, &[("segment", 11)]);
        let p = star(2, &[("category", 12)]);
        let group_by = [VarId(12)];

        // Pass shuffled; decomposition must recover the star regardless of order.
        let starr = FusedR2rmlAggregateOperator::decompose_branching_star(
            &[&c, &p, &ol, &o],
            &group_by,
            true,
        )
        .expect("crt_join_reorder shape must decompose");
        assert_eq!(
            starr.root.subject_var,
            Some(VarId(0)),
            "OrderLine is the fact root"
        );
        assert_eq!(starr.branches.len(), 2);
        let gk = starr
            .branches
            .iter()
            .find_map(|b| match b {
                JoinBranch::GroupKey(br) => Some(br),
                JoinBranch::SemiJoin(_) => None,
            })
            .expect("exactly one group-key branch");
        let sj = starr
            .branches
            .iter()
            .find_map(|b| match b {
                JoinBranch::SemiJoin(br) => Some(br),
                JoinBranch::GroupKey(_) => None,
            })
            .expect("exactly one semi-join branch");
        // Group-key branch = product→category: chain [?p], root FK var = ?p(2).
        assert_eq!(gk.root_join_var, VarId(2));
        assert_eq!(
            gk.chain
                .iter()
                .map(|p| p.subject_var.unwrap())
                .collect::<Vec<_>>(),
            vec![VarId(2)]
        );
        // Semi-join branch = order→customer: chain [?o, ?c], root FK var = ?o(1),
        // within-branch hop = the customer join (?c=3).
        assert_eq!(sj.root_join_var, VarId(1));
        assert_eq!(
            sj.chain
                .iter()
                .map(|p| p.subject_var.unwrap())
                .collect::<Vec<_>>(),
            vec![VarId(1), VarId(3)]
        );
        assert_eq!(sj.join_vars, vec![VarId(3)]);

        // A LINEAR chain (no branch) is NOT a branching star — declines here (it is
        // order_chain's shape). A single group-key branch with NO semi-join declines.
        let lin_fact = star(0, &[("customer", 1)]);
        let lin_dim = star(1, &[("region", 12)]);
        assert!(FusedR2rmlAggregateOperator::decompose_branching_star(
            &[&lin_fact, &lin_dim],
            &group_by,
            true
        )
        .is_none());
    }

    // W4-2 gate Q1: route each GROUP BY var to its single source pattern (fact or
    // terminal dim); decline on 0, ≥2, or interior-dim sources. `predicate_for_var`
    // drives routing off the R2rmlPattern star_bindings, so this is pure.
    #[test]
    fn route_group_key_sources_mixed_and_declines() {
        // fact(0): fact attr `shipMethod`=?10, FK-to-date `dateDim`=?1.
        let mut fact = R2rmlPattern::new("gs", VarId(0), None);
        fact.star_bindings = vec![
            ("shipMethod".into(), VarId(10)),
            ("dateDim".into(), VarId(1)),
        ];
        // terminal dim(1): dim attr `year`=?11.
        let mut dim = R2rmlPattern::new("gs", VarId(1), None);
        dim.star_bindings = vec![("year".into(), VarId(11))];
        let chain = [&fact, &dim];

        // MIXED, both key orders: fact key ?10 → idx 0, dim key ?11 → idx 1.
        assert_eq!(
            FusedR2rmlAggregateOperator::route_group_key_sources(&chain, &[VarId(11), VarId(10)]),
            Some(vec![1, 0])
        );
        assert_eq!(
            FusedR2rmlAggregateOperator::route_group_key_sources(&chain, &[VarId(10), VarId(11)]),
            Some(vec![0, 1])
        );
        // All-fact (invariant #1: dim present for the join but grouping only on fact).
        assert_eq!(
            FusedR2rmlAggregateOperator::route_group_key_sources(&chain, &[VarId(10)]),
            Some(vec![0])
        );
        // Unbound var (0 sources) → decline.
        assert_eq!(
            FusedR2rmlAggregateOperator::route_group_key_sources(&chain, &[VarId(99)]),
            None
        );
        // Cross-source: the same var is an object in BOTH fact and dim (≥2) → decline.
        let mut fact2 = R2rmlPattern::new("gs", VarId(0), None);
        fact2.star_bindings = vec![("x".into(), VarId(7)), ("dateDim".into(), VarId(1))];
        let mut dim2 = R2rmlPattern::new("gs", VarId(1), None);
        dim2.star_bindings = vec![("x".into(), VarId(7))];
        assert_eq!(
            FusedR2rmlAggregateOperator::route_group_key_sources(&[&fact2, &dim2], &[VarId(7)]),
            None
        );
        // Interior-dim source (chain fact→interior→terminal), key on the interior → decline (v1).
        let mut f3 = R2rmlPattern::new("gs", VarId(0), None);
        f3.star_bindings = vec![("h1".into(), VarId(1))];
        let mut mid = R2rmlPattern::new("gs", VarId(1), None);
        mid.star_bindings = vec![("attr".into(), VarId(20)), ("h2".into(), VarId(2))];
        let term = R2rmlPattern::new("gs", VarId(2), None);
        assert_eq!(
            FusedR2rmlAggregateOperator::route_group_key_sources(&[&f3, &mid, &term], &[VarId(20)]),
            None,
            "an interior-dim group key declines in v1"
        );
    }

    // W4-2: assemble the composite key by interleaving fact-inline + dim-resolved
    // positions in SPARQL order; a null in ANY position drops the row.
    #[test]
    fn assemble_group_key_interleaves_and_drops_nulls() {
        let s_col = GroupCol {
            column: "SHIP_METHOD".into(),
            kind: GKind::String,
            dt_sid: Sid::new(1, "string"),
        };
        let i_col = GroupCol {
            column: "YEAR_NUM".into(),
            kind: GKind::Integer,
            dt_sid: Sid::new(2, "integer"),
        };
        let ground = Column::String(vec![Some("Ground".into())]);
        let null_str = Column::String(vec![None]);
        let ground = || Some(s_col.key_column_of(&ground));
        let null_str = || Some(s_col.key_column_of(&null_str));

        // Resolver-0 probe slices (S2: `dim_probes` is one slice per resolver).
        let year: &[GKey] = &[GKey::Int(2024)];
        let nullp: &[GKey] = &[GKey::Null];
        let empty_dim: &[GKey] = &[];
        let dim0 = KeySource::Dim {
            resolver: 0,
            slot: 0,
        };

        // plan [Fact(shipMethod), Dim{0,0}=year] → [Str, Int] in order.
        let gc = vec![s_col.clone(), i_col.clone()];
        let kc = vec![ground(), None];
        assert_eq!(
            FusedR2rmlAggregateOperator::assemble_group_key(
                &[KeySource::Fact, dim0],
                &gc,
                &kc,
                &[year],
                0
            ),
            Some(vec![GKey::Str("Ground".into()), GKey::Int(2024)])
        );
        // Swapped order [Dim{0,0}=year, Fact(shipMethod)] → [Int, Str].
        let gc2 = vec![i_col.clone(), s_col.clone()];
        let kc2 = vec![None, ground()];
        assert_eq!(
            FusedR2rmlAggregateOperator::assemble_group_key(
                &[dim0, KeySource::Fact],
                &gc2,
                &kc2,
                &[year],
                0
            ),
            Some(vec![GKey::Int(2024), GKey::Str("Ground".into())])
        );
        // Null FACT key position → drop.
        let kc_null = vec![null_str(), None];
        assert_eq!(
            FusedR2rmlAggregateOperator::assemble_group_key(
                &[KeySource::Fact, dim0],
                &gc,
                &kc_null,
                &[year],
                0
            ),
            None
        );
        // Null DIM key position → drop.
        assert_eq!(
            FusedR2rmlAggregateOperator::assemble_group_key(
                &[KeySource::Fact, dim0],
                &gc,
                &kc,
                &[nullp],
                0
            ),
            None
        );
        // Dim slot present but no resolver value (empty probes) → drop (defensive).
        assert_eq!(
            FusedR2rmlAggregateOperator::assemble_group_key(
                &[dim0],
                std::slice::from_ref(&i_col),
                &[None],
                &[],
                0
            ),
            None
        );
        // All-fact plan, no resolvers: key wholly inline (invariant #1 fold side).
        assert_eq!(
            FusedR2rmlAggregateOperator::assemble_group_key(
                &[KeySource::Fact],
                std::slice::from_ref(&s_col),
                &[ground()],
                &[],
                0
            ),
            Some(vec![GKey::Str("Ground".into())])
        );
        // W4-2 invariant #1, the DEGENERATE join branch: an all-fact plan over a
        // join yields an empty dim slice `&[]` from the FK→GKey map (existence passed,
        // no dim keys). assemble must take the key wholly from the fact and NOT index
        // the empty dim slice — the empty-dim-subset join reduces to an FK-existence
        // filter + inline fact grouping.
        assert_eq!(
            FusedR2rmlAggregateOperator::assemble_group_key(
                &[KeySource::Fact],
                std::slice::from_ref(&s_col),
                &[ground()],
                &[empty_dim],
                0
            ),
            Some(vec![GKey::Str("Ground".into())])
        );
    }

    // PR-6: an `xsd:integer` group key stored as a Snowflake `NUMBER` arrives as
    // a physical `Column::Decimal`; the Integer reader must extract it (the q010
    // `YEAR_NUM`/`QUARTER_NUM` 0-rows regression — a Decimal read as null key
    // dropped every dim row).
    #[test]
    fn key_at_reads_integer_group_key_from_decimal() {
        let gc = GroupCol {
            column: "YEAR_NUM".to_string(),
            kind: GKind::Integer,
            dt_sid: Sid::new(2, "integer"),
        };
        let scale0 = Column::Decimal {
            values: vec![Some(2024), None],
            precision: 38,
            scale: 0,
        };
        let key = |col: &Column, row: usize| gc.key_at(Some(&gc.key_column_of(col)), row);
        assert_eq!(key(&scale0, 0), GKey::Int(2024));
        assert_eq!(key(&scale0, 1), GKey::Null, "null decimal → null key");
        // Exact-integer decimal with a non-zero scale (202400 · 10^-2 = 2024).
        let scaled = Column::Decimal {
            values: vec![Some(202_400)],
            precision: 38,
            scale: 2,
        };
        assert_eq!(key(&scaled, 0), GKey::Int(2024));
        // The native integer columns still read.
        assert_eq!(key(&Column::Int64(vec![Some(7)]), 0), GKey::Int(7));
        assert_eq!(key(&Column::Int32(vec![Some(3)]), 0), GKey::Int(3));
    }

    #[test]
    fn detects_sum_and_avg_shapes() {
        use crate::ir::grouping::InputSemantics;
        let (s, o, out) = (VarId(0), VarId(1), VarId(2));
        for func in [
            AggregateFn::Sum(o, InputSemantics::List),
            AggregateFn::Avg(o, InputSemantics::List),
        ] {
            let agg = AggregateSpec {
                function: func,
                output_var: out,
            };
            let q = Query {
                context: ParsedContext::default(),
                orig_context: None,
                output: QueryOutput::select_all(vec![out]),
                patterns: vec![graph_triple(s, o)],
                reasoning: ReasoningConfig::default(),
                grouping: Grouping::assemble(vec![], vec![agg], vec![], None)
                    .expect("valid grouping"),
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
            assert!(detect_fused_r2rml_aggregate(&q).is_some());
        }
    }

    /// A cell that is no number as its term is the generic pipeline's to
    /// decide: an integer past the 32 bits of `xsd:int`, and a boolean or a
    /// date under any numeric datatype. Only a null is dropped.
    #[test]
    fn a_cell_that_is_no_number_as_its_term_is_left_to_the_generic_pipeline() {
        let exact = |col: &Column, as_int: bool, row: usize| {
            let (mut sum, mut scale, mut count) = (0i128, 0i64, 0u64);
            let folded = accumulate_exact_row(col, as_int, row, &mut sum, &mut scale, &mut count);
            folded.then_some((sum, count))
        };
        let floating = |col: &Column, row: usize| {
            let (mut sum, mut count) = (0.0f64, 0u64);
            accumulate_double_row(col, false, row, &mut sum, &mut count).then_some((sum, count))
        };

        // 2^53 + 1 and the ends of 32 bits.
        let wide = Column::Int64(vec![
            Some(9_007_199_254_740_993),
            Some(i64::from(i32::MAX)),
            Some(i64::from(i32::MIN)),
            Some(i64::from(i32::MAX) + 1),
            None,
        ]);
        assert_eq!(exact(&wide, false, 0), Some((9_007_199_254_740_993, 1)));
        assert_eq!(exact(&wide, true, 0), None);
        assert_eq!(exact(&wide, true, 1), Some((i128::from(i32::MAX), 1)));
        assert_eq!(exact(&wide, true, 2), Some((i128::from(i32::MIN), 1)));
        assert_eq!(exact(&wide, true, 3), None);
        assert_eq!(exact(&wide, true, 4), Some((0, 0)));
        assert!(past_width(Some(&wide), DecKind::Int, 0));
        assert!(!past_width(Some(&wide), DecKind::Int, 1));
        assert!(!past_width(Some(&wide), DecKind::Int, 4));
        assert!(!past_width(Some(&wide), DecKind::Integer, 0));
        // A cell of 32 bits is an `xsd:int` whatever it holds; a decimal or
        // text is one only by its text, which is not read here.
        let narrow = Column::Int32(vec![Some(i32::MAX)]);
        assert_eq!(exact(&narrow, true, 0), Some((i128::from(i32::MAX), 1)));
        let text = Column::String(vec![Some("7".to_string()), None]);
        assert_eq!(exact(&text, false, 0), Some((7, 1)));
        assert_eq!(exact(&text, true, 0), None);
        assert_eq!(exact(&text, true, 1), Some((0, 0)));

        for col in [
            Column::Boolean(vec![Some(true), None]),
            Column::Date(vec![Some(20_148), None]),
        ] {
            for as_int in [false, true] {
                assert_eq!(exact(&col, as_int, 0), None);
                assert_eq!(exact(&col, as_int, 1), Some((0, 0)));
            }
            assert_eq!(floating(&col, 0), None);
            assert_eq!(floating(&col, 1), Some((0.0, 0)));
        }
    }

    #[test]
    fn accumulate_double_row_sums_nan_and_infinities() {
        // SUM is op:numeric-add (SPARQL 1.1 §18.5.1.3): a NaN member makes the
        // sum NaN and is counted, as in the standard aggregate pipeline.
        let col = Column::Float64(vec![Some(1.0), Some(f64::NAN), Some(3.0)]);
        let (mut sum, mut count) = (0.0f64, 0u64);
        for row in 0..3 {
            assert!(accumulate_double_row(
                &col, false, row, &mut sum, &mut count
            ));
        }
        assert_eq!(count, 3, "the NaN row is counted");
        assert!(sum.is_nan(), "NaN propagates through the sum");

        let col32 = Column::Float32(vec![Some(2.0f32), Some(f32::NAN)]);
        let (mut sum, mut count) = (0.0f64, 0u64);
        assert!(accumulate_double_row(
            &col32, false, 0, &mut sum, &mut count
        ));
        assert!(accumulate_double_row(
            &col32, false, 1, &mut sum, &mut count
        ));
        assert_eq!(count, 2);
        assert!(sum.is_nan());

        // INF + finite = INF; INF + -INF = NaN.
        let inf = Column::Float64(vec![
            Some(f64::INFINITY),
            Some(2.0),
            Some(f64::NEG_INFINITY),
        ]);
        let (mut sum, mut count) = (0.0f64, 0u64);
        assert!(accumulate_double_row(&inf, false, 0, &mut sum, &mut count));
        assert!(accumulate_double_row(&inf, false, 1, &mut sum, &mut count));
        assert_eq!(sum, f64::INFINITY);
        assert!(accumulate_double_row(&inf, false, 2, &mut sum, &mut count));
        assert!(sum.is_nan());
        assert_eq!(count, 3);
    }

    #[test]
    fn text_typed_numeric_columns_fold_like_the_generic_path() {
        // A `NUMERIC` column a SQLite bridge reports as varchar: the generic
        // path parses each value, so the fold must sum the text (it used to
        // skip such rows and report 0 with a count of 0).
        let col = Column::String(vec![
            Some("99.50".into()),
            None,
            Some("5".into()),
            Some("2.125".into()),
        ]);
        let (mut sum, mut scale, mut count) = (0i128, 0i64, 0u64);
        for row in 0..4 {
            assert!(accumulate_exact_row(
                &col, false, row, &mut sum, &mut scale, &mut count
            ));
        }
        assert_eq!(count, 3);
        assert_eq!(
            (sum, scale),
            (106_625, 3),
            "99.50 + 5 + 2.125 at the widest scale"
        );

        // A physical double under an exact datatype (SQLite NUMERIC behind
        // the bridge) converts too.
        let dbl = Column::Float64(vec![Some(99.5), None, Some(5.0)]);
        let (mut sum, mut scale, mut count) = (0i128, 0i64, 0u64);
        for row in 0..3 {
            assert!(accumulate_exact_row(
                &dbl, false, row, &mut sum, &mut scale, &mut count
            ));
        }
        assert_eq!(count, 2);
        assert_eq!((sum, scale), (1045, 1));

        let (mut dsum, mut dcount) = (0.0f64, 0u64);
        for row in 0..4 {
            assert!(accumulate_double_row(
                &col,
                false,
                row,
                &mut dsum,
                &mut dcount
            ));
        }
        assert_eq!(dcount, 3);
        assert_eq!(dsum, 106.625);
    }

    /// A text cell under a double datatype is read with the XSD lexical
    /// parser, as the generic path reads it. Any other text sends the query
    /// to the generic pipeline rather than being read the Rust way or skipped.
    #[test]
    fn double_text_cells_read_as_xsd_or_escalate() {
        let col = Column::String(vec![
            Some("INF".into()),
            Some("-1.5E0".into()),
            Some("inf".into()),
            None,
            Some("Infinity".into()),
            Some("nan".into()),
            Some(" 2.5".into()),
            Some("abc".into()),
        ]);
        let (mut sum, mut count) = (0.0f64, 0u64);
        assert!(accumulate_double_row(&col, false, 0, &mut sum, &mut count));
        assert!(accumulate_double_row(&col, false, 1, &mut sum, &mut count));
        assert_eq!((sum, count), (f64::INFINITY, 2));
        // The text earlier imports stored for INF.
        assert!(accumulate_double_row(&col, false, 2, &mut sum, &mut count));
        assert!(
            accumulate_double_row(&col, false, 3, &mut sum, &mut count),
            "null"
        );
        assert_eq!((sum, count), (f64::INFINITY, 3));
        for row in 4..8 {
            assert!(
                !accumulate_double_row(&col, false, row, &mut sum, &mut count),
                "row {row} escalates"
            );
        }
        assert_eq!(count, 3);
    }

    #[test]
    fn float_columns_fold_on_the_generic_lane_lexical() {
        // Money-shaped doubles are not dyadic, so their exact binary expansion
        // runs to scale 48 (f64) / 19 (f32). Folding that expansion would bail
        // the f64 fast path on the first row and make the f32 one disagree with
        // the generic lane; both must fold the `to_string()` lexical the
        // generic lane materializes and parses.
        let dbl = Column::Float64(vec![Some(19.99), None, Some(5.0)]);
        let (mut sum, mut scale, mut count) = (0i128, 0i64, 0u64);
        for row in 0..3 {
            assert!(
                accumulate_exact_row(&dbl, false, row, &mut sum, &mut scale, &mut count),
                "a non-dyadic double must fold, not escalate"
            );
        }
        assert_eq!(count, 2);
        assert_eq!((sum, scale), (2499, 2), "19.99 + 5 at the widest scale");

        let flt = Column::Float32(vec![Some(19.99f32), Some(5.0f32)]);
        let (mut sum, mut scale, mut count) = (0i128, 0i64, 0u64);
        for row in 0..2 {
            assert!(accumulate_exact_row(
                &flt, false, row, &mut sum, &mut scale, &mut count
            ));
        }
        assert_eq!(count, 2);
        assert_eq!(
            (sum, scale),
            (2499, 2),
            "f32 must give the generic lane's 24.99, not 24.9899997711181640625"
        );
    }

    #[test]
    fn unconvertible_exact_cells_escalate_rather_than_omit() {
        // The generic lane materializes these under the exact datatype,
        // `binding_to_numeric` fails, and SUM/AVG poison the group to unbound
        // (SPARQL 18.5.1, agg-err-01). The fold cannot silently sum the rest:
        // `false` hands the query to the exact pipeline, which poisons.
        for col in [
            Column::String(vec![Some("abc".into())]),
            Column::Float64(vec![Some(f64::NAN)]),
            Column::Float64(vec![Some(f64::INFINITY)]),
            Column::Float32(vec![Some(f32::NAN)]),
        ] {
            let (mut sum, mut scale, mut count) = (0i128, 0i64, 0u64);
            assert!(
                !accumulate_exact_row(&col, false, 0, &mut sum, &mut scale, &mut count),
                "an unconvertible cell must escalate, not be omitted"
            );
        }

        // A null is still a legitimate drop, not an escalation.
        let nulls = Column::String(vec![None]);
        let (mut sum, mut scale, mut count) = (0i128, 0i64, 0u64);
        assert!(accumulate_exact_row(
            &nulls, false, 0, &mut sum, &mut scale, &mut count
        ));
        assert_eq!(count, 0);
    }

    #[test]
    fn eval_dec_drops_null_but_escalates_overflow() {
        let (v, w) = (VarId(0), VarId(1));

        // A present operand folds to a value.
        let bound = [(v, Some(Dec { val: 5, scale: 0 }))];
        assert!(matches!(
            eval_dec(&Expression::Var(v), &bound),
            DecEval::Val(_)
        ));

        // A null operand is a legitimate row drop, not an error.
        let nullv = [(v, None)];
        assert!(matches!(
            eval_dec(&Expression::Var(v), &nullv),
            DecEval::Null
        ));

        // Exact arithmetic on bound operands folds to a value.
        let add = Expression::Call {
            func: Function::Add,
            args: vec![Expression::Var(v), Expression::Var(w)],
        };
        let ok = [
            (v, Some(Dec { val: 3, scale: 0 })),
            (w, Some(Dec { val: 4, scale: 0 })),
        ];
        assert!(matches!(eval_dec(&add, &ok), DecEval::Val(d) if d.val == 7));

        // An i128 intermediate overflow escalates (must NOT collapse to a drop).
        let mul = Expression::Call {
            func: Function::Mul,
            args: vec![Expression::Var(v), Expression::Var(w)],
        };
        let big = [
            (
                v,
                Some(Dec {
                    val: i128::MAX,
                    scale: 0,
                }),
            ),
            (w, Some(Dec { val: 2, scale: 0 })),
        ];
        assert!(matches!(eval_dec(&mul, &big), DecEval::Overflow));

        // Overflow takes precedence over a null sibling — still a safe fallback.
        let nested = Expression::Call {
            func: Function::Mul,
            args: vec![
                Expression::Call {
                    func: Function::Mul,
                    args: vec![Expression::Var(v), Expression::Const(FlakeValue::Long(2))],
                },
                Expression::Var(w),
            ],
        };
        let big_and_null = [
            (
                v,
                Some(Dec {
                    val: i128::MAX,
                    scale: 0,
                }),
            ),
            (w, None),
        ];
        assert!(matches!(
            eval_dec(&nested, &big_and_null),
            DecEval::Overflow
        ));
    }

    // ===================================================================
    // P3: branching-star multi-fact join (crt_join_reorder class) — the
    // soundness core (SEMI-JOIN keep-min-then-filter membership + fold probe).
    // ===================================================================

    use fluree_db_tabular::{BatchSchema, FieldInfo, FieldType};

    /// The crt_join_reorder mapping (integer `SUM(quantity)`): OrderLine(fact)
    /// `--order-->` Order `--customer-->` Customer, and OrderLine `--product-->`
    /// Product. The measure's declared datatype is caller-chosen so a decimal variant
    /// exercises the exact i128 → BigDecimal fold. Order's SUBJECT is keyed on a
    /// surrogate `OID`, NOT the join key `ORDER_KEY`, so a duplicate ORDER_KEY can
    /// carry two distinct subjects — the keep-min discriminator.
    fn crt_mapping(qty_dt: &str) -> Arc<CompiledR2rmlMapping> {
        use fluree_db_r2rml::mapping::PredicateMap;
        use fluree_vocab::xsd;
        Arc::new(crate::r2rml::set_semantics::keyed_by_subjects(vec![
            TriplesMap::new("#OrderLine", "order_line")
                .with_subject_template("http://ex/ol/{OLID}")
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/quantity"),
                    object_map: ObjectMap::column_typed("QTY", qty_dt),
                })
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/order"),
                    object_map: ObjectMap::RefObjectMap(RefObjectMap::new(
                        "#Order",
                        "ORDER_KEY",
                        "ORDER_KEY",
                    )),
                })
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/product"),
                    object_map: ObjectMap::RefObjectMap(RefObjectMap::new(
                        "#Product",
                        "PRODUCT_KEY",
                        "PRODUCT_KEY",
                    )),
                }),
            TriplesMap::new("#Order", "order_t")
                .with_subject_template("http://ex/order/{OID}")
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/customer"),
                    object_map: ObjectMap::RefObjectMap(RefObjectMap::new(
                        "#Customer",
                        "CUSTOMER_KEY",
                        "CUSTOMER_KEY",
                    )),
                }),
            TriplesMap::new("#Customer", "customer")
                .with_subject_template("http://ex/cust/{CUSTOMER_KEY}")
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/segment"),
                    object_map: ObjectMap::column("SEGMENT"),
                })
                // A scalar leaf attribute on the semi-join terminal — used by the
                // rewrite-driven `?c :segment "Enterprise" ; :region ?r` fixtures to make
                // the var-object member (?r) land in `object_var` by construction (the
                // rewrite folds a SOLE var member into object_var).
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/region"),
                    object_map: ObjectMap::column("REGION"),
                }),
            TriplesMap::new("#Product", "product")
                .with_subject_template("http://ex/prod/{PRODUCT_KEY}")
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/category"),
                    object_map: ObjectMap::column("CATEGORY"),
                })
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/isCurrent"),
                    object_map: ObjectMap::column_typed("IS_CURRENT", xsd::BOOLEAN),
                }),
        ]))
    }

    /// The crt_join_reorder BGP as rewritten R2rml leaf patterns (var ids match the
    /// shape-anchor test): fact `?ol(0)` {quantity=?qty(10), order=?o(1),
    /// product=?p(2)}; `?o(1)` {customer=?c(3)}; `?c(3)` [segment="Enterprise"];
    /// `?p(2)` {category=?cat(12)} [isCurrent=true].
    ///
    /// The semi-join terminal's segment constraint is the STANDALONE const-object scan
    /// (`predicate_filter` + `object_constant`) — the shape the rewrite emits for a subject
    /// with NO var-object member (the live, emittable filter-only-dim form). The FOLDED
    /// `star_constraints` form only occurs WITH a var-object member present, which on a
    /// semi-join terminal is a leaf that DECLINES (id=3717398030) — that real shape is
    /// covered faithfully by `crt_rewritten` + the object_var decline/over-decline tests.
    /// (The removed `segment_star=true` arm hand-built `star_constraints` with an empty
    /// `object_var`/`star_bindings` — a shape the rewrite never emits, id=3717398038.)
    fn crt_patterns() -> [R2rmlPattern; 4] {
        let (ol, o, c, p) = (VarId(0), VarId(1), VarId(3), VarId(2));
        let (qty, cat) = (VarId(10), VarId(12));
        let mut olp = R2rmlPattern::new("gs", ol, None);
        olp.triples_map_iri = Some("#OrderLine".into());
        olp.star_bindings = vec![
            ("http://ex/quantity".into(), qty),
            ("http://ex/order".into(), o),
            ("http://ex/product".into(), p),
        ];
        let mut op_ = R2rmlPattern::new("gs", o, None);
        op_.triples_map_iri = Some("#Order".into());
        op_.star_bindings = vec![("http://ex/customer".into(), c)];
        let mut cp = R2rmlPattern::new("gs", c, None);
        cp.triples_map_iri = Some("#Customer".into());
        let seg =
            crate::r2rml::ObjectConstant::Scalar(crate::r2rml::ScanValue::Str("Enterprise".into()));
        cp.predicate_filter = Some("http://ex/segment".into());
        cp.object_constant = Some(seg);
        let mut pp = R2rmlPattern::new("gs", p, None);
        pp.triples_map_iri = Some("#Product".into());
        pp.star_bindings = vec![("http://ex/category".into(), cat)];
        pp.star_constraints = vec![(
            "http://ex/isCurrent".into(),
            crate::r2rml::ObjectConstant::Scalar(crate::r2rml::ScanValue::Bool(true)),
        )];
        [olp, op_, cp, pp]
    }

    fn crt_op() -> FusedR2rmlAggregateOperator {
        use crate::ir::grouping::InputSemantics;
        use crate::seed::EmptyOperator;
        let (qty, cat, u) = (VarId(10), VarId(12), VarId(20));
        let plan = FusedAggregatePlan {
            graph_iri: Arc::from("gs"),
            inner_patterns: vec![],
            filter: None,
            agg_binds: vec![],
            group_by: vec![cat],
            aggregates: vec![(u, AggregateFn::Sum(qty, InputSemantics::List))],
        };
        FusedR2rmlAggregateOperator::new(plan, Box::new(EmptyOperator::new()))
    }

    /// A mock provider serving multiple tables (each 0+ batches) plus the mapping —
    /// the SEMI-JOIN dim builds (customer, order) + the GROUP-KEY dim build (product)
    /// scan here at resolve, and the fact (order_line) scans here in `next_batch`.
    #[derive(Debug)]
    struct CrtProvider {
        mapping: Arc<CompiledR2rmlMapping>,
        batches: std::collections::HashMap<String, Vec<ColumnBatch>>,
    }
    #[async_trait]
    impl crate::r2rml::R2rmlProvider for CrtProvider {
        async fn has_r2rml_mapping(&self, _gs: &str) -> crate::error::Result<bool> {
            Ok(true)
        }
        async fn compiled_mapping(
            &self,
            _gs: &str,
            _t: Option<i64>,
        ) -> Result<Arc<CompiledR2rmlMapping>> {
            Ok(Arc::clone(&self.mapping))
        }
    }
    #[async_trait]
    impl crate::r2rml::R2rmlTableProvider for CrtProvider {
        async fn scan_table(
            &self,
            _gs: &str,
            table: &str,
            _p: &[String],
            _f: &[crate::r2rml::ScanFilter],
            _tk: Option<&crate::r2rml::ScanTopK>,
            _t: Option<i64>,
        ) -> Result<crate::r2rml::ColumnBatchStream> {
            let bs = self.batches.get(table).cloned().unwrap_or_default();
            Ok(Box::pin(futures::stream::iter(bs.into_iter().map(Ok))))
        }
    }

    fn mk_batch(cols: Vec<(FieldInfo, Column)>) -> ColumnBatch {
        let (fields, columns): (Vec<_>, Vec<_>) = cols.into_iter().unzip();
        let schema = Arc::new(BatchSchema::new(fields));
        ColumnBatch::new(schema, columns).unwrap()
    }
    fn field(name: &str, id: i32, ft: FieldType) -> FieldInfo {
        FieldInfo {
            name: name.to_string(),
            field_type: ft,
            nullable: true,
            field_id: id,
        }
    }
    fn icol(name: &str, id: i32, v: Vec<Option<i64>>) -> (FieldInfo, Column) {
        (field(name, id, FieldType::Int64), Column::Int64(v))
    }
    fn scol(name: &str, id: i32, v: Vec<&str>) -> (FieldInfo, Column) {
        (
            field(name, id, FieldType::String),
            Column::String(v.into_iter().map(|s| Some(s.to_string())).collect()),
        )
    }
    fn bcol(name: &str, id: i32, v: Vec<Option<bool>>) -> (FieldInfo, Column) {
        (field(name, id, FieldType::Boolean), Column::Boolean(v))
    }

    /// Resolve + fold the crt_join_reorder fixture through the P3 branching-star path
    /// (calling `resolve_branching_star_at_open` DIRECTLY — no env dependence — after
    /// `decompose_branching_star`), returning `(category, SUM)` rows sorted by
    /// category. Panics if the shape does not FUSE.
    async fn run_crt(
        mapping: Arc<CompiledR2rmlMapping>,
        batches: std::collections::HashMap<String, Vec<ColumnBatch>>,
    ) -> Vec<(String, Binding)> {
        try_crt(mapping, batches)
            .await
            .expect("crt_join_reorder must FUSE (not decline)")
    }

    /// [`run_crt`], or `None` when the branching-star path declines.
    async fn try_crt(
        mapping: Arc<CompiledR2rmlMapping>,
        batches: std::collections::HashMap<String, Vec<ColumnBatch>>,
    ) -> Option<Vec<(String, Binding)>> {
        use crate::var_registry::VarRegistry;
        use fluree_db_core::LedgerSnapshot;
        let pats = crt_patterns();
        let refs: Vec<&R2rmlPattern> = pats.iter().collect();
        let provider = CrtProvider {
            mapping: Arc::clone(&mapping),
            batches,
        };
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let ctx =
            ExecutionContext::new(&snapshot, &vars).with_r2rml_providers(&provider, &provider);
        let star = FusedR2rmlAggregateOperator::decompose_branching_star(&refs, &[VarId(12)], true)
            .expect("crt_join_reorder must decompose");
        let mut op = crt_op();
        let resolved = op
            .resolve_branching_star_at_open(&ctx, mapping.as_ref(), star)
            .await
            .expect("resolve must not error")?;
        op.resolved = Some(resolved);
        let (cat, u) = (VarId(12), VarId(20));
        // Drain all output batches (output-bounding may chunk the rollup).
        let mut out = Vec::new();
        while let Some(batch) = op.next_batch(&ctx).await.expect("next_batch") {
            let n = batch.column(cat).map(<[Binding]>::len).unwrap_or(0);
            for row in 0..n {
                let c = match batch.get(row, cat).expect("cat binding") {
                    Binding::Lit {
                        val: FlakeValue::String(s),
                        ..
                    } => s.clone(),
                    other => panic!("category key must be an xsd:string literal, got {other:?}"),
                };
                out.push((c, batch.get(row, u).expect("sum binding").clone()));
            }
        }
        out.sort_by(|a, b| a.0.cmp(&b.0));
        Some(out)
    }

    fn long_sum(n: i64) -> Binding {
        Binding::lit(FlakeValue::Long(n), Sid::xsd_integer())
    }

    /// Batches for a clean (unique-key) crt_join_reorder fixture: two Enterprise
    /// orders on `Widgets`, one on `Gadgets`, one order on an SMB customer (dropped by
    /// the semi-join), and one line on a non-current product (dropped by the
    /// group-key dim constraint). Integer quantities.
    fn clean_batches() -> std::collections::HashMap<String, Vec<ColumnBatch>> {
        let mut m = std::collections::HashMap::new();
        // OrderLine: OLID, ORDER_KEY, PRODUCT_KEY, QTY.
        m.insert(
            "order_line".to_string(),
            vec![mk_batch(vec![
                icol("OLID", 1, vec![Some(1), Some(2), Some(3), Some(4), Some(5)]),
                icol(
                    "ORDER_KEY",
                    2,
                    vec![Some(10), Some(11), Some(12), Some(13), Some(10)],
                ),
                icol(
                    "PRODUCT_KEY",
                    3,
                    vec![Some(100), Some(100), Some(200), Some(100), Some(300)],
                ),
                icol("QTY", 4, vec![Some(5), Some(7), Some(3), Some(9), Some(2)]),
            ])],
        );
        // Order: OID (subject surrogate), ORDER_KEY (join key), CUSTOMER_KEY (FK).
        m.insert(
            "order_t".to_string(),
            vec![mk_batch(vec![
                scol("OID", 1, vec!["o10", "o11", "o12", "o13"]),
                icol("ORDER_KEY", 2, vec![Some(10), Some(11), Some(12), Some(13)]),
                icol(
                    "CUSTOMER_KEY",
                    3,
                    vec![Some(1000), Some(1000), Some(1001), Some(1002)],
                ),
            ])],
        );
        // Customer: CUSTOMER_KEY, SEGMENT. 1002 is SMB (drops order 13).
        m.insert(
            "customer".to_string(),
            vec![mk_batch(vec![
                icol("CUSTOMER_KEY", 1, vec![Some(1000), Some(1001), Some(1002)]),
                scol("SEGMENT", 2, vec!["Enterprise", "Enterprise", "SMB"]),
            ])],
        );
        // Product: PRODUCT_KEY, CATEGORY, IS_CURRENT. 300 is not current (drops OL5).
        m.insert(
            "product".to_string(),
            vec![mk_batch(vec![
                icol("PRODUCT_KEY", 1, vec![Some(100), Some(200), Some(300)]),
                scol("CATEGORY", 2, vec!["Widgets", "Gadgets", "Widgets"]),
                bcol("IS_CURRENT", 3, vec![Some(true), Some(true), Some(false)]),
            ])],
        );
        m
    }

    /// (a) VALUE-IDENTITY: the clean fixture folds to the generic inner join's answer,
    /// byte-identical (integer `SUM(quantity)` → xsd:integer Long). Widgets = OL1(5) +
    /// OL2(7) = 12 (OL5 dropped: product not current); Gadgets = OL3(3); OL4 dropped
    /// (SMB customer).
    #[tokio::test]
    async fn p3_crt_join_reorder_value_identity_integer() {
        let out = run_crt(crt_mapping(fluree_vocab::xsd::INTEGER), clean_batches()).await;
        assert_eq!(
            out,
            vec![
                ("Gadgets".to_string(), long_sum(3)),
                ("Widgets".to_string(), long_sum(12)),
            ],
            "fused SUM must equal the generic chained-inner-join answer, byte-identical"
        );
    }

    // (The old `p3_crt_join_reorder_semijoin_constraint_star_constraints_form` fuse test
    // was REMOVED, id=3717398038: it asserted the FOLDED `star_constraints` form of a
    // semi-join TERMINAL fuses to the same answer, but that shape — star_constraints with
    // an empty object_var/star_bindings — is one the rewrite never emits. The real folded
    // form carries the var member in `object_var` and DECLINES on a semi-join terminal;
    // that is now covered faithfully by `crt_rewritten` + the object_var
    // decline/over-decline tests below.)

    /// FIDELITY PIN (id=3717398030 refix): prove the EXACT representation the rewrite
    /// emits for a semi-join terminal `?c :segment "Enterprise" ; :region ?r` — a SINGLE
    /// var-object member. Per the star fold in rewrite.rs, the FIRST var member becomes
    /// the base pattern's `object_var` and only ADDITIONAL var members go to
    /// `star_bindings`; the const-object member folds to `star_constraints` (a var member
    /// is present). So the single `?r` member is emitted `object_var=Some(?r)`,
    /// `star_bindings=[]`. The earlier B2 fixture used `star_bindings=[region]` — a shape
    /// the rewrite ONLY emits for a 2nd+ member — so its guard check went green against a
    /// representation that never occurs. This pin fails loudly if that emission ever
    /// changes, so the decline test below can field-build the real rep with confidence.
    #[test]
    fn rewrite_emits_single_var_member_semijoin_terminal_as_object_var() {
        use fluree_db_core::{FlakeValue, LedgerSnapshot};
        use fluree_db_r2rml::mapping::PredicateMap;
        const SEGMENT: &str = "http://ex/segment";
        const REGION: &str = "http://ex/region";
        let customer = TriplesMap::new("#Customer", "customer")
            .with_subject_template("http://ex/cust/{CUSTOMER_KEY}")
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant(SEGMENT),
                object_map: ObjectMap::column("SEGMENT"),
            })
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant(REGION),
                object_map: ObjectMap::column("REGION"),
            });
        let mapping = CompiledR2rmlMapping::new(vec![customer]);
        let snapshot = LedgerSnapshot::genesis("test:main");
        let (c, r) = (VarId(3), VarId(30));
        let seg_const = Pattern::Triple(TriplePattern::new(
            Ref::Var(c),
            Ref::Iri(Arc::from(SEGMENT)),
            Term::Value(FlakeValue::String("Enterprise".to_string())),
        ));
        let region_var = Pattern::Triple(TriplePattern::new(
            Ref::Var(c),
            Ref::Iri(Arc::from(REGION)),
            Term::Var(r),
        ));
        let out = rewrite_patterns_for_r2rml(
            &[seg_const, region_var],
            "gs:main",
            &snapshot,
            Some(&mapping),
            &crate::r2rml::set_semantics::TableKeyEvidence::assume_keyed_by_subjects(&mapping),
            false,
            false,
        )
        .patterns;
        let folded: Vec<&R2rmlPattern> = out
            .iter()
            .filter_map(|p| match p {
                Pattern::R2rml(rp) => Some(rp),
                _ => None,
            })
            .collect();
        assert_eq!(
            folded.len(),
            1,
            "the two same-subject members fold to ONE pattern: {out:?}"
        );
        let cp = folded[0];
        assert_eq!(
            cp.object_var,
            Some(r),
            "the single var-object member must be emitted as object_var, NOT star_bindings"
        );
        assert!(
            cp.star_bindings.is_empty(),
            "star_bindings is populated ONLY by a 2nd+ var member; got {:?}",
            cp.star_bindings
        );
        assert_eq!(
            cp.star_constraints.len(),
            1,
            "the const-object segment folds to star_constraints (a var member is present)"
        );
        assert_eq!(cp.star_constraints[0].0, SEGMENT);
    }

    /// Build the crt_join_reorder BGP as pre-rewrite triples and fold it THROUGH the
    /// actual rewrite (not hand-built leaf patterns), so each subject star's members land
    /// in the REAL fields by construction — critically, a SOLE var-object member folds
    /// into `object_var` (the interior FK `?o :customer ?c`, and — when `with_region` —
    /// the leaf `?c :region ?r`), NOT `star_bindings`. Var ids match `crt_op` (qty=10,
    /// cat=12). This is the generate-through-the-rewrite discipline that keeps the B2
    /// tests honest about the representation they exercise.
    fn crt_rewritten(with_region: bool) -> Vec<R2rmlPattern> {
        use fluree_db_core::{FlakeValue, LedgerSnapshot};
        let (ol, o, p, c) = (VarId(0), VarId(1), VarId(2), VarId(3));
        let (qty, cat, r) = (VarId(10), VarId(12), VarId(30));
        let mapping = crt_mapping(fluree_vocab::xsd::INTEGER);
        let snapshot = LedgerSnapshot::genesis("test:main");
        let t = |s: VarId, pred: &str, obj: Term| {
            Pattern::Triple(TriplePattern::new(
                Ref::Var(s),
                Ref::Iri(Arc::from(pred)),
                obj,
            ))
        };
        let mut bgp = vec![
            t(ol, "http://ex/quantity", Term::Var(qty)),
            t(ol, "http://ex/order", Term::Var(o)),
            t(ol, "http://ex/product", Term::Var(p)),
            t(o, "http://ex/customer", Term::Var(c)),
            t(
                c,
                "http://ex/segment",
                Term::Value(FlakeValue::String("Enterprise".to_string())),
            ),
            t(p, "http://ex/category", Term::Var(cat)),
            t(
                p,
                "http://ex/isCurrent",
                Term::Value(FlakeValue::Boolean(true)),
            ),
        ];
        if with_region {
            bgp.push(t(c, "http://ex/region", Term::Var(r)));
        }
        rewrite_patterns_for_r2rml(
            &bgp,
            "gs:main",
            &snapshot,
            Some(&mapping),
            &crate::r2rml::set_semantics::TableKeyEvidence::assume_keyed_by_subjects(&mapping),
            false,
            false,
        )
        .patterns
        .into_iter()
        .filter_map(|p| match p {
            Pattern::R2rml(rp) => Some(rp),
            _ => None,
        })
        .collect()
    }

    /// OVER-DECLINE GUARD (id=3717398030 refix): the rewrite folds a SOLE FK member into
    /// `object_var` too — the interior `?o :customer ?c` is emitted `object_var=Some(?c)`
    /// where `?c` IS the branch's next-hop join var. The `object_var` guard must NOT trip
    /// on that (declining it would swing from under- to OVER-declining and break the clean
    /// crt fuse). Built THROUGH the rewrite so the FK lands in `object_var` by
    /// construction; asserts the clean crt semi-join still FUSES. Stays green on the old
    /// star_bindings-only guard too — it is a regression guard, not a bug reproduction.
    #[tokio::test]
    async fn p3_semijoin_interior_fk_in_object_var_still_fuses() {
        use crate::var_registry::VarRegistry;
        use fluree_db_core::LedgerSnapshot;
        let mapping = crt_mapping(fluree_vocab::xsd::INTEGER);
        let pats = crt_rewritten(false);
        // The interior order pattern carries the customer FK in object_var (the real
        // single-member emission) — exactly the next-hop join var the guard must NOT
        // decline.
        assert!(
            pats.iter().any(|p| p.object_var == Some(VarId(3))),
            "the interior FK `?o :customer ?c` must fold into object_var: {pats:?}"
        );
        let refs: Vec<&R2rmlPattern> = pats.iter().collect();
        let provider = CrtProvider {
            mapping: Arc::clone(&mapping),
            batches: clean_batches(),
        };
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let ctx =
            ExecutionContext::new(&snapshot, &vars).with_r2rml_providers(&provider, &provider);
        let star = FusedR2rmlAggregateOperator::decompose_branching_star(&refs, &[VarId(12)], true)
            .expect("clean crt still decomposes with the FK in object_var");
        let op = crt_op();
        let resolved = op
            .resolve_branching_star_at_open(&ctx, mapping.as_ref(), star)
            .await
            .expect("resolve must not error");
        assert!(
            resolved.is_some(),
            "the clean crt semi-join (interior FK in object_var, a JOIN var) must still \
             FUSE — the object_var guard must not over-decline a next-hop FK"
        );
    }

    /// B2 (review id=3717398030): a semi-join CHAIN pattern whose var-object member is a
    /// LEAF (not its next-hop FK) must DECLINE the fuse — `build_semi_join_membership`
    /// never consults a bound object member, so it would silently drop the region
    /// existence requirement and OVER-ADMIT a null-region customer the generic BGP
    /// excludes. Built THROUGH the rewrite: `?c :segment "Enterprise" ; :region ?r` folds
    /// to `object_var=Some(?r)` (a SOLE var member, `star_bindings=[]`), so the guard MUST
    /// check `object_var` — the prior star_bindings-only guard (46534f669) was SILENT here
    /// and left the bug live (RED on that guard, GREEN after covering object_var). Paired
    /// with `p3_semijoin_interior_fk_in_object_var_still_fuses` for the over-decline side.
    #[tokio::test]
    async fn p3_semijoin_chain_var_object_member_declines() {
        use crate::var_registry::VarRegistry;
        use fluree_db_core::LedgerSnapshot;
        let mapping = crt_mapping(fluree_vocab::xsd::INTEGER);
        let pats = crt_rewritten(true);
        // The customer terminal carries the leaf `?r` in object_var (NOT a join var) —
        // the exact shape the star_bindings-only guard missed.
        assert!(
            pats.iter().any(|p| p.object_var == Some(VarId(30))),
            "the leaf member `?c :region ?r` must fold into object_var: {pats:?}"
        );
        let refs: Vec<&R2rmlPattern> = pats.iter().collect();
        let provider = CrtProvider {
            mapping: Arc::clone(&mapping),
            batches: clean_batches(),
        };
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let ctx =
            ExecutionContext::new(&snapshot, &vars).with_r2rml_providers(&provider, &provider);
        let star = FusedR2rmlAggregateOperator::decompose_branching_star(&refs, &[VarId(12)], true)
            .expect("the leaf var-object member does not change the join topology");
        let op = crt_op();
        let resolved = op
            .resolve_branching_star_at_open(&ctx, mapping.as_ref(), star)
            .await
            .expect("resolve must not error");
        assert!(
            resolved.is_none(),
            "a semi-join chain pattern whose object_var is a leaf var member must DECLINE \
             (the membership build cannot honor the region existence requirement); the \
             star_bindings-only guard was silent because the single member is in object_var"
        );
    }

    /// id=3717339904 (SCD-2 same-key/same-subject semi-join gap): when two semi-join
    /// dim rows share the join key AND mint the SAME subject but disagree on the
    /// constraint result (`passes_own`) or the next-hop FK, keep-min — which
    /// discriminates only by subject — would let SCAN ORDER decide membership, a
    /// non-deterministic ANSWER (the generic chained join materializes every version's
    /// triples; the fused keep-min tests ONE). This is exactly the SCD-2 shape P3
    /// targets. Two customers keyed 1000 both minting cust/1000, one Enterprise (passes)
    /// and one SMB (fails segment) → the fuse must DECLINE to the generic path. Pre-fix
    /// it kept whichever row the scan hit first and admitted (or excluded) key 1000
    /// accordingly.
    #[tokio::test]
    async fn p3_semijoin_same_key_same_subject_conflicting_constraint_declines() {
        use crate::var_registry::VarRegistry;
        use fluree_db_core::LedgerSnapshot;
        let mapping = crt_mapping(fluree_vocab::xsd::INTEGER);
        let mut batches = clean_batches();
        // Customer: TWO rows keyed 1000 (same join key → same subject cust/1000) with
        // DIFFERING segment — the SCD-2 collision. 1001/1002 unchanged.
        batches.insert(
            "customer".to_string(),
            vec![mk_batch(vec![
                icol(
                    "CUSTOMER_KEY",
                    1,
                    vec![Some(1000), Some(1000), Some(1001), Some(1002)],
                ),
                scol("SEGMENT", 2, vec!["Enterprise", "SMB", "Enterprise", "SMB"]),
            ])],
        );
        let pats = crt_patterns(); // standalone const-object segment form
        let refs: Vec<&R2rmlPattern> = pats.iter().collect();
        let provider = CrtProvider {
            mapping: Arc::clone(&mapping),
            batches,
        };
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let ctx =
            ExecutionContext::new(&snapshot, &vars).with_r2rml_providers(&provider, &provider);
        let star = FusedR2rmlAggregateOperator::decompose_branching_star(&refs, &[VarId(12)], true)
            .expect("crt_join_reorder must decompose");
        let op = crt_op();
        let resolved = op
            .resolve_branching_star_at_open(&ctx, mapping.as_ref(), star)
            .await
            .expect("resolve must not error");
        assert!(
            resolved.is_none(),
            "a same-key/same-subject SCD-2 collision with differing constraint results \
             must DECLINE (keep-min would let scan order decide the answer)"
        );
    }

    /// The semi-join build reads each level in no particular order, so whether it
    /// declines must not depend on the order a level's rows arrive in. `ORDER_KEY` 10
    /// is held by three `order_t` rows: `order/o10` (customer 1000, Enterprise) and two
    /// rows minting a second subject that disagree on the customer (1000 vs 1002). A
    /// key minting two subjects joins a fact row to each (#1583), which a membership
    /// set cannot count, so the fuse declines to the generic path in every arrival
    /// order, whichever subject sorts first (`o50` after `o10`, `o05` before it), and
    /// so it does when the second subject's rows agree with `o10`'s on everything
    /// else. Only rows all alike, as in the clean fixture, fuse.
    #[tokio::test]
    async fn p3_semijoin_decline_does_not_depend_on_row_order() {
        use crate::var_registry::VarRegistry;
        use fluree_db_core::LedgerSnapshot;
        fn order_t(rows: &[(&str, i64, i64)]) -> ColumnBatch {
            mk_batch(vec![
                scol("OID", 1, rows.iter().map(|r| r.0).collect()),
                icol("ORDER_KEY", 2, rows.iter().map(|r| Some(r.1)).collect()),
                icol("CUSTOMER_KEY", 3, rows.iter().map(|r| Some(r.2)).collect()),
            ])
        }
        async fn fuses(batches: std::collections::HashMap<String, Vec<ColumnBatch>>) -> bool {
            let mapping = crt_mapping(fluree_vocab::xsd::INTEGER);
            let pats = crt_patterns();
            let refs: Vec<&R2rmlPattern> = pats.iter().collect();
            let provider = CrtProvider {
                mapping: Arc::clone(&mapping),
                batches,
            };
            let snapshot = LedgerSnapshot::genesis("test:main");
            let vars = VarRegistry::new();
            let ctx =
                ExecutionContext::new(&snapshot, &vars).with_r2rml_providers(&provider, &provider);
            let star =
                FusedR2rmlAggregateOperator::decompose_branching_star(&refs, &[VarId(12)], true)
                    .expect("crt_join_reorder must decompose");
            crt_op()
                .resolve_branching_star_at_open(&ctx, mapping.as_ref(), star)
                .await
                .expect("resolve must not error")
                .is_some()
        }
        let others = [("o11", 11, 1000), ("o12", 12, 1001), ("o13", 13, 1002)];
        let orders_of = |key10: [(&'static str, i64, i64); 3]| {
            let mut runs = Vec::new();
            for perm in [
                [0, 1, 2],
                [0, 2, 1],
                [1, 0, 2],
                [1, 2, 0],
                [2, 0, 1],
                [2, 1, 0],
            ] {
                let rows: Vec<(&str, i64, i64)> = perm
                    .iter()
                    .map(|&i| key10[i])
                    .chain(others.iter().copied())
                    .collect();
                runs.push(vec![order_t(&rows)]);
                runs.push(rows.iter().map(|r| order_t(&[*r])).collect());
            }
            runs
        };

        for (label, key10) in [
            (
                "second subject after o10",
                [("o50", 10, 1000), ("o50", 10, 1002), ("o10", 10, 1000)],
            ),
            (
                "second subject before o10",
                [("o05", 10, 1000), ("o05", 10, 1002), ("o10", 10, 1000)],
            ),
            (
                "second subject agreeing on the customer",
                [("o50", 10, 1000), ("o50", 10, 1000), ("o10", 10, 1000)],
            ),
        ] {
            for order_batches in orders_of(key10) {
                let mut batches = clean_batches();
                batches.insert("order_t".to_string(), order_batches);
                assert!(
                    !fuses(batches).await,
                    "{label}: a key minting two subjects declines in every order"
                );
            }
        }
        // The same three rows, all alike, fuse in every order.
        for order_batches in orders_of([("o10", 10, 1000), ("o10", 10, 1000), ("o10", 10, 1000)]) {
            let mut batches = clean_batches();
            batches.insert("order_t".to_string(), order_batches);
            assert!(fuses(batches).await, "identical rows are one row");
        }
    }

    /// A dimension or semi-join level read folds into a map or set whose contents do
    /// not depend on read order, so it asks for no order; the fact scan keeps the
    /// order the operator owes. Covers the semi-join levels (`customer`, `order_t`),
    /// the group-key terminal dimension (`product`) and a single-table ref group key's
    /// parent (`customer` under `order_customer_mapping`).
    #[tokio::test]
    async fn dimension_reads_ask_for_no_order() {
        use crate::r2rml::ScanOrder;
        use crate::seed::EmptyOperator;
        use crate::var_registry::VarRegistry;
        use fluree_db_core::LedgerSnapshot;

        #[derive(Debug)]
        struct Recorder<'p> {
            inner: &'p CrtProvider,
            reads: std::sync::Mutex<Vec<(String, Option<ScanOrder>)>>,
        }
        #[async_trait]
        impl crate::r2rml::R2rmlProvider for Recorder<'_> {
            async fn has_r2rml_mapping(&self, gs: &str) -> crate::error::Result<bool> {
                self.inner.has_r2rml_mapping(gs).await
            }
            async fn compiled_mapping(
                &self,
                gs: &str,
                t: Option<i64>,
            ) -> Result<Arc<CompiledR2rmlMapping>> {
                self.inner.compiled_mapping(gs, t).await
            }
        }
        #[async_trait]
        impl crate::r2rml::R2rmlTableProvider for Recorder<'_> {
            async fn scan_table(
                &self,
                gs: &str,
                table: &str,
                p: &[String],
                f: &[crate::r2rml::ScanFilter],
                tk: Option<&crate::r2rml::ScanTopK>,
                t: Option<i64>,
            ) -> Result<crate::r2rml::ColumnBatchStream> {
                self.reads.lock().unwrap().push((table.to_string(), None));
                self.inner.scan_table(gs, table, p, f, tk, t).await
            }
            async fn scan_table_ordered(
                &self,
                gs: &str,
                table: &str,
                p: &[String],
                f: &[crate::r2rml::ScanFilter],
                tk: Option<&crate::r2rml::ScanTopK>,
                t: Option<i64>,
                order: ScanOrder,
                _memory: &fluree_db_core::QueryCancellation,
            ) -> Result<crate::r2rml::ColumnBatchStream> {
                self.reads
                    .lock()
                    .unwrap()
                    .push((table.to_string(), Some(order)));
                self.inner.scan_table(gs, table, p, f, tk, t).await
            }
        }
        fn orders_of(reads: &[(String, Option<ScanOrder>)], table: &str) -> Vec<Option<ScanOrder>> {
            reads
                .iter()
                .filter(|(t, _)| t == table)
                .map(|(_, o)| *o)
                .collect()
        }
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();

        // The branching star: semi-join levels and the group-key dimension.
        let mapping = crt_mapping(fluree_vocab::xsd::INTEGER);
        let inner = CrtProvider {
            mapping: Arc::clone(&mapping),
            batches: clean_batches(),
        };
        let recorder = Recorder {
            inner: &inner,
            reads: std::sync::Mutex::new(Vec::new()),
        };
        let ctx =
            ExecutionContext::new(&snapshot, &vars).with_r2rml_providers(&recorder, &recorder);
        let pats = crt_patterns();
        let refs: Vec<&R2rmlPattern> = pats.iter().collect();
        let star = FusedR2rmlAggregateOperator::decompose_branching_star(&refs, &[VarId(12)], true)
            .expect("crt_join_reorder must decompose");
        let mut op = crt_op();
        op.resolved = Some(
            op.resolve_branching_star_at_open(&ctx, mapping.as_ref(), star)
                .await
                .expect("resolve must not error")
                .expect("crt_join_reorder must fuse"),
        );
        while op.next_batch(&ctx).await.expect("next_batch").is_some() {}
        let reads = recorder.reads.lock().unwrap().clone();
        for table in ["customer", "order_t", "product"] {
            assert_eq!(
                orders_of(&reads, table),
                vec![Some(ScanOrder::Any)],
                "{table}: {reads:?}"
            );
        }
        assert_eq!(
            orders_of(&reads, "order_line"),
            vec![Some(ScanOrder::Deterministic)],
            "the fact scan keeps its order: {reads:?}"
        );

        // A single-table GROUP BY on a reference: its parent's FK -> IRI map.
        let mapping = order_customer_mapping("http://ex/cust/{CID}");
        let mut batches = std::collections::HashMap::new();
        batches.insert(
            "order".to_string(),
            vec![mk_batch(vec![
                icol("OID", 1, vec![Some(1), Some(2), Some(3)]),
                icol("CFK", 2, vec![Some(7), Some(8), Some(7)]),
            ])],
        );
        batches.insert(
            "customer".to_string(),
            vec![mk_batch(vec![icol("CID", 1, vec![Some(7), Some(8)])])],
        );
        let inner = CrtProvider {
            mapping: Arc::clone(&mapping),
            batches,
        };
        let recorder = Recorder {
            inner: &inner,
            reads: std::sync::Mutex::new(Vec::new()),
        };
        let ctx =
            ExecutionContext::new(&snapshot, &vars).with_r2rml_providers(&recorder, &recorder);
        let (o, c, cnt) = (VarId(0), VarId(1), VarId(20));
        let mut fact = R2rmlPattern::new("gs", o, Some(c));
        fact.triples_map_iri = Some("#Order".to_string());
        fact.predicate_filter = Some("http://ex/custRef".to_string());
        let plan = FusedAggregatePlan {
            graph_iri: Arc::from("gs"),
            inner_patterns: vec![Pattern::R2rml(fact)],
            filter: None,
            agg_binds: vec![],
            group_by: vec![c],
            aggregates: vec![(cnt, AggregateFn::CountAll)],
        };
        let mut op = FusedR2rmlAggregateOperator::new(plan, Box::new(EmptyOperator::new()));
        op.open(&ctx).await.expect("open");
        let mut groups = 0;
        while let Some(batch) = op.next_batch(&ctx).await.expect("next_batch") {
            groups += batch.column(c).map(<[Binding]>::len).unwrap_or(0);
        }
        assert_eq!(groups, 2, "one group per customer");
        let reads = recorder.reads.lock().unwrap().clone();
        assert_eq!(
            orders_of(&reads, "customer"),
            vec![Some(ScanOrder::Any)],
            "the reference's parent: {reads:?}"
        );
        assert_eq!(
            orders_of(&reads, "order"),
            vec![Some(ScanOrder::Deterministic)],
            "the fact scan keeps its order: {reads:?}"
        );
    }

    /// (a′) VALUE-IDENTITY, Dec i128 path: the same shape with an xsd:decimal measure
    /// folds through the exact i128 → BigDecimal accumulator. Quantities 5.25, 7.25,
    /// 3.50 (scale 2). Widgets = 5.25 + 7.25 = 12.50; Gadgets = 3.50. The reference is
    /// the SAME `Acc::Exact` finalize the fold uses, so this pins the exact-decimal
    /// binding bit for bit.
    #[tokio::test]
    async fn p3_crt_join_reorder_value_identity_decimal() {
        let mut b = clean_batches();
        // Replace QTY with a scale-2 decimal column; keep the same rows.
        b.insert(
            "order_line".to_string(),
            vec![mk_batch(vec![
                icol("OLID", 1, vec![Some(1), Some(2), Some(3), Some(4), Some(5)]),
                icol(
                    "ORDER_KEY",
                    2,
                    vec![Some(10), Some(11), Some(12), Some(13), Some(10)],
                ),
                icol(
                    "PRODUCT_KEY",
                    3,
                    vec![Some(100), Some(100), Some(200), Some(100), Some(300)],
                ),
                (
                    field(
                        "QTY",
                        4,
                        FieldType::Decimal {
                            precision: 12,
                            scale: 2,
                        },
                    ),
                    Column::Decimal {
                        values: vec![Some(525), Some(725), Some(350), Some(900), Some(200)],
                        precision: 12,
                        scale: 2,
                    },
                ),
            ])],
        );
        // `finalize_sum` only branches on count==0 (→ integer 0) vs >0; the exact
        // value is independent of count for SUM, so any positive count reproduces the
        // fold's decimal binding bit for bit.
        let dec = |unscaled: i128| {
            Acc::Exact {
                sum: unscaled,
                scale: 2,
                decimal: true,
                count: 1,
                is_avg: false,
            }
            .finalize()
        };
        let out = run_crt(crt_mapping(fluree_vocab::xsd::DECIMAL), b).await;
        assert_eq!(
            out,
            vec![
                ("Gadgets".to_string(), dec(350)),  // 3.50
                ("Widgets".to_string(), dec(1250)), // 5.25 + 7.25 = 12.50
            ],
            "fused decimal SUM must be byte-identical to the exact i128 → BigDecimal finalize"
        );
    }

    /// OUTPUT-BOUNDING: a high-cardinality GROUP BY (> OUTPUT_BOUND_ROWS groups) emits
    /// in bounded chunks with the switch ON — multiple batches, each ≤ the bound, whose
    /// union is the full result — and in a SINGLE batch with the switch OFF (the
    /// byte-identical pre-bounding path). Same total either way. Single-table ref-IRI
    /// GROUP BY (one order per customer → one group per customer).
    #[tokio::test]
    async fn p3_output_bounding_chunks_high_card_and_off_single_batch() {
        use crate::seed::EmptyOperator;
        use crate::var_registry::VarRegistry;
        use fluree_db_core::LedgerSnapshot;
        let n: i64 = OUTPUT_BOUND_ROWS as i64 + 500; // spills past one chunk
        let mapping = order_customer_mapping("http://ex/cust/{CID}");
        let mut b = std::collections::HashMap::new();
        b.insert(
            "order".to_string(),
            vec![mk_batch(vec![
                icol("OID", 1, (0..n).map(Some).collect()),
                icol("CFK", 2, (0..n).map(Some).collect()),
            ])],
        );
        b.insert(
            "customer".to_string(),
            vec![mk_batch(vec![icol("CID", 1, (0..n).map(Some).collect())])],
        );
        let (o, c, cnt) = (VarId(0), VarId(1), VarId(20));
        let build_op = || {
            let mut fact = R2rmlPattern::new("gs", o, Some(c));
            fact.triples_map_iri = Some("#Order".to_string());
            fact.predicate_filter = Some("http://ex/custRef".to_string());
            let plan = FusedAggregatePlan {
                graph_iri: Arc::from("gs"),
                inner_patterns: vec![Pattern::R2rml(fact)],
                filter: None,
                agg_binds: vec![],
                group_by: vec![c],
                aggregates: vec![(cnt, AggregateFn::CountAll)],
            };
            FusedR2rmlAggregateOperator::new(plan, Box::new(EmptyOperator::new()))
        };
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();

        // ON: multiple bounded chunks, each ≤ the bound, union == full result.
        // id=3717339910: flip the switch by SETTING THE FIELD, never process env.
        let prov_on = CrtProvider {
            mapping: Arc::clone(&mapping),
            batches: b.clone(),
        };
        let ctx_on =
            ExecutionContext::new(&snapshot, &vars).with_r2rml_providers(&prov_on, &prov_on);
        let mut op_on = build_op();
        op_on.output_bound = true;
        op_on.open(&ctx_on).await.expect("open");
        let (mut nbatch_on, mut total_on, mut max_chunk) = (0usize, 0usize, 0usize);
        while let Some(batch) = op_on.next_batch(&ctx_on).await.expect("next_batch") {
            let rows = batch.column(c).map(<[Binding]>::len).unwrap_or(0);
            nbatch_on += 1;
            total_on += rows;
            max_chunk = max_chunk.max(rows);
        }
        assert!(
            nbatch_on > 1,
            "ON must chunk a >{OUTPUT_BOUND_ROWS}-group rollup into multiple batches (got {nbatch_on})"
        );
        assert!(
            max_chunk <= OUTPUT_BOUND_ROWS,
            "each output chunk must be ≤ OUTPUT_BOUND_ROWS (got {max_chunk})"
        );
        assert_eq!(
            total_on, n as usize,
            "ON must emit every group exactly once"
        );

        // OFF: exactly one batch (byte-identical pre-bounding emission), same total.
        let prov_off = CrtProvider {
            mapping: Arc::clone(&mapping),
            batches: b,
        };
        let ctx_off =
            ExecutionContext::new(&snapshot, &vars).with_r2rml_providers(&prov_off, &prov_off);
        let mut op_off = build_op();
        op_off.output_bound = false;
        op_off.open(&ctx_off).await.expect("open");
        let (mut nbatch_off, mut total_off) = (0usize, 0usize);
        while let Some(batch) = op_off.next_batch(&ctx_off).await.expect("next_batch") {
            nbatch_off += 1;
            total_off += batch.column(c).map(<[Binding]>::len).unwrap_or(0);
        }
        assert_eq!(nbatch_off, 1, "OFF emits a single batch");
        assert_eq!(
            total_off, n as usize,
            "OFF must emit every group exactly once"
        );
    }

    /// (b) A semi-join key minting two subjects declines: ORDER_KEY=1 on two Order rows
    /// with distinct subjects joins the order line to both on the generic path (#1583),
    /// and a membership set counts the line once whatever the subjects' constraints say,
    /// so the fold declines. Both subjects on the Enterprise customer is the case only
    /// the subject check catches (the generic answer is Widgets=100, a set's 50); the
    /// others differ in the next hop too. A key minting ONE subject on identical rows
    /// folds.
    #[tokio::test]
    async fn p3_crt_join_reorder_declines_a_semi_join_key_minting_two_subjects() {
        let batches = |oids: [&str; 2], customers: [i64; 2]| {
            let mut m = std::collections::HashMap::new();
            m.insert(
                "order_line".to_string(),
                vec![mk_batch(vec![
                    icol("OLID", 1, vec![Some(1)]),
                    icol("ORDER_KEY", 2, vec![Some(1)]),
                    icol("PRODUCT_KEY", 3, vec![Some(100)]),
                    icol("QTY", 4, vec![Some(50)]),
                ])],
            );
            m.insert(
                "order_t".to_string(),
                vec![mk_batch(vec![
                    scol("OID", 1, oids.to_vec()),
                    icol("ORDER_KEY", 2, vec![Some(1), Some(1)]),
                    icol(
                        "CUSTOMER_KEY",
                        3,
                        customers.iter().map(|c| Some(*c)).collect(),
                    ),
                ])],
            );
            m.insert(
                "customer".to_string(),
                vec![mk_batch(vec![
                    icol("CUSTOMER_KEY", 1, vec![Some(100), Some(200)]),
                    scol("SEGMENT", 2, vec!["Enterprise", "SMB"]),
                ])],
            );
            m.insert(
                "product".to_string(),
                vec![mk_batch(vec![
                    icol("PRODUCT_KEY", 1, vec![Some(100)]),
                    scol("CATEGORY", 2, vec!["Widgets"]),
                    bcol("IS_CURRENT", 3, vec![Some(true)]),
                ])],
            );
            m
        };
        for customers in [[100, 100], [200, 100], [100, 200]] {
            assert!(
                try_crt(
                    crt_mapping(fluree_vocab::xsd::INTEGER),
                    batches(["a", "b"], customers)
                )
                .await
                .is_none(),
                "a semi-join key minting two subjects must decline ({customers:?})"
            );
        }
        let out = run_crt(
            crt_mapping(fluree_vocab::xsd::INTEGER),
            batches(["a", "a"], [100, 100]),
        )
        .await;
        assert_eq!(
            out,
            vec![("Widgets".to_string(), long_sum(50))],
            "a key minting one Enterprise subject on identical rows folds"
        );
    }

    /// (c) BUDGET: the SEMI-JOIN membership build is charged via `record_alloc` and
    /// checkpoints per batch, so an oversized branch aborts typed
    /// (`MemoryBudgetExceeded`, 507) instead of OOMing. A tiny pinned budget + a
    /// multi-batch terminal dim trips it inside `build_semi_join_membership`.
    #[tokio::test]
    async fn p3_crt_join_reorder_budget_exceeded_fails_typed() {
        use crate::var_registry::VarRegistry;
        use fluree_db_core::{LedgerSnapshot, QueryCancellation};
        let mapping = crt_mapping(fluree_vocab::xsd::INTEGER);
        let mut m = std::collections::HashMap::new();
        // Terminal Customer dim served as TWO batches: batch 1 charges the running
        // total past the budget, batch 2's checkpoint aborts.
        m.insert(
            "customer".to_string(),
            vec![
                mk_batch(vec![
                    icol("CUSTOMER_KEY", 1, vec![Some(1000), Some(1001)]),
                    scol("SEGMENT", 2, vec!["Enterprise", "Enterprise"]),
                ]),
                mk_batch(vec![
                    icol("CUSTOMER_KEY", 1, vec![Some(1002), Some(1003)]),
                    scol("SEGMENT", 2, vec!["Enterprise", "Enterprise"]),
                ]),
            ],
        );
        let pats = crt_patterns();
        let refs: Vec<&R2rmlPattern> = pats.iter().collect();
        let provider = CrtProvider {
            mapping: Arc::clone(&mapping),
            batches: m,
        };
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let cancel = QueryCancellation::new();
        cancel.set_memory_limit(64); // < GROUP_EST_BYTES → the first batch's charge trips
        let ctx = ExecutionContext::new(&snapshot, &vars)
            .with_r2rml_providers(&provider, &provider)
            .with_cancellation(cancel);
        let star = FusedR2rmlAggregateOperator::decompose_branching_star(&refs, &[VarId(12)], true)
            .expect("decompose");
        match crt_op()
            .resolve_branching_star_at_open(&ctx, mapping.as_ref(), star)
            .await
        {
            Err(QueryError::MemoryBudgetExceeded { .. }) => {}
            Err(other) => panic!("expected MemoryBudgetExceeded, got a different error: {other:?}"),
            Ok(_) => panic!("an over-budget semi-join build must fail typed, not succeed/OOM"),
        }
    }

    /// (d) SWITCH: the `multifact` operator field (defaulted from
    /// `FLUREE_FUSED_R2RML_MULTIFACT`) disables the whole branching path, so
    /// `resolve_join_at_open` DECLINES the star (Ok(None) → the pre-P3 fallback,
    /// byte-identical); on FUSES it. id=3717339910: the switch is now an operator FIELD
    /// the test sets directly, never process env — so this can no longer race a parallel
    /// test thread's env read (the UB the cfg(test) uncached read + set_var carried).
    #[tokio::test]
    async fn p3_multifact_switch_gates_the_branching_path() {
        use crate::var_registry::VarRegistry;
        use fluree_db_core::LedgerSnapshot;
        let mapping = crt_mapping(fluree_vocab::xsd::INTEGER);
        let pats = crt_patterns();
        let refs: Vec<&R2rmlPattern> = pats.iter().collect();
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();

        // OFF → decline (Ok(None)).
        let provider_off = CrtProvider {
            mapping: Arc::clone(&mapping),
            batches: std::collections::HashMap::new(),
        };
        let ctx_off = ExecutionContext::new(&snapshot, &vars)
            .with_r2rml_providers(&provider_off, &provider_off);
        let mut op_off = crt_op();
        op_off.multifact = false;
        let off = op_off
            .resolve_join_at_open(&ctx_off, &refs, mapping.as_ref())
            .await
            .expect("resolve must not error");
        assert!(
            off.is_none(),
            "switch OFF must DECLINE the branching star (pre-P3 byte-identical path)"
        );

        // ON (the same shape + a valid fixture) → fuse (Ok(Some)).
        let provider_on = CrtProvider {
            mapping: Arc::clone(&mapping),
            batches: clean_batches(),
        };
        let ctx_on = ExecutionContext::new(&snapshot, &vars)
            .with_r2rml_providers(&provider_on, &provider_on);
        let mut op_on = crt_op();
        op_on.multifact = true;
        let on = op_on
            .resolve_join_at_open(&ctx_on, &refs, mapping.as_ref())
            .await
            .expect("resolve must not error");
        assert!(
            on.is_some(),
            "switch ON must FUSE the branching star (contrast proving the gate controls it)"
        );
    }

    // ===================================================================
    // S1: K≥2 SEMI-JOIN branches (the multi-filter BI shape). A support-ticket
    // rollup with ONE group-key branch (product→category) and TWO semi-join
    // branches (customer[segment="Enterprise"] AND agent→employee[department=
    // "Support"]). SupportTicket is the only ≥3-FK fact in the SF01 schema —
    // OrderLine has just {order, product}, so a supplier branch there would
    // COLLIDE with the product group-key branch (branches must be disjoint).
    // ===================================================================

    /// S1 mapping: SupportTicket(fact) `--product-->` Product (group-key branch,
    /// category + isCurrent), `--customer-->` Customer (semi-join, segment), and
    /// `--agent-->` Employee (semi-join, department). Employee's SUBJECT is keyed on a
    /// surrogate `AID`, NOT the join key `EMPLOYEE_KEY`, so a duplicate EMPLOYEE_KEY can
    /// carry two distinct subjects — the keep-min discriminator for the NEW (2nd)
    /// semi-join membership site. The measure datatype is caller-chosen (integer /
    /// decimal) to cover both the Long and the exact-i128 folds in the K≥2 shape.
    fn s1_mapping(qty_dt: &str) -> Arc<CompiledR2rmlMapping> {
        use fluree_db_r2rml::mapping::PredicateMap;
        use fluree_vocab::xsd;
        Arc::new(crate::r2rml::set_semantics::keyed_by_subjects(vec![
            TriplesMap::new("#Ticket", "ticket")
                .with_subject_template("http://ex/t/{TID}")
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/quantity"),
                    object_map: ObjectMap::column_typed("QTY", qty_dt),
                })
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/product"),
                    object_map: ObjectMap::RefObjectMap(RefObjectMap::new(
                        "#Product",
                        "PRODUCT_KEY",
                        "PRODUCT_KEY",
                    )),
                })
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/customer"),
                    object_map: ObjectMap::RefObjectMap(RefObjectMap::new(
                        "#Customer",
                        "CUSTOMER_KEY",
                        "CUSTOMER_KEY",
                    )),
                })
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/agent"),
                    object_map: ObjectMap::RefObjectMap(RefObjectMap::new(
                        "#Employee",
                        "AGENT_KEY",
                        "EMPLOYEE_KEY",
                    )),
                }),
            TriplesMap::new("#Product", "product")
                .with_subject_template("http://ex/prod/{PRODUCT_KEY}")
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/category"),
                    object_map: ObjectMap::column("CATEGORY"),
                })
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/isCurrent"),
                    object_map: ObjectMap::column_typed("IS_CURRENT", xsd::BOOLEAN),
                }),
            TriplesMap::new("#Customer", "customer")
                .with_subject_template("http://ex/cust/{CUSTOMER_KEY}")
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/segment"),
                    object_map: ObjectMap::column("SEGMENT"),
                }),
            TriplesMap::new("#Employee", "employee")
                .with_subject_template("http://ex/emp/{AID}")
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/department"),
                    object_map: ObjectMap::column("DEPARTMENT"),
                }),
        ]))
    }

    /// The S1 BGP as rewritten R2rml leaf patterns: fact `?t(0)` {quantity=?q(10),
    /// product=?p(2), customer=?c(3), agent=?a(4)}; `?p(2)` {category=?cat(12)}
    /// [isCurrent=true]; `?c(3)` [segment="Enterprise"]; `?a(4)` [department="Support"].
    /// Each semi-join terminal's constraint is the STANDALONE const-object scan
    /// (`predicate_filter` + `object_constant`) — the emittable filter-only-dim form. The
    /// folded `star_constraints` form only occurs WITH a var-object member, which on a
    /// semi-join terminal is a leaf that DECLINES; the real object_var shape (and the K=1
    /// decline/over-decline) is covered faithfully by `crt_rewritten` + the object_var
    /// tests. (The removed `seg_star`/`dept_star=true` arms hand-built `star_constraints`
    /// with an empty `object_var`/`star_bindings` — a shape the rewrite never emits,
    /// id=3717398038.)
    fn s1_patterns() -> [R2rmlPattern; 4] {
        let (t, p, c, a) = (VarId(0), VarId(2), VarId(3), VarId(4));
        let (qty, cat) = (VarId(10), VarId(12));
        let mut tp = R2rmlPattern::new("gs", t, None);
        tp.triples_map_iri = Some("#Ticket".into());
        tp.star_bindings = vec![
            ("http://ex/quantity".into(), qty),
            ("http://ex/product".into(), p),
            ("http://ex/customer".into(), c),
            ("http://ex/agent".into(), a),
        ];
        let mut pp = R2rmlPattern::new("gs", p, None);
        pp.triples_map_iri = Some("#Product".into());
        pp.star_bindings = vec![("http://ex/category".into(), cat)];
        pp.star_constraints = vec![(
            "http://ex/isCurrent".into(),
            crate::r2rml::ObjectConstant::Scalar(crate::r2rml::ScanValue::Bool(true)),
        )];
        let seg =
            crate::r2rml::ObjectConstant::Scalar(crate::r2rml::ScanValue::Str("Enterprise".into()));
        let mut cp = R2rmlPattern::new("gs", c, None);
        cp.triples_map_iri = Some("#Customer".into());
        cp.predicate_filter = Some("http://ex/segment".into());
        cp.object_constant = Some(seg);
        let dept =
            crate::r2rml::ObjectConstant::Scalar(crate::r2rml::ScanValue::Str("Support".into()));
        let mut ap = R2rmlPattern::new("gs", a, None);
        ap.triples_map_iri = Some("#Employee".into());
        ap.predicate_filter = Some("http://ex/department".into());
        ap.object_constant = Some(dept);
        [tp, pp, cp, ap]
    }

    fn s1_op() -> FusedR2rmlAggregateOperator {
        use crate::ir::grouping::InputSemantics;
        use crate::seed::EmptyOperator;
        let (qty, cat, u) = (VarId(10), VarId(12), VarId(20));
        let plan = FusedAggregatePlan {
            graph_iri: Arc::from("gs"),
            inner_patterns: vec![],
            filter: None,
            agg_binds: vec![],
            group_by: vec![cat],
            aggregates: vec![(u, AggregateFn::Sum(qty, InputSemantics::List))],
        };
        FusedR2rmlAggregateOperator::new(plan, Box::new(EmptyOperator::new()))
    }

    /// PERF MICROBENCH (id=3717398040): isolate the per-row FK-PROBE allocation the
    /// borrowed-scratch fix (d6eaa782c) removes — the cost cq027 (single-table, 0 semi-joins,
    /// 1 resolver) structurally CANNOT observe but the s1 pair (K=2 semi-joins + 1 resolver =
    /// K+R=3 probes/row) does. Times the OLD fresh-`Vec` probe (`get_join_key_from_batch` +
    /// `HashSet::contains(&vec)` / `HashMap::get(&vec)`) against the NEW borrowed-scratch probe
    /// (`fill_join_key_from_batch` + `.contains(scratch.as_slice())` / `.get(scratch.as_slice())`)
    /// over a representative fact batch, both paths reading the SAME columns and probing the
    /// SAME sets — so the delta is precisely the per-row `Vec` alloc/free the fix eliminates
    /// (the component `String`s are allocated by BOTH paths; only the `Vec` differs). Ignored;
    /// run in release for meaningful numbers:
    /// `cargo test -p fluree-db-query --release fk_probe_alloc -- --ignored --nocapture`.
    #[test]
    #[ignore = "perf microbench; run explicitly with --release --nocapture"]
    fn fk_probe_alloc_microbench() {
        use std::time::Instant;
        let rows = 300_000usize;
        // 3 single-column FKs: 2 semi-join membership probes + 1 group-resolver probe per row.
        let batch = mk_batch(vec![
            icol(
                "CUSTOMER_KEY",
                1,
                (0..rows as i64).map(|i| Some(i % 5000)).collect(),
            ),
            icol(
                "AGENT_KEY",
                2,
                (0..rows as i64).map(|i| Some(i % 500)).collect(),
            ),
            icol(
                "PRODUCT_KEY",
                3,
                (0..rows as i64).map(|i| Some(i % 1000)).collect(),
            ),
        ]);
        let cust_cols = vec!["CUSTOMER_KEY".to_string()];
        let agent_cols = vec!["AGENT_KEY".to_string()];
        let prod_cols = vec!["PRODUCT_KEY".to_string()];
        let cust_set: std::collections::HashSet<Vec<String>> =
            (0..5000i64).map(|i| vec![i.to_string()]).collect();
        let agent_set: std::collections::HashSet<Vec<String>> =
            (0..500i64).map(|i| vec![i.to_string()]).collect();
        let prod_map: std::collections::HashMap<Vec<String>, Vec<GKey>> = (0..1000i64)
            .map(|i| (vec![i.to_string()], vec![GKey::Str(format!("p{i}"))]))
            .collect();

        // OLD: a fresh owned `Vec<String>` per probe.
        let t0 = Instant::now();
        let mut old_hits = 0usize;
        for row in 0..rows {
            if let Some(k) = get_join_key_from_batch(&cust_cols, &batch, row) {
                old_hits += cust_set.contains(&k) as usize;
            }
            if let Some(k) = get_join_key_from_batch(&agent_cols, &batch, row) {
                old_hits += agent_set.contains(&k) as usize;
            }
            if let Some(k) = get_join_key_from_batch(&prod_cols, &batch, row) {
                old_hits += prod_map.contains_key(&k) as usize;
            }
        }
        let old = t0.elapsed();

        // NEW: one reused scratch buffer, probed by borrowed slice.
        let t1 = Instant::now();
        let mut new_hits = 0usize;
        let mut scratch: Vec<String> = Vec::new();
        for row in 0..rows {
            if fill_join_key_from_batch(&cust_cols, &batch, row, &mut scratch) {
                new_hits += cust_set.contains(scratch.as_slice()) as usize;
            }
            if fill_join_key_from_batch(&agent_cols, &batch, row, &mut scratch) {
                new_hits += agent_set.contains(scratch.as_slice()) as usize;
            }
            if fill_join_key_from_batch(&prod_cols, &batch, row, &mut scratch) {
                new_hits += prod_map.contains_key(scratch.as_slice()) as usize;
            }
        }
        let new = t1.elapsed();

        assert_eq!(
            old_hits, new_hits,
            "both probe paths must be answer-identical"
        );
        let probes = (rows * 3) as f64;
        let (o_ns, n_ns) = (old.as_nanos() as f64, new.as_nanos() as f64);
        eprintln!(
            "FK-probe alloc microbench: {rows} rows x 3 probes = {} probes",
            rows * 3
        );
        eprintln!(
            "  OLD fresh-Vec:        {old:?}  ({:.1} ns/probe)",
            o_ns / probes
        );
        eprintln!(
            "  NEW borrowed-scratch: {new:?}  ({:.1} ns/probe)",
            n_ns / probes
        );
        eprintln!(
            "  SAVED (Vec alloc share): {:?}  ({:.1} ns/probe, {:.0}% of OLD)",
            old.saturating_sub(new),
            (o_ns - n_ns) / probes,
            100.0 * (o_ns - n_ns) / o_ns.max(1.0)
        );
    }

    /// Resolve + fold an S1 fixture through the branching-star path
    /// (`decompose_branching_star` + `resolve_branching_star_at_open`, called directly),
    /// returning `(category, SUM)` sorted by category. Passes `gen_enabled=true` to
    /// decompose so the K≥2 shape admits; no process env / no lock (the GEN switch is an
    /// operator-level bool now). Panics if the shape does not FUSE.
    async fn run_s1(
        mapping: Arc<CompiledR2rmlMapping>,
        batches: std::collections::HashMap<String, Vec<ColumnBatch>>,
    ) -> Vec<(String, Binding)> {
        try_s1(mapping, batches)
            .await
            .expect("S1 K=2 shape must FUSE (not decline)")
    }

    /// [`run_s1`], or `None` when the branching-star path declines.
    async fn try_s1(
        mapping: Arc<CompiledR2rmlMapping>,
        batches: std::collections::HashMap<String, Vec<ColumnBatch>>,
    ) -> Option<Vec<(String, Binding)>> {
        use crate::var_registry::VarRegistry;
        use fluree_db_core::LedgerSnapshot;
        let pats = s1_patterns();
        let refs: Vec<&R2rmlPattern> = pats.iter().collect();
        let star = FusedR2rmlAggregateOperator::decompose_branching_star(&refs, &[VarId(12)], true)
            .expect("S1 K=2 shape must decompose (GEN on)");
        let provider = CrtProvider {
            mapping: Arc::clone(&mapping),
            batches,
        };
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let ctx =
            ExecutionContext::new(&snapshot, &vars).with_r2rml_providers(&provider, &provider);
        let mut op = s1_op();
        let resolved = op
            .resolve_branching_star_at_open(&ctx, mapping.as_ref(), star)
            .await
            .expect("resolve must not error")?;
        op.resolved = Some(resolved);
        let (cat, u) = (VarId(12), VarId(20));
        let mut out = Vec::new();
        while let Some(batch) = op.next_batch(&ctx).await.expect("next_batch") {
            let n = batch.column(cat).map(<[Binding]>::len).unwrap_or(0);
            for row in 0..n {
                let c = match batch.get(row, cat).expect("cat binding") {
                    Binding::Lit {
                        val: FlakeValue::String(s),
                        ..
                    } => s.clone(),
                    other => panic!("category key must be an xsd:string literal, got {other:?}"),
                };
                out.push((c, batch.get(row, u).expect("sum binding").clone()));
            }
        }
        out.sort_by(|a, b| a.0.cmp(&b.0));
        Some(out)
    }

    /// Clean (unique-key) S1 fixture. Six tickets; the answer keeps only rows passing
    /// BOTH semi-joins AND the group-key dim constraint:
    ///  T1 Widgets/Ent/Support qty5 ✓, T2 Widgets/Ent/Support qty7 ✓,
    ///  T3 Gadgets/Ent/Support qty3 ✓, T4 Widgets/SMB/Support qty9 ✗ (customer),
    ///  T5 Widgets/Ent/Sales qty11 ✗ (agent — the 2nd semi-join),
    ///  T6 non-current/Ent/Support qty13 ✗ (product group-key dim constraint).
    /// ⇒ Widgets=12, Gadgets=3.
    fn s1_clean_batches() -> std::collections::HashMap<String, Vec<ColumnBatch>> {
        let mut m = std::collections::HashMap::new();
        m.insert(
            "ticket".to_string(),
            vec![mk_batch(vec![
                icol(
                    "TID",
                    1,
                    vec![Some(1), Some(2), Some(3), Some(4), Some(5), Some(6)],
                ),
                icol(
                    "PRODUCT_KEY",
                    2,
                    vec![
                        Some(100),
                        Some(100),
                        Some(200),
                        Some(100),
                        Some(100),
                        Some(300),
                    ],
                ),
                icol(
                    "CUSTOMER_KEY",
                    3,
                    vec![
                        Some(1000),
                        Some(1001),
                        Some(1000),
                        Some(1002),
                        Some(1000),
                        Some(1000),
                    ],
                ),
                icol(
                    "AGENT_KEY",
                    4,
                    vec![
                        Some(500),
                        Some(500),
                        Some(501),
                        Some(500),
                        Some(502),
                        Some(500),
                    ],
                ),
                icol(
                    "QTY",
                    5,
                    vec![Some(5), Some(7), Some(3), Some(9), Some(11), Some(13)],
                ),
            ])],
        );
        m.insert(
            "product".to_string(),
            vec![mk_batch(vec![
                icol("PRODUCT_KEY", 1, vec![Some(100), Some(200), Some(300)]),
                scol("CATEGORY", 2, vec!["Widgets", "Gadgets", "Widgets"]),
                bcol("IS_CURRENT", 3, vec![Some(true), Some(true), Some(false)]),
            ])],
        );
        m.insert(
            "customer".to_string(),
            vec![mk_batch(vec![
                icol("CUSTOMER_KEY", 1, vec![Some(1000), Some(1001), Some(1002)]),
                scol("SEGMENT", 2, vec!["Enterprise", "Enterprise", "SMB"]),
            ])],
        );
        m.insert(
            "employee".to_string(),
            vec![mk_batch(vec![
                scol("AID", 1, vec!["e500", "e501", "e502"]),
                icol("EMPLOYEE_KEY", 2, vec![Some(500), Some(501), Some(502)]),
                scol("DEPARTMENT", 3, vec!["Support", "Support", "Sales"]),
            ])],
        );
        m
    }

    /// (S1-a) VALUE-IDENTITY: the clean K=2 fixture folds to the generic chained
    /// inner-join answer, byte-identical. Standalone const-object form for both
    /// semi-join terminals (the live rewrite shape).
    #[tokio::test]
    async fn s1_k2_semijoin_value_identity_integer() {
        let out = run_s1(s1_mapping(fluree_vocab::xsd::INTEGER), s1_clean_batches()).await;
        assert_eq!(
            out,
            vec![
                ("Gadgets".to_string(), long_sum(3)),
                ("Widgets".to_string(), long_sum(12)),
            ],
            "K=2 fused SUM must equal the generic two-semi-join inner-join answer"
        );
    }

    // (The old `s1_k2_semijoin_both_constraint_forms` and `s1_k2_semijoin_mixed_constraint_forms`
    // fuse tests were REMOVED, id=3717398038: they asserted the FOLDED star_constraints form
    // of semi-join TERMINALS fuses at the K≥2 sites, but that shape (star_constraints with an
    // empty object_var/star_bindings) is one the rewrite never emits. The real folded form
    // carries the var member in object_var and DECLINES on a semi-join terminal; the K=1
    // decline/over-decline is covered faithfully by crt_rewritten + the object_var tests, and
    // the folded star_constraints READ path is covered by the product group-key branch
    // (isCurrent=true drops OL5) via the shared resolve_star_constraint_checks.)

    /// (S1-a′) VALUE-IDENTITY, exact i128 path in the K≥2 shape: a decimal measure folds
    /// through `Acc::Exact`. Same six rows; qty 5.25, 7.25, 3.50 on the survivors.
    /// Widgets=12.50, Gadgets=3.50, byte-identical to the exact finalize.
    #[tokio::test]
    async fn s1_k2_semijoin_value_identity_decimal() {
        let mut b = s1_clean_batches();
        b.insert(
            "ticket".to_string(),
            vec![mk_batch(vec![
                icol(
                    "TID",
                    1,
                    vec![Some(1), Some(2), Some(3), Some(4), Some(5), Some(6)],
                ),
                icol(
                    "PRODUCT_KEY",
                    2,
                    vec![
                        Some(100),
                        Some(100),
                        Some(200),
                        Some(100),
                        Some(100),
                        Some(300),
                    ],
                ),
                icol(
                    "CUSTOMER_KEY",
                    3,
                    vec![
                        Some(1000),
                        Some(1001),
                        Some(1000),
                        Some(1002),
                        Some(1000),
                        Some(1000),
                    ],
                ),
                icol(
                    "AGENT_KEY",
                    4,
                    vec![
                        Some(500),
                        Some(500),
                        Some(501),
                        Some(500),
                        Some(502),
                        Some(500),
                    ],
                ),
                (
                    field(
                        "QTY",
                        5,
                        FieldType::Decimal {
                            precision: 12,
                            scale: 2,
                        },
                    ),
                    Column::Decimal {
                        values: vec![
                            Some(525),
                            Some(725),
                            Some(350),
                            Some(900),
                            Some(1100),
                            Some(1300),
                        ],
                        precision: 12,
                        scale: 2,
                    },
                ),
            ])],
        );
        let dec = |unscaled: i128| {
            Acc::Exact {
                sum: unscaled,
                scale: 2,
                decimal: true,
                count: 1,
                is_avg: false,
            }
            .finalize()
        };
        let out = run_s1(s1_mapping(fluree_vocab::xsd::DECIMAL), b).await;
        assert_eq!(
            out,
            vec![
                ("Gadgets".to_string(), dec(350)),  // 3.50
                ("Widgets".to_string(), dec(1250)), // 5.25 + 7.25 = 12.50
            ],
            "K=2 fused decimal SUM must be byte-identical to the exact i128 → BigDecimal finalize"
        );
    }

    /// (S1-b) The NEW (2nd) semi-join site (the agent branch) declines like the first:
    /// two Employee rows share EMPLOYEE_KEY=500 with distinct subjects (emp/a, emp/b),
    /// so the generic path joins the ticket to both (#1583) and the membership set
    /// cannot count it; the fold declines. Both subjects in Support is the case only
    /// the subject check catches. A key minting one subject on identical rows folds.
    #[tokio::test]
    async fn s1_declines_an_agent_key_minting_two_subjects() {
        let batches = |aids: [&str; 2], departments: [&str; 2]| {
            let mut m = std::collections::HashMap::new();
            m.insert(
                "ticket".to_string(),
                vec![mk_batch(vec![
                    icol("TID", 1, vec![Some(1)]),
                    icol("PRODUCT_KEY", 2, vec![Some(100)]),
                    icol("CUSTOMER_KEY", 3, vec![Some(1000)]),
                    icol("AGENT_KEY", 4, vec![Some(500)]),
                    icol("QTY", 5, vec![Some(50)]),
                ])],
            );
            m.insert(
                "product".to_string(),
                vec![mk_batch(vec![
                    icol("PRODUCT_KEY", 1, vec![Some(100)]),
                    scol("CATEGORY", 2, vec!["Widgets"]),
                    bcol("IS_CURRENT", 3, vec![Some(true)]),
                ])],
            );
            m.insert(
                "customer".to_string(),
                vec![mk_batch(vec![
                    icol("CUSTOMER_KEY", 1, vec![Some(1000)]),
                    scol("SEGMENT", 2, vec!["Enterprise"]),
                ])],
            );
            m.insert(
                "employee".to_string(),
                vec![mk_batch(vec![
                    scol("AID", 1, aids.to_vec()),
                    icol("EMPLOYEE_KEY", 2, vec![Some(500), Some(500)]),
                    scol("DEPARTMENT", 3, departments.to_vec()),
                ])],
            );
            m
        };
        for departments in [
            ["Support", "Support"],
            ["Sales", "Support"],
            ["Support", "Sales"],
        ] {
            assert!(
                try_s1(
                    s1_mapping(fluree_vocab::xsd::INTEGER),
                    batches(["a", "b"], departments)
                )
                .await
                .is_none(),
                "an agent key minting two subjects must decline ({departments:?})"
            );
        }
        let out = run_s1(
            s1_mapping(fluree_vocab::xsd::INTEGER),
            batches(["a", "a"], ["Support", "Support"]),
        )
        .await;
        assert_eq!(
            out,
            vec![("Widgets".to_string(), long_sum(50))],
            "an agent key minting one Support subject on identical rows folds"
        );
    }

    /// (S1-decompose) The K=2 shape decomposes into exactly one GROUP-KEY branch (product)
    /// and two SEMI-JOIN branches (customer, agent), all rooted at the ticket fact.
    #[tokio::test]
    async fn s1_decompose_recognizes_k2_shape() {
        let pats = s1_patterns();
        let refs: Vec<&R2rmlPattern> = pats.iter().collect();
        let star = FusedR2rmlAggregateOperator::decompose_branching_star(&refs, &[VarId(12)], true)
            .expect("K=2 shape must decompose with GEN on");
        assert_eq!(
            star.branches.len(),
            3,
            "one group-key + two semi-join branches"
        );
        let group = star
            .branches
            .iter()
            .filter(|b| matches!(b, JoinBranch::GroupKey(_)))
            .count();
        let semi = star
            .branches
            .iter()
            .filter(|b| matches!(b, JoinBranch::SemiJoin(_)))
            .count();
        assert_eq!(
            (group, semi),
            (1, 2),
            "exactly one group-key + two semi-join branches"
        );
    }

    /// (S1-switch) The GEN switch (`gen_enabled`, the `multifact_gen` field defaulted from
    /// `FLUREE_FUSED_R2RML_MULTIFACT_GEN`) gates ONLY the widening: a K≥2 star DECLINES
    /// (decompose → None → generic pipeline) with the switch OFF, while a K=1 (#1582
    /// crt_join_reorder) star STILL decomposes — so OFF is byte-identical to #1582.
    /// id=3717398054: the switch is a bool ARGUMENT the test passes directly, never
    /// process env, so this can no longer race a parallel thread's env read (and needs no
    /// `GEN_ENV_LOCK`).
    #[test]
    fn s1_gen_switch_gates_only_the_widening() {
        let s1 = s1_patterns();
        let s1_refs: Vec<&R2rmlPattern> = s1.iter().collect();
        let k1 = crt_patterns();
        let k1_refs: Vec<&R2rmlPattern> = k1.iter().collect();

        // OFF (gen_enabled=false): K≥2 declines, K=1 still admits.
        assert!(
            FusedR2rmlAggregateOperator::decompose_branching_star(&s1_refs, &[VarId(12)], false)
                .is_none(),
            "GEN off must DECLINE the K≥2 star (widening gated)"
        );
        assert!(
            FusedR2rmlAggregateOperator::decompose_branching_star(&k1_refs, &[VarId(12)], false)
                .is_some(),
            "GEN off must STILL admit the #1582 K=1 star (byte-identical to #1582)"
        );

        // ON (gen_enabled=true): K≥2 admits.
        assert!(
            FusedR2rmlAggregateOperator::decompose_branching_star(&s1_refs, &[VarId(12)], true)
                .is_some(),
            "GEN on must ADMIT the K≥2 star"
        );
    }

    // --- S1 (same-table semi-branches): two SEMI-JOIN branches on the SAME dim table ---

    /// A `#Deal` fact with a product group-key branch and TWO semi-join branches that both
    /// reference `#Customer` (the SAME dim table) via DIFFERENT FK columns (BUYER_KEY,
    /// SELLER_KEY) with DIFFERENT constraints (buyer segment='Enterprise', seller
    /// segment='SMB'). Each branch builds its own membership set from an independent scan
    /// of the shared table, keyed/filtered on its own FK — the reviewer verified the
    /// semantics are sound; this pins it.
    fn s1_same_table_mapping() -> Arc<CompiledR2rmlMapping> {
        use fluree_db_r2rml::mapping::PredicateMap;
        use fluree_vocab::xsd;
        Arc::new(CompiledR2rmlMapping::new(vec![
            TriplesMap::new("#Deal", "deal")
                .with_subject_template("http://ex/deal/{DID}")
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/quantity"),
                    object_map: ObjectMap::column_typed("QTY", xsd::INTEGER),
                })
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/product"),
                    object_map: ObjectMap::RefObjectMap(RefObjectMap::new(
                        "#Product",
                        "PRODUCT_KEY",
                        "PRODUCT_KEY",
                    )),
                })
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/buyer"),
                    object_map: ObjectMap::RefObjectMap(RefObjectMap::new(
                        "#Customer",
                        "BUYER_KEY",
                        "CUSTOMER_KEY",
                    )),
                })
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/seller"),
                    object_map: ObjectMap::RefObjectMap(RefObjectMap::new(
                        "#Customer",
                        "SELLER_KEY",
                        "CUSTOMER_KEY",
                    )),
                }),
            TriplesMap::new("#Product", "product")
                .with_subject_template("http://ex/prod/{PRODUCT_KEY}")
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/category"),
                    object_map: ObjectMap::column("CATEGORY"),
                }),
            TriplesMap::new("#Customer", "customer")
                .with_subject_template("http://ex/cust/{CUSTOMER_KEY}")
                .with_predicate_object(PredicateObjectMap {
                    predicate_map: PredicateMap::constant("http://ex/segment"),
                    object_map: ObjectMap::column("SEGMENT"),
                }),
        ]))
    }

    /// Deal fact `?d(0)` {quantity=?q(10), product=?p(2), buyer=?b(3), seller=?s(4)};
    /// `?p(2)` {category=?cat(12)}; `?b(3)` [segment="Enterprise"] (standalone);
    /// `?s(4)` [segment="SMB"] (standalone) — both terminals on `#Customer`.
    fn s1_same_table_patterns() -> [R2rmlPattern; 4] {
        let (d, prod, buyer, seller) = (VarId(0), VarId(2), VarId(3), VarId(4));
        let (qty, cat) = (VarId(10), VarId(12));
        let mut dp = R2rmlPattern::new("gs", d, None);
        dp.triples_map_iri = Some("#Deal".into());
        dp.star_bindings = vec![
            ("http://ex/quantity".into(), qty),
            ("http://ex/product".into(), prod),
            ("http://ex/buyer".into(), buyer),
            ("http://ex/seller".into(), seller),
        ];
        let mut pp = R2rmlPattern::new("gs", prod, None);
        pp.triples_map_iri = Some("#Product".into());
        pp.star_bindings = vec![("http://ex/category".into(), cat)];
        let mut bp = R2rmlPattern::new("gs", buyer, None);
        bp.triples_map_iri = Some("#Customer".into());
        bp.predicate_filter = Some("http://ex/segment".into());
        bp.object_constant = Some(crate::r2rml::ObjectConstant::Scalar(
            crate::r2rml::ScanValue::Str("Enterprise".into()),
        ));
        let mut sp = R2rmlPattern::new("gs", seller, None);
        sp.triples_map_iri = Some("#Customer".into());
        sp.predicate_filter = Some("http://ex/segment".into());
        sp.object_constant = Some(crate::r2rml::ObjectConstant::Scalar(
            crate::r2rml::ScanValue::Str("SMB".into()),
        ));
        [dp, pp, bp, sp]
    }

    async fn run_s1_same_table(
        batches: std::collections::HashMap<String, Vec<ColumnBatch>>,
    ) -> Vec<(String, Binding)> {
        use crate::var_registry::VarRegistry;
        use fluree_db_core::LedgerSnapshot;
        let mapping = s1_same_table_mapping();
        let pats = s1_same_table_patterns();
        let refs: Vec<&R2rmlPattern> = pats.iter().collect();
        let star = FusedR2rmlAggregateOperator::decompose_branching_star(&refs, &[VarId(12)], true)
            .expect("same-table K=2 shape must decompose");
        let provider = CrtProvider {
            mapping: Arc::clone(&mapping),
            batches,
        };
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let ctx =
            ExecutionContext::new(&snapshot, &vars).with_r2rml_providers(&provider, &provider);
        let mut op = s1_op();
        let resolved = op
            .resolve_branching_star_at_open(&ctx, mapping.as_ref(), star)
            .await
            .expect("resolve must not error")
            .expect("same-table K=2 shape must FUSE");
        op.resolved = Some(resolved);
        let (cat, u) = (VarId(12), VarId(20));
        let mut out = Vec::new();
        while let Some(batch) = op.next_batch(&ctx).await.expect("next_batch") {
            let n = batch.column(cat).map(<[Binding]>::len).unwrap_or(0);
            for row in 0..n {
                let c = match batch.get(row, cat).expect("cat binding") {
                    Binding::Lit {
                        val: FlakeValue::String(s),
                        ..
                    } => s.clone(),
                    other => panic!("category key must be an xsd:string literal, got {other:?}"),
                };
                out.push((c, batch.get(row, u).expect("sum binding").clone()));
            }
        }
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    }

    /// (S1-same-table) The two same-table semi-join branches are enforced INDEPENDENTLY:
    /// buyer must be Enterprise AND seller must be SMB. D4 (buyer SMB) drops on the buyer
    /// branch; D5 (seller Enterprise) drops on the seller branch — proving the two
    /// membership sets, though built from the same `#Customer` table, filter on their own
    /// FK + constraint and are not conflated.
    #[tokio::test]
    async fn s1_same_table_semi_branches_independent() {
        let mut m = std::collections::HashMap::new();
        m.insert(
            "deal".to_string(),
            vec![mk_batch(vec![
                icol("DID", 1, vec![Some(1), Some(2), Some(3), Some(4), Some(5)]),
                icol(
                    "BUYER_KEY",
                    2,
                    vec![Some(1), Some(3), Some(1), Some(2), Some(1)],
                ),
                icol(
                    "SELLER_KEY",
                    3,
                    vec![Some(2), Some(4), Some(2), Some(4), Some(1)],
                ),
                icol(
                    "PRODUCT_KEY",
                    4,
                    vec![Some(100), Some(100), Some(200), Some(100), Some(100)],
                ),
                icol("QTY", 5, vec![Some(5), Some(7), Some(3), Some(9), Some(11)]),
            ])],
        );
        m.insert(
            "customer".to_string(),
            vec![mk_batch(vec![
                icol("CUSTOMER_KEY", 1, vec![Some(1), Some(2), Some(3), Some(4)]),
                scol("SEGMENT", 2, vec!["Enterprise", "SMB", "Enterprise", "SMB"]),
            ])],
        );
        m.insert(
            "product".to_string(),
            vec![mk_batch(vec![
                icol("PRODUCT_KEY", 1, vec![Some(100), Some(200)]),
                scol("CATEGORY", 2, vec!["Widgets", "Gadgets"]),
            ])],
        );
        let out = run_s1_same_table(m).await;
        assert_eq!(
            out,
            vec![
                ("Gadgets".to_string(), long_sum(3)),
                ("Widgets".to_string(), long_sum(12)),
            ],
            "two semi-join branches on the SAME dim table enforce independently: buyer=Enterprise \
             drops D4 (SMB buyer), seller=SMB drops D5 (Enterprise seller)"
        );
    }

    /// A GROUP BY with no ORDER BY emits its groups in the fold map's
    /// iteration order, which a LIMIT/OFFSET pages through: it must be the same
    /// on every execution over the same rows, on both fold paths. Fresh
    /// operators fold the same 200 rows into 50 groups; every run emits the
    /// groups in one order. (A per-instance random hasher gives a different
    /// order per run.)
    #[tokio::test]
    async fn grouped_output_order_is_the_same_on_every_execution() {
        use crate::seed::EmptyOperator;
        use crate::var_registry::VarRegistry;
        use fluree_db_core::LedgerSnapshot;
        use fluree_db_r2rml::mapping::PredicateMap;
        let mapping = Arc::new(CompiledR2rmlMapping::new(vec![TriplesMap::new("#T", "t")
            .with_subject_template("http://ex/t/{ID}")
            .with_predicate_object(PredicateObjectMap {
                predicate_map: PredicateMap::constant("http://ex/grp"),
                object_map: ObjectMap::column("G"),
            })]));
        let groups: Vec<String> = (0..200).map(|i| format!("g{:02}", (i * 7) % 50)).collect();
        let mut b = std::collections::HashMap::new();
        b.insert(
            "t".to_string(),
            vec![mk_batch(vec![
                icol("ID", 1, (0..200).map(Some).collect()),
                scol("G", 2, groups.iter().map(String::as_str).collect()),
            ])],
        );
        let (s, g, cnt) = (VarId(0), VarId(1), VarId(20));
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        for vector_fold in [false, true] {
            let mut runs: Vec<Vec<String>> = Vec::new();
            for _ in 0..4 {
                let mut pat = R2rmlPattern::new("gs", s, Some(g));
                pat.triples_map_iri = Some("#T".to_string());
                pat.predicate_filter = Some("http://ex/grp".to_string());
                let plan = FusedAggregatePlan {
                    graph_iri: Arc::from("gs"),
                    inner_patterns: vec![Pattern::R2rml(pat)],
                    filter: None,
                    agg_binds: vec![],
                    group_by: vec![g],
                    aggregates: vec![(cnt, AggregateFn::CountAll)],
                };
                let provider = CrtProvider {
                    mapping: Arc::clone(&mapping),
                    batches: b.clone(),
                };
                let ctx = ExecutionContext::new(&snapshot, &vars)
                    .with_r2rml_providers(&provider, &provider);
                let mut op = FusedR2rmlAggregateOperator::new(plan, Box::new(EmptyOperator::new()));
                // Set the field, never the process env (see the bounding test).
                op.vector_fold = vector_fold;
                op.open(&ctx).await.expect("open");
                assert!(!op.use_fallback, "vector_fold={vector_fold}: the fold ran");
                let mut order = Vec::new();
                while let Some(batch) = op.next_batch(&ctx).await.expect("next_batch") {
                    for binding in batch.column(g).expect("group column") {
                        order.push(format!("{binding:?}"));
                    }
                }
                assert_eq!(order.len(), 50, "vector_fold={vector_fold}: 50 groups");
                runs.push(order);
            }
            assert!(
                runs.windows(2).all(|w| w[0] == w[1]),
                "vector_fold={vector_fold}: group order differs between runs"
            );
        }
    }
}
