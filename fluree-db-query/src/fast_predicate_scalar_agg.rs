//! Fast-path row-scanning scalar aggregates over a single triple `?s <p> ?o`.
//!
//! `SUM(expr(?o))`, `AVG(?o)`, and `COUNT(DISTINCT ?o)` all answer by scanning
//! the predicate's POST range and folding directly from encoded `(o_type, o_key)`
//! without materializing per-row bindings. They share the scan scaffolding —
//! resolve the predicate, enumerate POST leaflets, skip empty/foreign leaflets —
//! so a single [`scan_predicate_scalar_agg`] driver runs them; each variant keeps
//! its own per-leaflet gating, per-row fold, and finalization in [`AggState`].
//!
//! `MIN`/`MAX` are intentionally NOT here: they read only leaflet directory keys
//! (O(leaflets)); routing them through this per-row cursor would regress them to
//! O(rows). See [`crate::fast_min_max_string`].
//!
//! SPARQL lowering desugars expressions like `SUM(DAY(?o))` or `SUM(?o + ?o)`
//! to a pre-aggregation `BIND` of the expression into a synthetic var, then
//! `SUM(?synthetic)`; the [`SumExprI64`] variants encode the supported shapes.

use crate::aggregate::NumericAcc;
use crate::binding::{Batch, Binding};
use crate::error::{QueryError, Result};
use crate::fast_path_common::{
    build_i64_singleton_batch, build_post_cursor_for_predicate, count_to_i64,
    cursor_projection_otype_okey, leaf_entries_for_predicate, normalize_pred_sid,
    predicate_fast_path_allowed, projection_okey_only, FastPathOperator,
};
use crate::ir::triple::Ref;
use crate::operator::BoxedOperator;
use crate::var_registry::VarId;
use chrono::Datelike;
use fluree_db_binary_index::format::column_block::ColumnId;
use fluree_db_binary_index::format::run_record::RunSortOrder;
use fluree_db_binary_index::read::column_types::ColumnData;
use fluree_db_binary_index::{BinaryIndexStore, ColumnProjection, ColumnSet};
use fluree_db_core::o_type::{DecodeKind, OType};
use fluree_db_core::temporal::{CalendarField, TemporalKind};
use fluree_db_core::value_id::ObjKey;
use fluree_db_core::{FlakeValue, GraphId, Sid};
use std::sync::Arc;

// ---------------------------------------------------------------------------
// SUM(expr(?o)) — supported i64 expressions
// ---------------------------------------------------------------------------

/// Supported datetime component functions for the SUM fast-path.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum DateComponentFn {
    Year,
    Month,
    Day,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum NumericUnaryFn {
    Abs,
    Ceil,
    Floor,
    Round,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SumExprI64 {
    Identity,
    AddSelf,
    DateComponent(DateComponentFn),
    NumericUnary(NumericUnaryFn),
}

impl SumExprI64 {
    fn constant_for_otype(self, o_type: u16) -> Option<i64> {
        match self {
            Self::Identity | Self::AddSelf => None,
            Self::DateComponent(component) => constant_component_for_otype(o_type, component)
                .and_then(ComponentFold::sum_contribution),
            Self::NumericUnary(_) => None,
        }
    }

    /// One row's contribution, widened so that `?o + ?o` and `ABS(?o)` of an
    /// extreme i64 are exact rather than an overflow.
    fn eval(self, o_type: u16, o_key: u64) -> Option<i128> {
        let integer = || {
            (OType::from_u16(o_type).decode_kind() == DecodeKind::I64)
                .then(|| i128::from(ObjKey::from_u64(o_key).decode_i64()))
        };
        match self {
            Self::Identity => integer(),
            Self::AddSelf => integer().map(|v| v * 2),
            Self::DateComponent(component) => component_from_otype_okey(o_type, o_key, component)
                .sum_contribution()
                .map(i128::from),
            Self::NumericUnary(NumericUnaryFn::Abs) => integer().map(i128::abs),
            Self::NumericUnary(
                NumericUnaryFn::Ceil | NumericUnaryFn::Floor | NumericUnaryFn::Round,
            ) => integer(),
        }
    }

    fn label(self) -> &'static str {
        match self {
            SumExprI64::Identity => "SUM(?o)",
            SumExprI64::AddSelf => "SUM(?o+?o)",
            SumExprI64::DateComponent(c) => match c {
                DateComponentFn::Year => "SUM(YEAR)",
                DateComponentFn::Month => "SUM(MONTH)",
                DateComponentFn::Day => "SUM(DAY)",
            },
            SumExprI64::NumericUnary(n) => match n {
                NumericUnaryFn::Abs => "SUM(ABS)",
                NumericUnaryFn::Ceil => "SUM(CEIL)",
                NumericUnaryFn::Floor => "SUM(FLOOR)",
                NumericUnaryFn::Round => "SUM(ROUND)",
            },
        }
    }
}

// ---------------------------------------------------------------------------
// Unified scalar-aggregate operator
// ---------------------------------------------------------------------------

/// A row-scanning scalar aggregate over a single predicate `?s <p> ?o`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum ScalarAggKind {
    /// `SUM(expr(?o))` — folds i64, supports the [`SumExprI64`] expression set.
    Sum(SumExprI64),
    /// `AVG(?o)` over a homogeneous integer predicate — exact, as `xsd:decimal`.
    AvgNumeric,
    /// `COUNT(DISTINCT ?o)` over IRI-ref objects — adjacent-dedup on POST order.
    CountDistinctObject,
}

/// Create a fused operator that outputs a single-row batch with the aggregate result.
pub fn predicate_scalar_agg_operator(
    kind: ScalarAggKind,
    predicate: Ref,
    out_var: VarId,
    fallback: Option<BoxedOperator>,
) -> FastPathOperator {
    let label = match kind {
        ScalarAggKind::Sum(s) => s.label(),
        ScalarAggKind::AvgNumeric => "AVG numeric",
        ScalarAggKind::CountDistinctObject => "COUNT(DISTINCT)",
    };
    FastPathOperator::new(
        out_var,
        move |ctx| {
            let Some(store) = ctx.binary_store.as_ref() else {
                return Ok(None);
            };
            // O1: keep the cursor fast path when the scanned predicate is provably
            // uncovered by the view policy. Anything else (covered, default-deny,
            // multi-ledger, historical) defers to the fallback, which computes the
            // correct aggregate identity over the policy-filtered input. This path
            // is overlay-aware, so it gates on the predicate only — not on the
            // no-overlay `fast_path_store_policy_cleared` store.
            if !predicate_fast_path_allowed(ctx, store, &predicate)? {
                return Ok(None);
            }
            if let Some(output) = integer_summary_answer(ctx, &predicate, kind)? {
                return Ok(Some(output.into_batch(out_var)?));
            }
            if let Some(output) = value_table_answer(ctx, &predicate, kind) {
                return Ok(Some(output.into_batch(out_var)?));
            }
            // No-overlay HEAD reads take the leaflet-metadata scan (with its
            // constant-folding / directory shortcuts). An uncommitted overlay or
            // `to_t < max_t` would make that scan stale, so fold the same
            // aggregate over a POST overlay cursor instead.
            let has_overlay = crate::fast_path_common::overlay_has_novelty(ctx);
            let result = if !has_overlay && ctx.to_t == store.max_t() {
                scan_predicate_scalar_agg(
                    store,
                    ctx.binary_g_id,
                    &predicate,
                    kind,
                    &ctx.tracker,
                    &ctx.cancellation,
                )?
            } else {
                scan_predicate_scalar_agg_overlay(ctx, store, ctx.binary_g_id, &predicate, kind)?
            };
            match result {
                Some(output) => Ok(Some(output.into_batch(out_var)?)),
                None => Ok(None), // Unsupported at runtime — fall through to planned pipeline.
            }
        },
        fallback,
        label,
    )
}

/// `fast-path outcome` site of the answer from an entry's integer summary.
pub const INTEGER_SUMMARY_SITE: &str = "integer summary";
/// `fast-path outcome` site of the answer from an entry's integer summary
/// corrected for novelty on its predicate.
pub const INTEGER_SUMMARY_NOVELTY_SITE: &str = "integer summary + novelty";

/// `SUM(?o)`, `SUM(?o + ?o)`, a SUM of a rounding of `?o`, or `AVG(?o)`
/// from the exact integer summary the index keeps for
/// the predicate's entry in this graph, with no scan: as indexed, or
/// corrected for novelty on the predicate
/// ([`crate::fast_path_common::integer_summary_overlay_delta`]). `None`
/// defers to the scan: any other aggregate, a read the index cannot be the
/// base of (time travel below it, policy, several graphs, a pooled graph),
/// stats that are not that index's, an entry without a summary, a novelty
/// correction that declines, or a live value outside the integer family.
/// The result goes through the generic aggregate's own finalize.
pub(crate) fn integer_summary_answer(
    ctx: &crate::context::ExecutionContext<'_>,
    predicate: &Ref,
    kind: ScalarAggKind,
) -> Result<Option<AggOutput>> {
    use crate::fast_path_outcome::{stamp_fast_path, FastPathFallback, FastPathOutcome};
    // Over integers alone a rounding is the value itself.
    let (finalize, factor): (fn(NumericAcc) -> Binding, i32) = match kind {
        ScalarAggKind::Sum(
            SumExprI64::Identity
            | SumExprI64::NumericUnary(
                NumericUnaryFn::Ceil | NumericUnaryFn::Floor | NumericUnaryFn::Round,
            ),
        ) => (NumericAcc::finalize_sum, 1),
        ScalarAggKind::Sum(SumExprI64::AddSelf) => (NumericAcc::finalize_sum, 2),
        ScalarAggKind::AvgNumeric => (NumericAcc::finalize_avg, 1),
        _ => return Ok(None),
    };
    let declined = || {
        stamp_fast_path(
            INTEGER_SUMMARY_SITE,
            FastPathOutcome::Fallback(FastPathFallback::GateDeclined),
        );
        Ok(None)
    };
    let Some(crate::index_scope::IndexScope::One(member)) = ctx.index_scope() else {
        return declined();
    };
    let store = member.store();
    // At or above the index (novelty corrects it), its stats this root's.
    // The last check is unreached today: every view takes its snapshot and
    // store from one ledger state, which swaps them together (see
    // `exact_value_table`).
    if store.is_pooled(member.g_id())
        || ctx.to_t < store.max_t()
        || ctx.active_snapshot.t != store.max_t()
    {
        return declined();
    }
    let indexed = (|| {
        let pred_sid = normalize_pred_sid(store, predicate).ok()?;
        let p_id = store.sid_to_p_id(&pred_sid)?;
        let entry = ctx
            .active_snapshot
            .stats
            .as_ref()?
            .graph_property(member.g_id(), p_id)?;
        Some((pred_sid, p_id, **entry.integers.as_ref()?))
    })();
    let Some((pred_sid, p_id, indexed)) = indexed else {
        return declined();
    };
    let (summary, site) = if member.index_is_current() {
        (Some(indexed), INTEGER_SUMMARY_SITE)
    } else {
        (
            crate::fast_path_common::integer_summary_overlay_delta(
                ctx,
                store,
                member.g_id(),
                &pred_sid,
                p_id,
                indexed,
            )?,
            INTEGER_SUMMARY_NOVELTY_SITE,
        )
    };
    let Some(summary) =
        summary.filter(fluree_db_core::integer_summary::IntegerSummary::all_integers)
    else {
        return declined();
    };
    stamp_fast_path(site, FastPathOutcome::Proceed);
    let acc = NumericAcc::from_exact_total(
        bigdecimal::BigDecimal::from(summary.sum) * bigdecimal::BigDecimal::from(factor),
        summary.integers,
        false,
    );
    Ok(Some(AggOutput::Binding(finalize(acc))))
}

/// `fast-path outcome` site of `COUNT(DISTINCT ?o)` read from an entry's
/// exact value table.
pub const VALUE_TABLE_DISTINCT_SITE: &str = "value table distinct";
/// `fast-path outcome` site of `SUM(ABS(?o))` read from an entry's exact
/// value table.
pub const VALUE_TABLE_ABS_SUM_SITE: &str = "value table abs sum";

/// An aggregate the exact value table the index keeps for the predicate's
/// entry in this graph answers, when the index alone answers for the read
/// (see [`crate::fast_path_common::exact_value_table`]):
/// - `COUNT(DISTINCT ?o)` as the table's length. A table counts each
///   `(o_type, o_key)`, as the lead-group walk it replaces does.
/// - `SUM(ABS(?o))` as each value's magnitude times its count, when every
///   value is an integer.
///
/// `None` defers to the scan.
fn value_table_answer(
    ctx: &crate::context::ExecutionContext<'_>,
    predicate: &Ref,
    kind: ScalarAggKind,
) -> Option<AggOutput> {
    use crate::fast_path_outcome::{stamp_fast_path, FastPathFallback, FastPathOutcome};
    let site = match kind {
        ScalarAggKind::CountDistinctObject => VALUE_TABLE_DISTINCT_SITE,
        ScalarAggKind::Sum(SumExprI64::NumericUnary(NumericUnaryFn::Abs)) => {
            VALUE_TABLE_ABS_SUM_SITE
        }
        _ => return None,
    };
    let table = match ctx.index_scope() {
        Some(crate::index_scope::IndexScope::One(member)) => {
            crate::fast_path_common::exact_value_table(ctx, &member, predicate)
        }
        _ => None,
    };
    let output = table.and_then(|(_, table)| match kind {
        ScalarAggKind::CountDistinctObject => Some(AggOutput::Integer(table.len() as i64)),
        _ => abs_sum_of(&table),
    });
    let Some(output) = output else {
        stamp_fast_path(
            site,
            FastPathOutcome::Fallback(FastPathFallback::GateDeclined),
        );
        return None;
    };
    stamp_fast_path(site, FastPathOutcome::Proceed);
    Some(output)
}

/// `SUM(ABS(?o))` over the rows a value table counts, finalized as the
/// generic SUM is. `None` when a value is not an integer, or past the i128
/// range.
fn abs_sum_of(table: &fluree_db_core::value_counts::ValueCounts) -> Option<AggOutput> {
    let mut total: i128 = 0;
    for value in table.values() {
        let v =
            fluree_db_core::integer_summary::IntegerSummary::integer_of(value.o_type, value.o_key)?;
        let weighted = i128::from(v.unsigned_abs()).checked_mul(i128::from(value.count))?;
        total = total.checked_add(weighted)?;
    }
    let acc =
        NumericAcc::from_exact_total(bigdecimal::BigDecimal::from(total), table.rows()?, false);
    Some(AggOutput::Binding(acc.finalize_sum()))
}

/// The folded result of a scalar aggregate, before batch construction.
pub(crate) enum AggOutput {
    /// `xsd:integer` value (SUM, COUNT-DISTINCT, and the empty-group identity 0
    /// for AVG).
    Integer(i64),
    /// A pre-built binding (a SUM or non-empty AVG result).
    Binding(Binding),
}

impl AggOutput {
    /// The result as a bare binding (for folds that assemble multi-column rows).
    pub(crate) fn into_binding(self) -> Binding {
        match self {
            AggOutput::Integer(v) => Binding::lit(FlakeValue::Long(v), Sid::xsd_integer()),
            AggOutput::Binding(b) => b,
        }
    }

    fn into_batch(self, out_var: VarId) -> Result<Batch> {
        match self {
            AggOutput::Integer(v) => build_i64_singleton_batch(out_var, v, "scalar-agg"),
            AggOutput::Binding(b) => {
                Batch::single_row(Arc::from(vec![out_var].into_boxed_slice()), vec![b])
                    .map_err(|e| QueryError::execution(format!("scalar-agg batch build: {e}")))
            }
        }
    }
}

/// Per-variant accumulator carried across the shared POST scan.
enum AggState {
    // SUM and AVG fold into the generic aggregate's own accumulator, so the
    // lanes share one fold and one finalize: the result type, the empty
    // identity and AVG's precision (differential harness FD-1).
    Sum {
        scalar: SumExprI64,
        acc: NumericAcc,
    },
    Avg {
        required_otype: Option<u16>,
        // Only integers fast-path.
        // xsd:double and other numeric encodings decline in fold_row: f64
        // addition is non-associative and this lane folds in POST (value) order
        // while the generic pipeline folds in scan order, so a fast double sum
        // is NOT guaranteed to match the generic one (harness `avg_double`).
        // Integer arithmetic is exact and order-free, so it is safe to fast-path.
        acc: NumericAcc,
    },
    CountDistinct {
        prev_okey: Option<u64>,
        distinct: u64,
    },
}

impl AggState {
    fn new(kind: ScalarAggKind) -> Self {
        match kind {
            ScalarAggKind::Sum(scalar) => AggState::Sum {
                scalar,
                acc: NumericAcc::new(),
            },
            ScalarAggKind::AvgNumeric => AggState::Avg {
                required_otype: None,
                acc: NumericAcc::new(),
            },
            ScalarAggKind::CountDistinctObject => AggState::CountDistinct {
                prev_okey: None,
                distinct: 0,
            },
        }
    }

    fn finalize(self) -> Result<AggOutput> {
        Ok(match self {
            AggState::Sum { acc, .. } => AggOutput::Binding(acc.finalize_sum()),
            AggState::Avg { acc, .. } => AggOutput::Binding(acc.finalize_avg()),
            AggState::CountDistinct { distinct, .. } => {
                AggOutput::Integer(count_to_i64(distinct, "COUNT(DISTINCT)")?)
            }
        })
    }

    /// Fold `count` rows that each contribute the same constant `val` (SUM only).
    ///
    /// The metadata lane's constant-folding shortcut: when a scalar is constant
    /// for a homogeneous leaflet's `o_type`, the whole leaflet folds with no
    /// column IO. No-op for non-SUM kinds (which never request a constant fold).
    fn fold_constant_sum(&mut self, val: i64, count: u32) {
        if let AggState::Sum { acc, .. } = self {
            acc.add_integer(i128::from(val) * i128::from(count), u64::from(count));
        }
    }

    /// Fold a single row's object `(o_type, o_key)` into the accumulator.
    ///
    /// The per-row fold shared by both the leaflet-metadata scan and the POST
    /// overlay cursor scan, so the two lanes stay byte-for-byte consistent.
    /// Returns `Ok(false)` when the value is unsupported for this aggregate (a
    /// non-numeric/heterogeneous `o_type`, or a non-IRI object for
    /// COUNT(DISTINCT)) and the caller must fall back to the planned pipeline.
    /// Fold a batch whose rows all have the integer datatype `o_type`, from
    /// their keys alone, when this state's fold of such rows is the plain
    /// integer total, doubled or of magnitudes (`SUM(?o)`, `SUM(?o + ?o)`,
    /// `SUM(ABS(?o))`, the roundings, `AVG(?o)`). `false` leaves
    /// the batch to [`Self::fold_batch`].
    #[inline]
    fn fold_integer_keys(&mut self, o_type: u16, keys: &[u64]) -> bool {
        let (factor, acc) = match self {
            AggState::Sum {
                scalar: SumExprI64::Identity,
                acc,
            } => (1, acc),
            AggState::Sum {
                scalar: SumExprI64::AddSelf,
                acc,
            } => (2, acc),
            AggState::Sum {
                scalar: SumExprI64::NumericUnary(NumericUnaryFn::Abs),
                acc,
            } => {
                acc.add_integer(sum_abs_integer_keys(keys), keys.len() as u64);
                return true;
            }
            AggState::Sum {
                scalar:
                    SumExprI64::NumericUnary(
                        NumericUnaryFn::Ceil | NumericUnaryFn::Floor | NumericUnaryFn::Round,
                    ),
                acc,
            } => (1, acc),
            AggState::Avg {
                required_otype,
                acc,
            } => {
                if !OType::from_u16(o_type).is_numeric() {
                    return false;
                }
                match *required_otype {
                    None => *required_otype = Some(o_type),
                    Some(existing) if existing != o_type => return false,
                    Some(_) => {}
                }
                (1, acc)
            }
            _ => return false,
        };
        acc.add_integer(sum_integer_keys(keys) * factor, keys.len() as u64);
        true
    }

    /// [`Self::fold_row`] over `rows` rows. SUM and AVG total the batch
    /// locally and add it to the accumulator once: a batch's widened values
    /// cannot overflow an i128, and the per-row accumulator bookkeeping is
    /// what the scan would otherwise pay on every row.
    #[inline]
    fn fold_batch(&mut self, rows: usize, row: impl Fn(usize) -> (u16, u64)) -> Result<bool> {
        match self {
            AggState::Sum { scalar, acc } => {
                let mut total: i128 = 0;
                for r in 0..rows {
                    let (o_type, o_key) = row(r);
                    let Some(v) = scalar.eval(o_type, o_key) else {
                        return Ok(false);
                    };
                    total += v;
                }
                acc.add_integer(total, rows as u64);
                return Ok(true);
            }
            AggState::Avg {
                required_otype,
                acc,
            } => {
                let mut total: i128 = 0;
                for r in 0..rows {
                    let (o_type, o_key) = row(r);
                    let ot = OType::from_u16(o_type);
                    // As `fold_row`: one integer datatype throughout.
                    if !ot.is_numeric() || ot.decode_kind() != DecodeKind::I64 {
                        return Ok(false);
                    }
                    match *required_otype {
                        None => *required_otype = Some(o_type),
                        Some(existing) if existing != o_type => return Ok(false),
                        Some(_) => {}
                    }
                    total += i128::from(ObjKey::from_u64(o_key).decode_i64());
                }
                acc.add_integer(total, rows as u64);
                return Ok(true);
            }
            _ => {}
        }
        for r in 0..rows {
            let (o_type, o_key) = row(r);
            if !self.fold_row(o_type, o_key)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn fold_row(&mut self, o_type: u16, o_key: u64) -> Result<bool> {
        match self {
            AggState::Sum { scalar, acc } => {
                let Some(v) = scalar.eval(o_type, o_key) else {
                    return Ok(false);
                };
                acc.add_integer(v, 1);
            }
            AggState::Avg {
                required_otype,
                acc,
            } => {
                if !OType::from_u16(o_type).is_numeric() {
                    return Ok(false);
                }
                match *required_otype {
                    None => *required_otype = Some(o_type),
                    Some(existing) if existing != o_type => return Ok(false),
                    Some(_) => {}
                }
                match OType::from_u16(o_type).decode_kind() {
                    DecodeKind::I64 => {
                        acc.add_integer(i128::from(ObjKey::from_u64(o_key).decode_i64()), 1);
                    }
                    // xsd:double and every other numeric encoding decline to the
                    // generic pipeline. f64 addition is non-associative and this
                    // lane folds in POST (value) order while the generic pipeline
                    // folds in scan order, so a fast double sum is NOT guaranteed
                    // to match (differential harness `avg_double`). Only the exact
                    // integer lane is order-free and safe to fast-path.
                    _ => return Ok(false),
                }
            }
            AggState::CountDistinct {
                prev_okey,
                distinct,
            } => {
                // Only the IRI-ref object case (avoids dictionary decoding).
                if o_type != OType::IRI_REF.as_u16() {
                    return Ok(false);
                }
                // POST orders by (p_id, o_type, o_key, ..), so o_key is monotonic
                // within the IRI-ref group — adjacent dedup is exact.
                if *prev_okey != Some(o_key) {
                    *distinct += 1;
                    *prev_okey = Some(o_key);
                }
            }
        }
        Ok(true)
    }
}

/// Result for a predicate that is absent from the persisted dictionary
/// (empty input). SUM, AVG, and COUNT-DISTINCT all return their identity
/// `"0"^^xsd:integer` over the empty multiset (SPARQL 1.1 §18.5.1), matching the
/// generic aggregate path.
fn empty_result(kind: ScalarAggKind) -> AggOutput {
    match kind {
        ScalarAggKind::Sum(_) | ScalarAggKind::CountDistinctObject | ScalarAggKind::AvgNumeric => {
            AggOutput::Integer(0)
        }
    }
}

/// Shared POST-leaflet scan driver. Returns `Ok(None)` when a variant hits a
/// runtime-unsupported leaflet (mixed/non-matching datatypes) and the caller
/// must fall back to the planned pipeline.
pub(crate) fn scan_predicate_scalar_agg(
    store: &BinaryIndexStore,
    g_id: GraphId,
    predicate: &Ref,
    kind: ScalarAggKind,
    tracker: &fluree_db_core::Tracker,
    cancellation: &fluree_db_core::QueryCancellation,
) -> Result<Option<AggOutput>> {
    let pred_sid = normalize_pred_sid(store, predicate)?;
    let Some(p_id) = store.sid_to_p_id(&pred_sid) else {
        return Ok(Some(empty_result(kind)));
    };

    // COUNT(DISTINCT ?o): metadata-only POST lead-group walk (directory
    // reads, every object type). The per-row scan below remains the fallback
    // for leaves that predate `lead_group_count` and handles IRI refs only.
    if matches!(kind, ScalarAggKind::CountDistinctObject) {
        if let Some(distinct) = crate::fast_count::count_distinct_objects_for_predicate(
            store,
            g_id,
            p_id,
            tracker,
            cancellation,
        )? {
            return Ok(Some(AggOutput::Integer(count_to_i64(
                distinct,
                "COUNT(DISTINCT)",
            )?)));
        }
    }

    let leaves = leaf_entries_for_predicate(store, g_id, RunSortOrder::Post, p_id);
    let mut state = AggState::new(kind);

    for leaf_entry in leaves {
        let handle = store
            .open_leaf_handle(&leaf_entry.leaf_cid, leaf_entry.sidecar_cid.as_ref(), false)
            .map_err(|e| QueryError::from_io("leaf open", e))?;
        let dir = handle.dir();

        for (leaflet_idx, entry) in dir.entries.iter().enumerate() {
            // POST is predicate-homogeneous; skip empty / foreign leaflets.
            if entry.row_count == 0 || entry.p_const != Some(p_id) {
                continue;
            }

            // Constant-folding shortcut: a SUM scalar that is constant for this
            // homogeneous leaflet's `o_type` folds with no column IO.
            if let ScalarAggKind::Sum(scalar) = kind {
                if let Some(ot) = entry.o_type_const {
                    if let Some(const_val) = scalar.constant_for_otype(ot) {
                        state.fold_constant_sum(const_val, entry.row_count);
                        continue;
                    }
                }
            }

            // Otherwise scan rows: pick the projection and the `o_type` to fold
            // each row under (the leaflet constant, or per-row OType for mixed
            // SUM leaflets). `None` ⇒ the leaflet is unsupported for this kind.
            let Some((projection, const_otype)) = leaflet_scan_plan(kind, entry.o_type_const)
            else {
                return Ok(None);
            };
            let batch = crate::fast_path_common::load_leaflet_columns_charged(
                &*handle,
                leaflet_idx,
                &projection,
                RunSortOrder::Post,
                tracker,
            )?;
            // A leaflet of one integer datatype: its keys alone carry the values.
            let integer_keys = match (const_otype, &batch.o_key) {
                (Some(ot), ColumnData::Block(keys))
                    if OType::from_u16(ot).decode_kind() == DecodeKind::I64
                        && keys.len() == batch.row_count =>
                {
                    Some((ot, &keys[..]))
                }
                _ => None,
            };
            let folded = match integer_keys {
                Some((ot, keys)) if state.fold_integer_keys(ot, keys) => true,
                _ => state.fold_batch(batch.row_count, |row| {
                    let o_type = const_otype.unwrap_or_else(|| batch.o_type.get_or(row, 0));
                    (o_type, batch.o_key.get(row))
                })?,
            };
            if !folded {
                return Ok(None);
            }
        }
    }

    Ok(Some(state.finalize()?))
}

/// Per-leaflet plan for the no-overlay metadata scan: the column projection to
/// load and the constant `o_type` to fold every row under (`None` ⇒ read the
/// per-row OType column). Returns `None` when the leaflet is unsupported for
/// `kind` and the caller must fall back to the planned pipeline.
fn leaflet_scan_plan(
    kind: ScalarAggKind,
    o_type_const: Option<u16>,
) -> Option<(ColumnProjection, Option<u16>)> {
    match kind {
        // SUM reads OKey always, plus OType only for heterogeneous leaflets.
        ScalarAggKind::Sum(_) => {
            let mut needed = ColumnSet::EMPTY;
            needed.insert(ColumnId::OKey);
            if o_type_const.is_none() {
                needed.insert(ColumnId::OType);
            }
            Some((
                ColumnProjection {
                    output: ColumnSet::EMPTY,
                    internal: needed,
                },
                o_type_const,
            ))
        }
        // AVG needs a homogeneous numeric leaflet so it can read OKey only.
        ScalarAggKind::AvgNumeric => {
            let ot = o_type_const?;
            if !OType::from_u16(ot).is_numeric() {
                return None;
            }
            Some((projection_okey_only(), Some(ot)))
        }
        // COUNT(DISTINCT) handles only the IRI-ref object case (no dict decode).
        ScalarAggKind::CountDistinctObject => {
            if o_type_const != Some(OType::IRI_REF.as_u16()) {
                return None;
            }
            Some((projection_okey_only(), o_type_const))
        }
    }
}

/// Overlay-aware counterpart of [`scan_predicate_scalar_agg`]: folds the same
/// [`AggState`] over a POST overlay cursor that merges uncommitted novelty and
/// honors `to_t`. Used when an overlay carries novelty or `to_t < max_t`, where
/// the leaflet-metadata scan would be stale.
pub(crate) fn scan_predicate_scalar_agg_overlay(
    ctx: &crate::context::ExecutionContext<'_>,
    store: &Arc<BinaryIndexStore>,
    g_id: GraphId,
    predicate: &Ref,
    kind: ScalarAggKind,
) -> Result<Option<AggOutput>> {
    let pred_sid = normalize_pred_sid(store, predicate)?;
    let Some(p_id) = store.sid_to_p_id(&pred_sid) else {
        // Predicate absent from the persisted dictionary. With novelty present it
        // may exist only in the overlay (no `p_id` to range-bound a cursor), so
        // fall back to the planned pipeline; otherwise the input is genuinely empty.
        let overlay_has_rows = crate::fast_path_common::overlay_has_novelty(ctx);
        return if overlay_has_rows {
            Ok(None)
        } else {
            Ok(Some(empty_result(kind)))
        };
    };

    let Some(mut cursor) = build_post_cursor_for_predicate(
        ctx,
        store,
        g_id,
        pred_sid,
        p_id,
        cursor_projection_otype_okey(),
    )?
    else {
        return Ok(None);
    };

    let mut state = AggState::new(kind);
    while let Some(batch) = cursor
        .next_batch()
        .map_err(|e| QueryError::from_io("scalar-agg cursor", e))?
    {
        let folded = state.fold_batch(batch.row_count, |row| {
            (batch.o_type.get_or(row, 0), batch.o_key.get(row))
        })?;
        if !folded {
            return Ok(None);
        }
    }

    Ok(Some(state.finalize()?))
}

/// The exact sum of the integers `keys` encode. Each value's high and low 32
/// bits are summed in separate `i64` lanes, which vectorize where an `i128`
/// running total does not; a chunk of 2^30 rows cannot overflow either lane.
fn sum_integer_keys(keys: &[u64]) -> i128 {
    keys.chunks(1 << 30)
        .map(|chunk| {
            let (mut high, mut low) = (0i64, 0i64);
            for &key in chunk {
                let v = ObjKey::from_u64(key).decode_i64();
                high += v >> 32;
                low += v & 0xffff_ffff;
            }
            (i128::from(high) << 32) + i128::from(low)
        })
        .sum()
}

/// [`sum_integer_keys`] of the values' magnitudes.
fn sum_abs_integer_keys(keys: &[u64]) -> i128 {
    keys.chunks(1 << 30)
        .map(|chunk| {
            let (mut high, mut low) = (0u64, 0u64);
            for &key in chunk {
                let v = ObjKey::from_u64(key).decode_i64().unsigned_abs();
                high += v >> 32;
                low += v & 0xffff_ffff;
            }
            (i128::from(high) << 32) + i128::from(low)
        })
        .sum()
}

// ---------------------------------------------------------------------------
// Decode helpers
// ---------------------------------------------------------------------------

/// What one row contributes to a fused date-component fold.
///
/// `Absent` is the case that matters: the value's datatype does not carry the
/// field (`DAY` of an `xsd:gYear`), so the per-row expression is unbound. SUM
/// skips unbound, hence [`Self::sum_contribution`] scores it 0 — but any future
/// non-SUM consumer (an AVG that must not count the row, a COUNT that must not
/// either) has to make that decision for itself rather than inherit a silent 0.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum ComponentFold {
    Value(i64),
    Absent,
    /// The datatype is not one this fold can read at all — decline the fast path.
    Unsupported,
}

impl ComponentFold {
    /// Contribution to a SUM, or `None` to decline the fast path.
    fn sum_contribution(self) -> Option<i64> {
        match self {
            Self::Value(v) => Some(v),
            Self::Absent => Some(0),
            Self::Unsupported => None,
        }
    }
}

impl DateComponentFn {
    fn field(self) -> CalendarField {
        match self {
            Self::Year => CalendarField::Year,
            Self::Month => CalendarField::Month,
            Self::Day => CalendarField::Day,
        }
    }
}

/// The fold for a whole leaflet, when its homogeneous `o_type` settles the
/// field without reading a single column.
///
/// A field the datatype does not carry is `Absent` for every row — the whole
/// leaflet folds to nothing, with no IO. (Before #1652's sibling fix this
/// returned the promotion's `1` here, which is precisely how a year-only
/// leaflet came to contribute a day per row.)
fn constant_component_for_otype(o_type: u16, component: DateComponentFn) -> Option<ComponentFold> {
    let kind = TemporalKind::from_o_type(OType::from_u16(o_type))?;
    if !kind.carries(component.field()) {
        return Some(ComponentFold::Absent);
    }
    // Carried fields are constant only where the datatype pins them: a gMonth's
    // month varies per row, but a gYear has no month to vary.
    None
}

fn component_from_otype_okey(o_type: u16, o_key: u64, component: DateComponentFn) -> ComponentFold {
    let ot = OType::from_u16(o_type);
    let Some(kind) = TemporalKind::from_o_type(ot) else {
        return ComponentFold::Unsupported;
    };
    if !kind.carries(component.field()) {
        return ComponentFold::Absent;
    }
    let key = ObjKey::from_u64(o_key);

    let parts = if ot == OType::XSD_G_YEAR {
        Some((key.decode_g_year() as i64, 0, 0))
    } else if ot == OType::XSD_G_YEAR_MONTH {
        let (y, m) = key.decode_g_year_month();
        Some((y as i64, m as i64, 0))
    } else if ot == OType::XSD_G_MONTH {
        Some((0, key.decode_g_month() as i64, 0))
    } else if ot == OType::XSD_G_DAY {
        Some((0, 0, key.decode_g_day() as i64))
    } else if ot == OType::XSD_G_MONTH_DAY {
        let (m, d) = key.decode_g_month_day();
        Some((0, m as i64, d as i64))
    } else if ot == OType::XSD_DATE {
        // xsd:date: days since Unix epoch (1970-01-01)
        chrono::NaiveDate::from_ymd_opt(1970, 1, 1)
            .and_then(|base| {
                base.checked_add_signed(chrono::Duration::days(key.decode_date() as i64))
            })
            .map(|dt| (dt.year() as i64, dt.month() as i64, dt.day() as i64))
    } else if ot == OType::XSD_DATE_TIME {
        // xsd:dateTime: epoch micros. Offsets are normalized to UTC at ingest,
        // so reading the components in UTC matches the generic pipeline.
        chrono::DateTime::<chrono::Utc>::from_timestamp_micros(key.decode_datetime())
            .map(|dt| (dt.year() as i64, dt.month() as i64, dt.day() as i64))
    } else {
        // xsd:time carries no date fields, and `carries` already returned above
        // for those; anything else this fold cannot read.
        None
    };

    // Only carried fields are read, so the zero placeholders above are never
    // the value selected here.
    match parts {
        Some((year, month, day)) => ComponentFold::Value(match component {
            DateComponentFn::Year => year,
            DateComponentFn::Month => month,
            DateComponentFn::Day => day,
        }),
        None => ComponentFold::Unsupported,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn integer_key_sums_are_exact_at_the_i64_extremes() {
        let values = [i64::MAX, i64::MAX, i64::MIN, -1, 0, 1, i64::MIN, 42];
        let keys: Vec<u64> = values
            .iter()
            .map(|&v| ObjKey::encode_i64(v).as_u64())
            .collect();
        let expected: i128 = values.iter().map(|&v| i128::from(v)).sum();
        assert_eq!(sum_integer_keys(&keys), expected);
        assert_eq!(sum_integer_keys(&[]), 0);
        let magnitudes: i128 = values.iter().map(|&v| i128::from(v).abs()).sum();
        assert_eq!(sum_abs_integer_keys(&keys), magnitudes);
        assert_eq!(sum_abs_integer_keys(&[]), 0);
    }
}
