//! Fast-path: constant-object star constraints + numeric filter + label ORDER BY + LIMIT.
//!
//! Targets common benchmark shapes like:
//! `SELECT DISTINCT ?s ?label WHERE { ?s p1 o1 . ?s p2 o2 . ?s pN oN . ?s pNum ?v FILTER(?v > k) . ?s pLabel ?label } ORDER BY ?label LIMIT k`
//!
//! Implementation strategy (single-ledger, binary-index, HEAD-only):
//! - Build candidate subjects by intersecting POST subject lists for each constant ref constraint `(?s p oRef)`.
//! - Apply numeric existence filter `(?s pNum ?v FILTER(?v > k))` by scanning PSOT(pNum) only over the candidate subject ranges.
//! - Fetch labels from PSOT(pLabel) over the surviving subjects, deduplicate `(s,label)` pairs, sort by label, and take LIMIT.
//!
//! This avoids building/ordering large intermediate solution sets in the general pipeline.
//!
//! Each read is one predicate's rows through a cursor that merges the
//! predicate's novelty, so the path holds with commits pending.

use crate::binding::{Batch, Binding};
use crate::context::ExecutionContext;
use crate::error::{QueryError, Result};
use crate::fast_path_common::{
    allow_cursor_fast_path, build_range_cursor, cached_overlay_ops, eager_with_overlay,
    empty_batch, intersect_many_sorted, overlay_cursor_projection, overlay_has_novelty,
    try_normalize_pred_sid, SharedOverlayOps,
};
use crate::ir::triple::{Ref, Term};
use crate::object_binding::TermDicts;
use crate::operator::BoxedOperator;
use crate::var_registry::VarId;
use fluree_db_binary_index::format::column_block::ColumnId;
use fluree_db_binary_index::format::run_record::RunSortOrder;
use fluree_db_binary_index::format::run_record::LIST_INDEX_NONE;
use fluree_db_binary_index::format::run_record_v2::RunRecordV2;
use fluree_db_binary_index::read::column_types::{BinaryFilter, ColumnProjection, ColumnSet};
use fluree_db_binary_index::{BinaryCursor, BinaryIndexStore, ColumnBatch};
use fluree_db_core::o_type::OType;
use fluree_db_core::subject_id::SubjectId;
use fluree_db_core::{FlakeValue, GraphId};
use fluree_vocab::xsd;
use rustc_hash::FxHashSet;
use std::sync::Arc;

/// Build a fused fast-path operator for the detected star-constraint query.
#[allow(clippy::too_many_arguments)]
pub fn star_const_ordered_limit_operator(
    subject_var: VarId,
    label_var: VarId,
    label_pred: Ref,
    const_ref_constraints: Vec<(Ref, Term)>,
    numeric_pred: Ref,
    numeric_threshold: FlakeValue,
    limit: usize,
    fallback: Option<BoxedOperator>,
) -> BoxedOperator {
    let schema: Arc<[VarId]> = Arc::from(vec![subject_var, label_var].into_boxed_slice());
    Box::new(crate::fast_path_common::FastPathOperator::with_schema(
        Arc::clone(&schema),
        move |ctx| {
            // The cursors read `binary_g_id`'s own trees at the latest `t`,
            // and the rows bind subjects by id, which an eager caller with an
            // overlay is not owed.
            let Some(store) = ctx.binary_store.as_ref().filter(|store| {
                allow_cursor_fast_path(ctx) && ctx.to_t >= store.max_t() && !eager_with_overlay(ctx)
            }) else {
                return Ok(None);
            };
            let g_id: GraphId = ctx.binary_g_id;
            let empty = || Ok(Some(empty_batch(schema.clone())?));

            let read = |pred: &Ref, order| PredicateRead::plan(ctx, store, g_id, pred, order);
            let label = match read(&label_pred, RunSortOrder::Psot)? {
                Planned::Read(read) => read,
                Planned::Empty => return empty(),
                Planned::Decline => return Ok(None),
            };
            let numeric = match read(&numeric_pred, RunSortOrder::Psot)? {
                Planned::Read(read) => read,
                Planned::Empty => return empty(),
                Planned::Decline => return Ok(None),
            };

            let dicts = TermDicts::for_one_lookup(store, ctx.dict_novelty.as_deref());
            let mut constraint_subject_lists: Vec<Vec<u64>> =
                Vec::with_capacity(const_ref_constraints.len());
            for (pred, obj) in &const_ref_constraints {
                let constraint = match read(pred, RunSortOrder::Post)? {
                    Planned::Read(read) => read,
                    Planned::Empty => return empty(),
                    Planned::Decline => return Ok(None),
                };
                // An object IRI no dictionary holds is the object of no fact.
                let Some(o_s_id) = ref_object_id(ctx, store, &dicts, obj)? else {
                    return empty();
                };
                let Some(subjects) =
                    collect_subjects_for_predicate_object_ref(ctx, &constraint, o_s_id)?
                else {
                    return Ok(None);
                };
                constraint_subject_lists.push(subjects);
            }

            let candidates: Vec<u64> = intersect_many_sorted(constraint_subject_lists);
            if candidates.is_empty() {
                return empty();
            }

            // Apply numeric existence filter: keep subjects with any numeric value satisfying the threshold.
            // `None` ⇒ a row carried a numeric o_type we can't compare by o_key
            // (inline decimal / arena big numeric); decline so the fallback path
            // evaluates the filter correctly.
            let Some(filtered_subjects) =
                filter_subjects_by_numeric_gt(ctx, &numeric, &candidates, &numeric_threshold)?
            else {
                return Ok(None);
            };
            if filtered_subjects.is_empty() {
                return empty();
            }

            // Fetch labels for surviving subjects.
            let Some(pairs) = collect_label_pairs(ctx, &label, &filtered_subjects)? else {
                return Ok(None);
            };
            if pairs.is_empty() {
                return empty();
            }

            // DISTINCT + ORDER BY label + LIMIT.
            let mut seen: FxHashSet<(u64, Arc<str>, Option<Arc<str>>)> = FxHashSet::default();
            let mut rows: Vec<(Arc<str>, Option<Arc<str>>, u64)> = Vec::with_capacity(pairs.len());
            for (s_id, label, lang) in pairs {
                let label_arc: Arc<str> = Arc::from(label);
                let lang_arc = lang.map(Arc::from);
                if seen.insert((s_id, Arc::clone(&label_arc), lang_arc.clone())) {
                    rows.push((label_arc, lang_arc, s_id));
                }
            }
            let cmp = |a: &(Arc<str>, Option<Arc<str>>, u64),
                       b: &(Arc<str>, Option<Arc<str>>, u64)| {
                a.0.cmp(&b.0)
                    .then_with(|| a.1.as_deref().cmp(&b.1.as_deref()))
                    .then(a.2.cmp(&b.2))
            };
            if limit == 0 {
                rows.clear();
            } else if rows.len() > limit {
                // Partial sort: select top-k without sorting the full set.
                let nth = limit - 1;
                rows.select_nth_unstable_by(nth, cmp);
                rows.truncate(limit);
                rows.sort_by(cmp);
            } else {
                rows.sort_by(cmp);
            }

            let dt_sid = store.as_ref().encode_iri(xsd::STRING);
            let mut col_s: Vec<Binding> = Vec::with_capacity(rows.len());
            let mut col_label: Vec<Binding> = Vec::with_capacity(rows.len());
            for (label, lang, s_id) in rows {
                col_s.push(Binding::encoded_sid(s_id));
                let lit = FlakeValue::String(label.to_string());
                col_label.push(match lang {
                    Some(tag) => Binding::lit_lang(lit, tag),
                    None => Binding::lit(lit, dt_sid.clone()),
                });
            }
            Ok(Some(Batch::new(schema.clone(), vec![col_s, col_label])?))
        },
        fallback,
        "star-const-order-topk",
    ))
}

/// One predicate's rows in one index order, with the novelty to merge into
/// them.
struct PredicateRead<'a> {
    store: &'a Arc<BinaryIndexStore>,
    g_id: GraphId,
    order: RunSortOrder,
    p_id: u32,
    /// The predicate's resolved novelty in `order`, when it has some.
    ops: Option<SharedOverlayOps>,
}

enum Planned<'a> {
    Read(PredicateRead<'a>),
    /// Neither the index nor novelty holds the predicate.
    Empty,
    /// The fallback answers: novelty this path cannot merge.
    Decline,
}

impl<'a> PredicateRead<'a> {
    fn plan(
        ctx: &ExecutionContext<'_>,
        store: &'a Arc<BinaryIndexStore>,
        g_id: GraphId,
        pred: &Ref,
        order: RunSortOrder,
    ) -> Result<Planned<'a>> {
        let Some(pred_sid) = try_normalize_pred_sid(store, pred) else {
            return Ok(Planned::Decline);
        };
        let ops = if overlay_has_novelty(ctx) {
            match cached_overlay_ops(ctx, store, g_id, order, &pred_sid)? {
                Some(ops) => Some(ops).filter(|ops| !ops.is_empty()),
                None => return Ok(Planned::Decline),
            }
        } else {
            None
        };
        Ok(match (store.sid_to_p_id(&pred_sid), ops) {
            // A predicate or a tree only novelty holds has no rows to merge
            // into.
            (None, Some(_)) => Planned::Decline,
            (Some(_), Some(_)) if store.dedicated_branch(g_id, order).is_none() => Planned::Decline,
            (None, None) => Planned::Empty,
            (Some(p_id), ops) => Planned::Read(Self {
                store,
                g_id,
                order,
                p_id,
                ops,
            }),
        })
    }

    /// A cursor over the predicate's rows in `min_key..=max_key`, or `None`
    /// when the graph has no tree in this order (and so no such rows).
    fn cursor(
        &self,
        ctx: &ExecutionContext<'_>,
        min_key: &RunRecordV2,
        max_key: &RunRecordV2,
        filter: BinaryFilter,
        projection: ColumnProjection,
    ) -> Option<BinaryCursor> {
        let cursor = build_range_cursor(
            self.store,
            self.g_id,
            self.order,
            min_key,
            max_key,
            filter,
            overlay_cursor_projection(projection, self.ops.is_some()),
        )?;
        let mut cursor = cursor.with_tracker(ctx.tracker.clone());
        cursor.set_to_t(ctx.to_t);
        if let Some(ops) = &self.ops {
            let (start, end) =
                fluree_db_binary_index::overlay_window_for_range(ops, min_key, max_key, self.order);
            if start < end {
                cursor.set_overlay_ops_window(Arc::clone(ops), start, end);
            }
        }
        Some(cursor)
    }
}

/// The subject id of a constant object IRI, from the index's dictionary or
/// novelty's. `None` when it is no IRI or no dictionary holds it.
fn ref_object_id(
    ctx: &ExecutionContext<'_>,
    store: &BinaryIndexStore,
    dicts: &TermDicts<'_>,
    object: &Term,
) -> Result<Option<u64>> {
    let iri: Arc<str> = match object {
        Term::Sid(sid) => match ctx.decode_sid(sid) {
            Some(iri) => Arc::from(iri),
            None => return Ok(None),
        },
        Term::Iri(iri) => Arc::clone(iri),
        _ => return Ok(None),
    };
    let sid = store.encode_iri(iri.as_ref());
    dicts
        .subject_id(sid.namespace_code, &sid.name)
        .map_err(|e| QueryError::from_io("subject id lookup", e))
}

/// The subjects of `?s <p> <o_s_id>`, sorted, from the POST rows of that one
/// object. `None` declines: novelty with no tree to merge into.
fn collect_subjects_for_predicate_object_ref(
    ctx: &ExecutionContext<'_>,
    read: &PredicateRead<'_>,
    o_s_id: u64,
) -> Result<Option<Vec<u64>>> {
    let (p_id, g_id) = (read.p_id, read.g_id);
    // Cursor range: fixed (p_id, o_type, o_key), all o_i and s_id.
    let min_key = RunRecordV2 {
        s_id: SubjectId(0),
        o_key: o_s_id,
        p_id,
        t: 0,
        o_i: 0,
        o_type: OType::IRI_REF.as_u16(),
        g_id,
    };
    let max_key = RunRecordV2 {
        s_id: SubjectId(u64::MAX),
        o_key: o_s_id,
        p_id,
        t: u32::MAX,
        o_i: LIST_INDEX_NONE,
        o_type: OType::IRI_REF.as_u16(),
        g_id,
    };

    // We want SId output, but we must also load filter columns for row-level filtering.
    let mut out_cols = ColumnSet::EMPTY;
    out_cols.insert(ColumnId::SId);
    let mut internal = ColumnSet::EMPTY;
    internal.insert(ColumnId::PId);
    internal.insert(ColumnId::OType);
    internal.insert(ColumnId::OKey);
    internal.insert(ColumnId::OI);
    let projection = ColumnProjection {
        output: out_cols,
        internal,
    };

    let filter = BinaryFilter {
        p_id: Some(p_id),
        o_type: Some(OType::IRI_REF.as_u16()),
        o_key: Some(o_s_id),
        ..Default::default()
    };

    let Some(mut cursor) = read.cursor(ctx, &min_key, &max_key, filter, projection) else {
        return Ok(read.ops.is_none().then(Vec::new));
    };

    let mut out: Vec<u64> = Vec::new();
    while let Some(batch) = cursor
        .next_batch()
        .map_err(|e| QueryError::from_io("binary cursor", e))?
    {
        for i in 0..batch.row_count {
            out.push(batch.s_id.get_or(i, 0));
        }
    }

    out.sort_unstable();
    out.dedup();
    Ok(Some(out))
}

fn chunk_subjects(sorted: &[u64], max_span: u64, max_chunk: usize) -> Vec<&[u64]> {
    if sorted.is_empty() {
        return Vec::new();
    }
    let mut chunks = Vec::new();
    let mut start = 0;
    for i in 1..sorted.len() {
        let span = sorted[i].saturating_sub(sorted[start]);
        let size = i - start;
        if span > max_span || size >= max_chunk {
            chunks.push(&sorted[start..i]);
            start = i;
        }
    }
    chunks.push(&sorted[start..]);
    chunks
}

/// Run a chunked PSOT scan of `read`'s predicate over `subjects_sorted`
/// (sorted + deduped) and invoke `on_row` for each row whose subject is in
/// the set. `false` declines: novelty with no tree to merge into.
///
/// Shared scaffolding for the numeric-filter and label-collection passes: it
/// owns the subject chunking, per-chunk cursor construction, and `s_id`-set
/// membership test, so each caller supplies only its per-row body. PSOT key
/// comparison excludes `t`, so the `t: 0` upper bound spans all transactions.
fn for_each_subject_row_psot<F>(
    ctx: &ExecutionContext<'_>,
    read: &PredicateRead<'_>,
    subjects_sorted: &[u64],
    mut on_row: F,
) -> Result<bool>
where
    F: FnMut(u64, &ColumnBatch, usize) -> Result<()>,
{
    if subjects_sorted.is_empty() {
        return Ok(true);
    }
    let (p_id, g_id) = (read.p_id, read.g_id);
    // Caller provides sorted, deduplicated subjects (from intersect_many_sorted).
    let s_id_set: FxHashSet<u64> = subjects_sorted.iter().copied().collect();

    let mut needed = ColumnSet::EMPTY;
    needed.insert(ColumnId::SId);
    needed.insert(ColumnId::OType);
    needed.insert(ColumnId::OKey);
    let projection = ColumnProjection {
        output: needed,
        internal: ColumnSet::EMPTY,
    };

    const MAX_SPAN: u64 = 100_000;
    const MAX_CHUNK: usize = 1000;
    for chunk in chunk_subjects(subjects_sorted, MAX_SPAN, MAX_CHUNK) {
        let min_s = chunk[0];
        let max_s = *chunk.last().unwrap_or(&min_s);
        let min_key = RunRecordV2 {
            s_id: SubjectId::from_u64(min_s),
            o_key: 0,
            p_id,
            t: 0,
            o_i: 0,
            o_type: 0,
            g_id,
        };
        let max_key = RunRecordV2 {
            s_id: SubjectId::from_u64(max_s),
            o_key: u64::MAX,
            p_id,
            t: 0,
            o_i: LIST_INDEX_NONE,
            o_type: u16::MAX,
            g_id,
        };
        let filter = BinaryFilter {
            p_id: Some(p_id),
            ..Default::default()
        };
        let Some(mut cursor) = read.cursor(ctx, &min_key, &max_key, filter, projection) else {
            return Ok(read.ops.is_none());
        };

        while let Some(batch) = cursor
            .next_batch()
            .map_err(|e| QueryError::from_io("binary cursor", e))?
        {
            for i in 0..batch.row_count {
                let s_id = batch.s_id.get(i);
                if !s_id_set.contains(&s_id) {
                    continue;
                }
                on_row(s_id, &batch, i)?;
            }
        }
    }
    Ok(true)
}

/// Returns `Some(subjects)` whose value satisfies `> threshold`, or `None` to
/// decline the fast path (the caller falls back) when a row carries a numeric
/// o_type this lane can't compare by `o_key` against this threshold —
/// `XSD_INTEGER`, `XSD_DOUBLE`, and order-preserving inline decimals
/// (`XSD_DECIMAL_INLINE`, when the threshold encodes to a decimal key) are
/// comparable. Arena NumBig o_types (and decimals under a double threshold)
/// would be silently dropped by a naive `_ => false`, undercounting the filter;
/// declining keeps the result correct via the general path.
fn filter_subjects_by_numeric_gt(
    ctx: &ExecutionContext<'_>,
    read: &PredicateRead<'_>,
    subjects_sorted: &[u64],
    threshold: &FlakeValue,
) -> Result<Option<Vec<u64>>> {
    // This lane derives its row-comparison keys from a Long/Double threshold.
    // Any other threshold type (e.g. an xsd:decimal constant, now that the
    // detector can extract them) must DECLINE to the fallback — returning an
    // empty set would silently undercount instead of evaluating the filter.
    let (thr_i, thr_d) = match threshold {
        FlakeValue::Long(n) => (*n, *n as f64),
        // Nothing is greater than NaN (XPath F&O 3.1 §4.3.2).
        FlakeValue::Double(d) if d.is_nan() => return Ok(Some(Vec::new())),
        FlakeValue::Double(d) => (*d as i64, *d),
        _ => return Ok(None),
    };
    // A threshold below every i64 (e.g. -INF) keeps every integer; the
    // saturating cast above would otherwise drop i64::MIN.
    let all_integers = thr_d < i64::MIN as f64;
    let thr_i_key = fluree_db_core::value_id::ObjKey::encode_i64(thr_i).as_u64();
    // The double keys above the threshold, compared exactly (an integer
    // threshold beyond 2^53 included), and never NaN's.
    let double_keys = crate::fast_count::threshold_key_interval(
        OType::XSD_DOUBLE,
        crate::fast_count::NumericCompareOp::Gt,
        threshold,
    )
    .flatten();
    // Inline decimal rows compare in their own key order; a threshold with no
    // decimal key (a double) declines them.
    let decimal_keys = crate::fast_count::threshold_key_interval(
        OType::XSD_DECIMAL_INLINE,
        crate::fast_count::NumericCompareOp::Gt,
        threshold,
    );

    let mut keep: FxHashSet<u64> = FxHashSet::default();
    let mut saw_uncomparable_numeric = false;
    let merged = for_each_subject_row_psot(ctx, read, subjects_sorted, |s_id, batch, i| {
        let ot = OType::from_u16(batch.o_type.get_or(i, 0));
        let over_threshold = match ot {
            OType::XSD_INTEGER => all_integers || batch.o_key.get(i) > thr_i_key,
            OType::XSD_DOUBLE => {
                let k = batch.o_key.get(i);
                double_keys.is_some_and(|(lo, hi)| lo <= k && k <= hi)
            }
            OType::XSD_DECIMAL_INLINE => match decimal_keys {
                Some(interval) => {
                    let k = batch.o_key.get(i);
                    interval.is_some_and(|(lo, hi)| lo <= k && k <= hi)
                }
                None => {
                    saw_uncomparable_numeric = true;
                    false
                }
            },
            // Numeric but not o_key-comparable (arena big numerics, other
            // integer widths/floats): can't decide here.
            _ if ot.is_numeric() || ot.is_num_big() => {
                saw_uncomparable_numeric = true;
                false
            }
            // Genuinely non-numeric object: `?o > number` is a type
            // mismatch, so it is correctly a non-match.
            _ => false,
        };
        if over_threshold {
            keep.insert(s_id);
        }
        Ok(())
    })?;

    if saw_uncomparable_numeric || !merged {
        return Ok(None);
    }

    let mut out: Vec<u64> = keep.into_iter().collect();
    out.sort_unstable();
    Ok(Some(out))
}

/// `(subject, label, language)`.
type LabelRow = (u64, String, Option<String>);

/// The label rows of `subjects_sorted`.
/// `None` declines: novelty with no tree to merge into, a label that isn't a
/// string, or a language tag the index's dictionary doesn't hold.
fn collect_label_pairs(
    ctx: &ExecutionContext<'_>,
    read: &PredicateRead<'_>,
    subjects_sorted: &[u64],
) -> Result<Option<Vec<LabelRow>>> {
    let store = read.store;
    let dict_novelty = ctx.dict_novelty.as_ref();
    let mut out: Vec<LabelRow> = Vec::new();
    let mut unknown_language = false;
    let mut not_a_string = false;
    let merged = for_each_subject_row_psot(ctx, read, subjects_sorted, |s_id, batch, i| {
        let ot_u16 = batch.o_type.get_or(i, 0);
        let ot = OType::from_u16(ot_u16);
        if !matches!(ot, OType::XSD_STRING) && !ot.is_lang_string() {
            // The general pipeline orders a label that isn't a string.
            not_a_string = true;
            return Ok(());
        }
        let str_id = batch.o_key.get(i) as u32;
        // Watermark-based routing: novel IDs (above watermark) resolve from
        // DictNovelty; persisted IDs delegate to the store.
        let s = if let Some(dn) = dict_novelty.filter(|dn| dn.is_initialized()) {
            if str_id > dn.strings.watermark() {
                dn.strings
                    .resolve_string(str_id)
                    .map(std::string::ToString::to_string)
                    .ok_or_else(|| {
                        QueryError::Internal(format!(
                            "resolve_string_value: string id {str_id} not found in DictNovelty"
                        ))
                    })?
            } else {
                store
                    .resolve_string_value(str_id)
                    .map_err(|e| QueryError::Internal(format!("resolve_string_value: {e}")))?
            }
        } else {
            store
                .resolve_string_value(str_id)
                .map_err(|e| QueryError::Internal(format!("resolve_string_value: {e}")))?
        };
        let lang = if ot.is_lang_string() {
            let tag = store.resolve_lang_tag(ot_u16);
            unknown_language |= tag.is_none();
            tag.map(std::string::ToString::to_string)
        } else {
            None
        };
        out.push((s_id, s, lang));
        Ok(())
    })?;
    Ok((merged && !unknown_language && !not_a_string).then_some(out))
}
