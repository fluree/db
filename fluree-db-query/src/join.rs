//! Join operators for multi-pattern queries
//!
//! This module provides `NestedLoopJoinOperator` which implements nested-loop join
//! where left results drive right scans. It enforces var unification - shared
//! vars between left and right must match exactly.

mod replay;
mod wildcard;

use crate::binary_scan::{EmitMask, ResolvedIds};
use crate::binding::{Batch, Binding, RowAccess};
use crate::context::ExecutionContext;
use crate::dataset::ActiveGraphs;
use crate::error::{QueryError, Result};
use crate::fast_path_common::{
    branch_or_none, object_probe_covers, object_probe_lane_plan, overlay_holds_ops, p_id_or_none,
    subject_probe_lane_plan, LaneOutput, ObjectProbeOps, ProbeLanePlan, ProbeOps, RowFate,
};
use crate::group_aggregate::{binding_to_group_key_normalized, CompositeGroupKey};
use crate::ir::triple::{Ref, Term, TriplePattern};
use crate::object_binding::{
    equality_norm, is_arena_encoded, late_materialized_object_binding, materialized_object_binding,
    same_term, EqualityNorm, TermDicts,
};
use crate::operator::flush::FlushSchedule;
use crate::operator::inline::{apply_inline, extend_schema, InlineOperator};
use crate::operator::{
    compute_trimmed_vars, effective_schema, trim_batch, BoxedOperator, CountGroup, Operator,
    OperatorState,
};
use crate::union_fact::{FactRef, UnionFactSet};
use crate::var_registry::VarId;
use async_trait::async_trait;
use fluree_db_binary_index::format::run_record::LIST_INDEX_NONE;
use fluree_db_binary_index::read::batched_lookup::WildcardDirection;
use fluree_db_binary_index::{BinaryIndexStore, TermView};
use fluree_db_core::clock::Instant;
use fluree_db_core::o_type::OType;
use fluree_db_core::subject_id::SubjectId;
use fluree_db_core::value_id::ObjKind;
use fluree_db_core::{DatatypeDictId, GraphId, IndexType, ObjectBounds, Sid, BATCHED_JOIN_SIZE};
use rustc_hash::{FxBuildHasher, FxHashMap};
use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use tracing::Instrument;

/// Emit a debug flush summary only when the batched existence probe did non-trivial
/// work; the per-join success path is otherwise far too noisy for perf captures.
const BATCHED_EXISTS_DEBUG_MIN_ACCUM: usize = 8;

/// Routing-stamp site for the batched subject–object pair join (see
/// `fast_path_outcome`): `proceed` when a join of that shape runs batched,
/// `fallback:kill_switch` or `fallback:gate_declined` when it runs per row.
/// Rows whose object is not a reference take the per-row path either way.
pub const BATCHED_PAIR_JOIN_SITE: &str = "batched-pair-join";
const BATCHED_EXISTS_DEBUG_MIN_MS: u64 = 10;
/// Entries the decoded-key memo holds before it starts over.
const BATCHED_KEY_MEMO_CAP: usize = 1 << 18;
/// Roughly what one per-row scan costs in overlay-flake translations. A cold
/// eager lane translates its predicate's whole overlay extent up front, so a
/// final flush with fewer rows than `extent / COLD_LANE_FLAKES_PER_ROW` runs
/// per-row instead, where each row translates only its own matches.
const COLD_LANE_FLAKES_PER_ROW: usize = 8;
/// Matches the bound-object lane holds for one string object. A flush reads
/// an object's matches whole, so a string shared by more subjects than this
/// goes to the per-row scan, which streams them and stops when its consumer
/// does. A constant, not the row budget: an object takes the same path with
/// and without a `LIMIT`.
const OBJECT_PROBE_STRING_MATCH_CAP: usize = 1 << 16;
/// Matches the bound-object lane runs through inline operators between
/// cancellation checks. A filter that rejects them builds no row to stop at.
const OBJECT_PROBE_CANCEL_STRIDE: usize = 1 << 12;

/// The `(o_type, o_key)` a batched lane keys a left row on. The subject lanes
/// key a subject id as `(IRI_REF, s_id)`.
type LaneKey = (u16, u64);

/// The matches a bound-object flush holds for one object of `o_type`. Refs
/// and triple-term handles are read whole: a join to a large class is drained
/// far more often than it is sampled, and one walk serves every left row that
/// shares the class.
fn object_probe_match_cap(o_type: u16) -> usize {
    use fluree_db_core::o_type::OType;
    if o_type == OType::IRI_REF.as_u16() || o_type == OType::TRIPLE_TERM.as_u16() {
        usize::MAX
    } else {
        OBJECT_PROBE_STRING_MATCH_CAP
    }
}

/// Flags over a dense index range, allocated when the first is set.
#[derive(Default)]
struct LazyFlags(Vec<bool>);

impl LazyFlags {
    /// Set flag `at` of `len`.
    fn set(&mut self, at: usize, len: usize) {
        if self.0.is_empty() {
            self.0 = vec![false; len];
        }
        self.0[at] = true;
    }

    fn get(&self, at: usize) -> bool {
        self.0.get(at).copied().unwrap_or(false)
    }

    fn all(&self, range: std::ops::Range<usize>) -> bool {
        !self.0.is_empty() && self.0[range].iter().all(|&flag| flag)
    }

    fn count(&self) -> usize {
        self.0.iter().filter(|&&flag| flag).count()
    }
}

fn checked_join_count(count: u64, additional: u64) -> Result<u64> {
    count
        .checked_add(additional)
        .ok_or_else(|| QueryError::execution("COUNT(*) overflow in nested-loop join drain_count"))
}

/// Counts folded once per driving row, after all matching right rows have been
/// checked. Runtime fallback batches use the same normalized group keys.
struct GroupedCountDrain {
    left_columns: Vec<usize>,
    output_columns: Vec<usize>,
    groups: hashbrown::HashMap<CompositeGroupKey, CountGroup, FxBuildHasher>,
    key: CompositeGroupKey,
    graph_view: Option<TermView>,
    counted_rows: u64,
}

impl GroupedCountDrain {
    fn add_row(&mut self, batch: &Batch, row: usize, count: u64, from_left: bool) -> Result<()> {
        if count == 0 {
            return Ok(());
        }
        let columns = if from_left {
            &self.left_columns
        } else {
            &self.output_columns
        };
        self.key.0.clear();
        let dicts = self.graph_view.as_ref().map(TermDicts::of_view);
        for &col in columns {
            self.key.0.push(binding_to_group_key_normalized(
                batch.get_by_col(row, col),
                dicts,
                self.graph_view.as_ref(),
            )?);
        }
        let (_, group) = self
            .groups
            .raw_entry_mut()
            .from_key(&self.key)
            .or_insert_with(|| {
                (
                    self.key.clone(),
                    CountGroup {
                        keys: columns
                            .iter()
                            .map(|&col| batch.get_by_col(row, col).clone())
                            .collect(),
                        count: 0,
                    },
                )
            });
        group.count = checked_join_count(group.count, count)?;
        Ok(())
    }

    fn record_growth(&self, ctx: &ExecutionContext<'_>, groups_before: usize) -> Result<()> {
        ctx.record_alloc((self.groups.len() - groups_before) * crate::context::GROUP_EST_BYTES);
        ctx.checkpoint()
    }
}

/// Prepared per-leaf inputs shared by the batched probe paths and the range
/// semijoin walk: the opened leaf and its leaf-id hash.
/// [`LeafScan::load_leaflet`] reads one leaflet through it, so a leaflet the
/// cache holds decoded is served without reading the leaf at all.
pub(crate) struct LeafScan {
    handle: Box<dyn fluree_db_binary_index::read::leaf_access::LeafHandle>,
    leaf_id: u128,
}

impl LeafScan {
    pub(crate) fn dir(&self) -> &fluree_db_binary_index::format::leaf::DecodedLeafDirV3 {
        self.handle.dir()
    }

    /// Load one leaflet's `proj` columns, through the store's leaflet cache
    /// when it has one, and replay it to `replay_to` on a historical read. An
    /// empty-after-retract leaflet starts empty so the replay can rebuild it.
    /// Charges `tracker` one index touch for the read, as the cursor does.
    pub(crate) fn load_leaflet(
        &self,
        store: &BinaryIndexStore,
        leaflet_idx: usize,
        proj: &fluree_db_binary_index::ColumnProjection,
        replay_to: Option<i64>,
        tracker: &fluree_db_core::Tracker,
    ) -> Result<fluree_db_binary_index::ColumnBatch> {
        use fluree_db_binary_index::read::column_loader::{
            load_columns_cached_via_handle, LeafletDecodeSpec,
        };

        crate::fast_path_common::charge_leaflet(tracker)?;

        let dir = self.handle.dir();
        let entry = &dir.entries[leaflet_idx];
        let batch = if entry.row_count == 0 {
            fluree_db_binary_index::ColumnBatch::empty()
        } else {
            match store.leaflet_cache() {
                Some(cache) => {
                    let spec = LeafletDecodeSpec {
                        leaf_id: self.leaf_id,
                        leaflet_idx: u32::try_from(leaflet_idx).map_err(|_| {
                            QueryError::Internal("leaflet idx exceeds u32".to_string())
                        })?,
                        order: dir.order,
                        decode_set: proj.effective(),
                    };
                    load_columns_cached_via_handle(self.handle.as_ref(), cache, spec)
                }
                None => self.handle.load_columns(leaflet_idx, proj, dir.order),
            }
            .map_err(|e| QueryError::from_io("load columns", e))?
        };
        let Some(to_t) = replay_to else {
            return Ok(batch);
        };
        let replayed = fluree_db_binary_index::replay_leaflet_at_t_with(
            &batch,
            entry,
            to_t,
            dir.order,
            || self.handle.load_sidecar_segment(leaflet_idx),
        )
        .map_err(|e| QueryError::Internal(format!("replay leaflet: {e}")))?;
        Ok(replayed.unwrap_or(batch))
    }
}

/// Read-only view of a single joined row — a stored left-batch row plus the
/// right-scan tail bindings — addressed through `combined_schema`. Lets the
/// batched-join fast path evaluate inline FILTERs without materializing a
/// `combined: Vec<Binding>` per match.
///
/// Column layout matches `combined_schema = left_schema ++ right_new_vars`:
/// positions `< left_len` resolve against the left batch (whose schema is
/// exactly `left_schema`, so a combined position is also the left column index);
/// positions `>= left_len` index into the right tail.
struct CombinedRowView<'a> {
    left_batch: &'a Batch,
    left_row: usize,
    left_len: usize,
    right: &'a [Binding],
    schema: &'a [VarId],
}

impl RowAccess for CombinedRowView<'_> {
    fn get(&self, var: VarId) -> Option<&Binding> {
        let pos = self.schema.iter().position(|&v| v == var)?;
        if pos < self.left_len {
            Some(self.left_batch.get_by_col(self.left_row, pos))
        } else {
            self.right.get(pos - self.left_len)
        }
    }

    fn for_each_binding(&self, f: &mut dyn FnMut(VarId, &Binding)) {
        for (pos, var) in self.schema.iter().enumerate() {
            let b = if pos < self.left_len {
                Some(self.left_batch.get_by_col(self.left_row, pos))
            } else {
                self.right.get(pos - self.left_len)
            };
            if let Some(b) = b {
                f(*var, b);
            }
        }
    }
}

/// Apply inline FILTER operators against a joined row view.
///
/// Only valid when `ops` contains no `Bind` — the batched-join fast path is
/// gated on that, since a Bind would need to append/clobber a column on a
/// materialized row.
fn apply_inline_filters_view<R: RowAccess>(
    ops: &[InlineOperator],
    row: &R,
    ctx: &ExecutionContext<'_>,
) -> Result<bool> {
    for op in ops {
        match op {
            InlineOperator::Filter(expr) => {
                if !expr.eval_to_bool_non_strict(row, Some(ctx))? {
                    return Ok(false);
                }
            }
            InlineOperator::Bind { .. } => {
                return Err(QueryError::Internal(
                    "apply_inline_filters_view: Bind not supported on the batched-join fast path"
                        .into(),
                ));
            }
        }
    }
    Ok(true)
}

pub(crate) fn prepare_leaf_for_scan(
    store: &BinaryIndexStore,
    leaf_entry: &fluree_db_binary_index::format::branch::LeafEntry,
    need_replay: bool,
) -> Result<LeafScan> {
    let handle = store
        .open_leaf_handle(
            &leaf_entry.leaf_cid,
            leaf_entry.sidecar_cid.as_ref(),
            need_replay,
        )
        .map_err(|e| QueryError::Internal(format!("open leaf: {e}")))?;
    let leaf_id = xxhash_rust::xxh3::xxh3_128(leaf_entry.leaf_cid.to_bytes().as_ref());
    Ok(LeafScan { handle, leaf_id })
}

/// Whether a PSOT leaf can hold any of the sorted `s_ids` under `p_id`,
/// judged from its branch keys before the leaf is opened. The keys bound
/// `p_id`'s subjects, open-ended where the leaf starts or ends inside another
/// predicate. A history replay is never declined: the writers widen keys over
/// the history they keep (#1624), but the probe does not lean on that to
/// reach a subject that exists only at an earlier `t`.
fn psot_leaf_may_hold_subjects(
    leaf: &fluree_db_binary_index::format::branch::LeafEntry,
    p_id: u32,
    s_ids: &[u64],
    replays_history: bool,
) -> bool {
    if replays_history {
        return true;
    }
    let (first, last) = (&leaf.first_key, &leaf.last_key);
    if first.p_id > p_id || last.p_id < p_id {
        return false;
    }
    let lo = if first.p_id == p_id {
        first.s_id.as_u64()
    } else {
        0
    };
    let hi = if last.p_id == p_id {
        last.s_id.as_u64()
    } else {
        u64::MAX
    };
    holds_any_subject(s_ids, lo, hi)
}

/// [`psot_leaf_may_hold_subjects`] for a SPOT leaf, whose keys bound its
/// subjects directly.
fn spot_leaf_may_hold_subjects(
    leaf: &fluree_db_binary_index::format::branch::LeafEntry,
    s_ids: &[u64],
    replays_history: bool,
) -> bool {
    replays_history
        || holds_any_subject(
            s_ids,
            leaf.first_key.s_id.as_u64(),
            leaf.last_key.s_id.as_u64(),
        )
}

/// Whether any of the sorted `s_ids` lies in `[lo, hi]`.
fn holds_any_subject(s_ids: &[u64], lo: u64, hi: u64) -> bool {
    let next = s_ids.partition_point(|&s| s < lo);
    s_ids.get(next).is_some_and(|&s| s <= hi)
}

/// The row range of `p_id` in a PSOT leaflet; the whole leaflet when it holds
/// one predicate.
///
/// `p_const` is taken over the live rows. A history replay can restore rows
/// of another predicate (indexes built before v4.1.6 filed a fully retracted
/// predicate's history under the next predicate's leaflet), so a replayed
/// leaflet is walked.
fn psot_predicate_run(
    batch: &fluree_db_binary_index::ColumnBatch,
    entry: &fluree_db_binary_index::format::leaf::LeafletDirEntryV3,
    p_id: u32,
    replays_history: bool,
) -> (usize, usize) {
    let row_count = batch.row_count;
    if entry.p_const == Some(p_id) && !replays_history {
        return (0, row_count);
    }
    let p_start = (0..row_count)
        .position(|i| batch.p_id.get_or(i, 0) >= p_id)
        .unwrap_or(row_count);
    let p_end = (p_start..row_count)
        .position(|i| batch.p_id.get_or(i, 0) > p_id)
        .map_or(row_count, |offset| p_start + offset);
    (p_start, p_end)
}

/// Successive subject runs within the subject-sorted rows `[start, end)` of a
/// PSOT batch. Targets must ascend: each search gallops forward from where the
/// previous run ended, so dense wanted sets cost O(1) per subject and sparse
/// ones O(log gap), instead of two searches over the whole range per subject.
struct SubjectRuns<'a> {
    s_id: &'a fluree_db_binary_index::read::column_types::ColumnData<u64>,
    pos: usize,
    end: usize,
}

impl<'a> SubjectRuns<'a> {
    fn new(batch: &'a fluree_db_binary_index::ColumnBatch, start: usize, end: usize) -> Self {
        Self {
            s_id: &batch.s_id,
            pos: start,
            end,
        }
    }

    /// Rows holding `target`; empty when absent.
    fn next_run(&mut self, target: u64) -> std::ops::Range<usize> {
        let start = self.gallop(self.pos, |s| s < target);
        let end = self.gallop(start, |s| s <= target);
        self.pos = end;
        start..end
    }

    /// First row in `[from, end)` where `before` fails; `before` must hold on
    /// a prefix of the rows.
    #[inline]
    fn gallop(&self, from: usize, before: impl Fn(u64) -> bool) -> usize {
        let mut lo = from;
        let mut hi = from;
        let mut step = 1;
        while hi < self.end && before(self.s_id.get(hi)) {
            lo = hi + 1;
            hi = lo + step;
            step *= 2;
        }
        let mut hi = hi.min(self.end);
        while lo < hi {
            let mid = usize::midpoint(lo, hi);
            if before(self.s_id.get(mid)) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    }
}

#[derive(Clone, Debug)]
pub(crate) struct BatchedSubjectProbeMatch {
    pub subject_id: u64,
    pub object: Option<Binding>,
    /// The fact's list place; `LIST_INDEX_NONE` when it is not a list item.
    pub o_i: u64,
}

#[derive(Clone, Debug)]
pub(crate) struct BatchedSpotStarMatch {
    pub subject_id: u64,
    pub predicate_idx: usize,
    pub object: Option<Binding>,
}

pub(crate) struct SpotStarPredicateParams<'a> {
    pub predicate_idx: usize,
    pub pred_sid: Sid,
    pub object_bounds: Option<&'a ObjectBounds>,
    pub bound_object: Option<&'a Term>,
    pub emit_object: bool,
}

pub(crate) fn make_dict_overlay(
    ctx: &ExecutionContext<'_>,
    store: &Arc<BinaryIndexStore>,
) -> Option<crate::dict_overlay::DictOverlay> {
    ctx.dict_novelty().map(|dn| {
        crate::dict_overlay::DictOverlay::new(
            ctx.terms().graph_view_in(store, ctx.binary_g_id),
            Arc::clone(dn),
        )
    })
}

/// Create a right-side scan operator for a join.
///
/// Wraps the scan in a [`DatasetOperator`](crate::dataset_operator::DatasetOperator)
/// so that multi-graph fanout is handled transparently.
#[allow(clippy::too_many_arguments)]
fn make_right_scan(
    pattern: TriplePattern,
    object_bounds: Option<ObjectBounds>,
    emit: EmitMask,
    inline_ops: Vec<InlineOperator>,
    index_hint: Option<IndexType>,
    resolved: Option<ResolvedIds>,
    mode: crate::temporal_mode::TemporalMode,
    hide_list_members: bool,
) -> Box<dyn Operator> {
    let mut builder = crate::dataset_operator::ScanDatasetBuilder::new(
        pattern,
        object_bounds,
        inline_ops,
        emit,
        index_hint,
        mode,
    )
    .with_resolved_ids(resolved);
    if hide_list_members {
        builder = builder.hiding_list_members();
    }
    Box::new(crate::dataset_operator::DatasetOperator::from_scan(builder))
}

/// Position in a triple pattern (subject, predicate, object)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PatternPosition {
    Subject,
    Predicate,
    Object,
}

/// Binding instruction for right pattern
///
/// When executing the right pattern, substitute the value from left_col
/// into the specified position.
#[derive(Debug, Clone)]
pub struct BindInstruction {
    /// Position in right pattern to bind
    pub position: PatternPosition,
    /// Column index in left batch to get value from
    pub left_col: usize,
}

/// Unification check for shared variables
///
/// After right scan returns results, verify that the value at right_col
/// matches the value at left_col for shared variables.
#[derive(Debug, Clone)]
pub struct UnifyInstruction {
    /// Column index in left batch
    pub left_col: usize,
    /// Column index in right batch
    pub right_col: usize,
}

/// What [`substitute_binding`] did with one correlated value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Substitution {
    /// The slot now holds the value.
    Bound,
    /// The slot stays a variable: the value constrains nothing (unbound or
    /// poisoned — callers screen poisoned rows first), or it is an encoded
    /// value the context cannot decode (no graph view). A caller
    /// must then correlate the slot by term equality on the scan's output.
    Free,
    /// No triple holds this value in this slot: a literal as a subject or
    /// predicate, or a value that is not an RDF term (a list, map, path or
    /// relationship). The slot stays a variable.
    Unmatchable,
}

/// Substitute one correlated left-row value into `pattern`'s `position`.
///
/// The one place a row's value becomes a scan constant, for every correlated
/// scan — the nested-loop join's right side and OPTIONAL's per-row lookup —
/// so a value binds the same way whichever operator carries the correlation
/// and whichever form the row holds it in. Encoded (late-materialized) ids
/// decode through the graph view `gv` (novelty-aware), into any position: an IRI that one
/// pattern reaches as a predicate (`EncodedPid`) is a subject or object to
/// another, and the reverse. A value it cannot decode stays free
/// ([`Substitution::Free`]) for the caller to correlate by term equality;
/// left free and uncorrelated it would match every row of the slot.
///
/// Literals keep the join's term rule: a string binding pushes its datatype or
/// language tag down with its value; numeric and other values push the value
/// alone, so they still match across numeric subtypes.
///
/// A persisted store id bound into the subject or object is also recorded in
/// `resolved`, so a scan of the same store can take it instead of looking up
/// the IRI it decoded to.
pub(crate) fn substitute_binding(
    pattern: &mut TriplePattern,
    position: PatternPosition,
    binding: &Binding,
    gv: Option<&TermView>,
    resolved: &mut Option<ResolvedIds>,
) -> Result<Substitution> {
    let resolve_subject = |gv: &TermView, s_id: u64| -> Result<Arc<str>> {
        let iri = gv.resolve_subject_iri(s_id).map_err(|e| {
            tracing::debug!(s_id, error = %e, "failed to resolve encoded subject binding");
            QueryError::dictionary_lookup(format!(
                "correlated binding: resolve subject IRI for s_id={s_id}: {e}"
            ))
        })?;
        Ok(Arc::from(iri))
    };
    let resolve_predicate =
        |gv: &TermView, p_id: u32| gv.store().resolve_predicate_iri(p_id).map(Arc::from);

    match position {
        PatternPosition::Subject | PatternPosition::Predicate => {
            let value = match binding {
                Binding::Sid { sid, .. } => Ref::Sid(sid.clone()),
                Binding::IriMatch { iri, .. } | Binding::Iri(iri) => {
                    // Ref::Iri so the scan can encode it for each target ledger
                    Ref::Iri(iri.clone())
                }
                Binding::EncodedSid { s_id, .. } => match gv {
                    Some(gv) => Ref::Iri(resolve_subject(gv, *s_id)?),
                    None => return Ok(Substitution::Free),
                },
                Binding::EncodedPid { p_id } => {
                    match gv.and_then(|gv| resolve_predicate(gv, *p_id)) {
                        Some(iri) => Ref::Iri(iri),
                        None => return Ok(Substitution::Free),
                    }
                }
                Binding::Unbound | Binding::Poisoned => return Ok(Substitution::Free),
                Binding::Grouped(_) => return Err(grouped_in_substitution()),
                Binding::Lit { .. }
                | Binding::EncodedLit { .. }
                | Binding::Path { .. }
                | Binding::Rel(_)
                | Binding::List(_)
                | Binding::Map(_) => return Ok(Substitution::Unmatchable),
            };
            if position == PatternPosition::Subject {
                pattern.s = value;
            } else {
                pattern.p = value;
            }
        }
        PatternPosition::Object => match binding {
            Binding::Sid { sid, .. } => {
                pattern.o = Term::Sid(sid.clone());
            }
            Binding::IriMatch { iri, .. } | Binding::Iri(iri) => {
                // Term::Iri so the scan can encode it for each target ledger
                pattern.o = Term::Iri(iri.clone());
            }
            Binding::Lit { val, dtc, .. } => {
                pattern.o = Term::Value(val.clone());
                // A string binding is one RDF term: `"bob"`, `"bob"@en`,
                // `"bob"^^xsd:anyURI` and `"bob"^^ex:custom` share a
                // dictionary key and must not probe each other's rows.
                // Numeric/other constraints are left off so cross-subtype
                // matching stays as before.
                if crate::binding::is_string_dict_term(binding) {
                    pattern.dtc = Some(dtc.clone());
                }
            }
            Binding::EncodedLit {
                o_kind,
                o_key,
                p_id,
                dt_id,
                lang_id,
                arena_g_id,
                ..
            } => {
                // Decode the encoded literal (novelty-aware via BinaryGraphView).
                // Must use decode_value_from_kind with the correct (o_kind, dt_id,
                // lang_id) — dt_id is a DatatypeDictId, NOT an o_type. p_id is
                // needed for NUM_BIG per-predicate arena lookup.
                let Some(gv) = gv else {
                    return Ok(Substitution::Free);
                };
                let val = gv
                    .decode_value_from_kind(*o_kind, *o_key, *p_id, *dt_id, *lang_id, *arena_g_id)
                    .map_err(|e| {
                        tracing::debug!(
                            o_kind,
                            o_key,
                            p_id,
                            dt_id,
                            lang_id,
                            error = %e,
                            "failed to decode encoded object binding"
                        );
                        QueryError::dictionary_lookup(format!(
                            "correlated object binding decode: o_kind={o_kind}, o_key={o_key}, \
                             p_id={p_id}, dt_id={dt_id}, lang_id={lang_id}: {e}"
                        ))
                    })?;
                pattern.o = Term::Value(val);
                // Same term-identity rule as the `Lit` arm: a string binding
                // probes only rows with its exact tag / datatype.
                //
                // Read straight off the encoded triple: the datatype id already
                // names the datatype, so this needs no `OTypeRegistry` (a
                // 15-element `Vec`, and `decode_value_from_kind` above builds
                // one already). Only the three reserved string-dictionary ids
                // can appear here — `late_materialized_object_binding` keeps
                // every other string datatype materialized, so those reach the
                // `Lit` arm above instead.
                let dt = DatatypeDictId::from_u16(*dt_id);
                let dtc = if !crate::binding::is_string_dict_term(binding) {
                    None
                } else if dt == DatatypeDictId::LANG_STRING {
                    gv.store()
                        .lang_tag_for_id(*lang_id)
                        .map(|tag| fluree_db_core::DatatypeConstraint::LangTag(Arc::from(tag)))
                } else {
                    let sid = crate::eval::rdf::reserved_datatype_sid(dt);
                    // Unreachable fallback by the argument above: only the three
                    // reserved ids can appear on an encoded string-dict binding,
                    // and the two non-langString ones both have well-known Sids.
                    // Loud when a future widening of the encoded set forgets
                    // this probe site.
                    debug_assert!(
                        sid.is_some(),
                        "encoded string-dict binding carries non-reserved \
                         dt_id {dt_id}; late_materialized_object_binding \
                         keeps those datatypes materialized"
                    );
                    sid.or_else(|| gv.store().dt_sids().get(*dt_id as usize).cloned())
                        .map(fluree_db_core::DatatypeConstraint::Explicit)
                };
                if dtc.is_some() {
                    pattern.dtc = dtc;
                }
            }
            Binding::EncodedSid { s_id, .. } => match gv {
                Some(gv) => pattern.o = Term::Iri(resolve_subject(gv, *s_id)?),
                None => return Ok(Substitution::Free),
            },
            Binding::EncodedPid { p_id } => match gv.and_then(|gv| resolve_predicate(gv, *p_id)) {
                // An encoded predicate IRI as an object IRI.
                Some(iri) => pattern.o = Term::Iri(iri),
                None => return Ok(Substitution::Free),
            },
            Binding::Unbound | Binding::Poisoned => return Ok(Substitution::Free),
            Binding::Grouped(_) => return Err(grouped_in_substitution()),
            Binding::Path { .. } => {
                // A path value is never a join key.
                debug_assert!(false, "Path binding in correlated substitution");
                return Ok(Substitution::Unmatchable);
            }
            // A list/map/relationship value can legitimately flow through a
            // subquery boundary (e.g. `WITH collect(x) AS l`,
            // `relationships(p)`). None is a valid triple term.
            Binding::Rel(_) | Binding::List(_) | Binding::Map(_) => {
                return Ok(Substitution::Unmatchable);
            }
        },
    }
    if let (Binding::EncodedSid { s_id, .. }, Some(gv)) = (binding, gv) {
        if position != PatternPosition::Predicate && gv.is_persisted_subject_id(*s_id) {
            let ids = resolved.get_or_insert(ResolvedIds {
                store_id: gv.store().store_id(),
                subject: None,
                object: None,
            });
            if position == PatternPosition::Subject {
                ids.subject = Some(*s_id);
            } else {
                ids.object = Some(*s_id);
            }
        }
    }
    Ok(Substitution::Bound)
}

/// A per-group list never leaves a grouping stage (the plan-time
/// `Grouping::first_ungrouped_read` check); leaving the slot a variable would
/// match anything.
fn grouped_in_substitution() -> QueryError {
    QueryError::Internal(
        "grouped (list-valued) binding reached a correlated substitution".to_string(),
    )
}

/// Routing-stamp site of the nested-loop join's batched probe lanes over one
/// graph (subject, object and existence probes).
pub const NESTED_LOOP_BATCHED_SITE: &str = "nested-loop-batched";

/// Routing-stamp site of the same probes over a default graph of several
/// graphs of one ledger ([`UnionProbe`]).
pub const NESTED_LOOP_BATCHED_UNION_SITE: &str = "nested-loop-batched-union";

/// One row a batched subject probe matched ([`NestedLoopJoinOperator::scan_matches`]).
struct SubjectMatch<'m> {
    /// The probed subject.
    s_id: u64,
    /// The accumulated left rows that probed it.
    accum: &'m [usize],
    /// The object the row binds.
    object: &'m Binding,
    /// The fact's list place; `LIST_INDEX_NONE` when it is not a list item.
    o_i: u64,
}

/// The batched probes over a default graph of several graphs of one ledger
/// (`IndexScope::Union`): each member's leaves are probed under the context
/// `DatasetOperator` would give it (its graph, novelty and `t`), and the
/// matches become one row per fact of the union ([`UnionFactSet`], the key
/// the general plan's dedup uses). `plans` holds one probe plan per member, in
/// `ctx.active_graphs()` order.
struct UnionProbe {
    plans: Vec<ProbeLanePlan>,
}

/// Where a batched subject probe reads: one graph's PSOT leaves (a pooled
/// graph's run of the pooled GSPO), or every member of a union
/// ([`UnionProbe`]).
enum SubjectProbeSource<'b> {
    One {
        branch: &'b fluree_db_binary_index::BranchManifest,
        leaf_range: std::ops::Range<usize>,
        pooled_graph: Option<GraphId>,
        probe_ops: Option<ProbeOps>,
    },
    Union(Arc<UnionProbe>),
}

/// A match a union probe collected from one member, before the union keeps
/// one row per fact.
struct UnionMatch {
    /// The probed key: a subject (subject and existence probes) or an object
    /// (the object probe's `objs` index).
    key: u64,
    member: usize,
    /// The term the row binds, as the member's probe bound it: encoded where
    /// the index holds it encoded. The union's term view decodes it later,
    /// and the fact is keyed on it through [`UnionFactSet::insert`], which keys an
    /// arena literal (it carries its graph) by value.
    object: Binding,
    o_i: u64,
}

impl UnionMatch {
    fn new(key: u64, member: usize, object: &Binding, o_i: u64) -> Self {
        Self {
            key,
            member,
            object: object.clone(),
            o_i,
        }
    }

    fn list_index(&self) -> Option<u64> {
        (self.o_i != LIST_INDEX_NONE).then_some(self.o_i)
    }
}

/// The matches a union probe keeps, in member order: every match of a key
/// only one member matched (a graph holds each fact once), and the first row
/// of each fact of a key two or more members matched. `insert` puts the fact a
/// match is into a set of facts of `bindings` bindings
/// ([`UnionFactSet::insert`]).
fn union_keep(
    matches: &[UnionMatch],
    bindings: usize,
    mut insert: impl FnMut(&mut UnionFactSet, &UnionMatch) -> Result<bool>,
) -> Result<Vec<bool>> {
    let mut first_member: FxHashMap<u64, (usize, bool)> = FxHashMap::default();
    for m in matches {
        let entry = first_member.entry(m.key).or_insert((m.member, false));
        if entry.0 != m.member {
            entry.1 = true;
        }
    }
    let mut seen = UnionFactSet::new(bindings);
    matches
        .iter()
        .map(|m| Ok(!first_member[&m.key].1 || insert(&mut seen, m)?))
        .collect()
}

/// Identifies the source of a left row in `pending_output`.
#[derive(Debug, Clone)]
enum BatchRef {
    /// Left row is in `self.stored_left_batches[idx]`
    Stored(usize),
}

/// Check if the right pattern is eligible for batched subject join.
///
/// Eligible patterns have shape: `(?s, fixed_p, ?o)` where subject is bound
/// from the left, predicate is fixed (Ref::Sid), object is a new unbound
/// variable, with no datatype/language constraints.
fn is_batched_eligible(
    bind_instructions: &[BindInstruction],
    right_pattern: &TriplePattern,
) -> bool {
    // Subject must have a BindInstruction (bound from left)
    let has_subject_bind = bind_instructions
        .iter()
        .any(|b| b.position == PatternPosition::Subject);
    // Predicate must be fixed (Ref::Sid)
    let pred_fixed = right_pattern.p.is_sid();
    // Object must be a variable
    let obj_is_var = matches!(&right_pattern.o, Term::Var(_));
    // No BindInstruction for Object (object is a new variable, not shared)
    let no_obj_bind = !bind_instructions
        .iter()
        .any(|b| b.position == PatternPosition::Object);
    // No datatype or language constraints
    let no_constraint = right_pattern.dtc.is_none();

    has_subject_bind && pred_fixed && obj_is_var && no_obj_bind && no_constraint
}

/// Check if the right pattern is eligible for batched object join.
///
/// Eligible patterns have shape: `(?s_new, fixed_p, ?o_shared)` where:
/// - object is bound from the left (BindInstruction for Object)
/// - predicate is fixed (Ref::Sid)
/// - subject is a new unbound variable (no BindInstruction for Subject)
/// - no object bounds or datatype/language constraints
///
/// This enables one batched probe of the predicate's POST rows for a set of
/// bound objects (refs, string terms and triple-term handles) rather than
/// opening one scan per left row.
fn is_batched_object_eligible(
    bind_instructions: &[BindInstruction],
    right_pattern: &TriplePattern,
    has_object_bounds: bool,
) -> bool {
    // Object must have a BindInstruction (bound from left)
    let has_object_bind = bind_instructions
        .iter()
        .any(|b| b.position == PatternPosition::Object);
    // Subject must NOT be bound from left (new variable)
    let no_subject_bind = !bind_instructions
        .iter()
        .any(|b| b.position == PatternPosition::Subject);
    // Predicate must be fixed (Ref::Sid)
    let pred_fixed = right_pattern.p.is_sid();
    // Subject must be a variable
    let subj_is_var = matches!(&right_pattern.s, Ref::Var(_));
    // Object must be a variable (shared var)
    let obj_is_var = matches!(&right_pattern.o, Term::Var(_));
    // No object bounds (no FILTER range pushdown)
    let no_bounds = !has_object_bounds;
    // No datatype or language constraints
    let no_constraint = right_pattern.dtc.is_none();

    has_object_bind
        && no_subject_bind
        && pred_fixed
        && subj_is_var
        && obj_is_var
        && no_bounds
        && no_constraint
}

/// Check if the right pattern is eligible for a batched subject existence join.
///
/// Eligible patterns have shape: `(?s, fixed_p, fixed_o)` where subject is bound
/// from the left, predicate is fixed, object is fixed, and the join emits no new
/// right-side variables. This lets us probe PSOT once for a batch of subjects
/// instead of opening one scan per left row for existence checks such as
/// `?person rdf:type :Person`.
fn is_batched_subject_exists_eligible(
    bind_instructions: &[BindInstruction],
    right_pattern: &TriplePattern,
) -> bool {
    let has_subject_bind = bind_instructions
        .iter()
        .any(|b| b.position == PatternPosition::Subject);
    let pred_fixed = right_pattern.p.is_sid();
    let obj_fixed = !matches!(&right_pattern.o, Term::Var(_));
    let no_obj_bind = !bind_instructions
        .iter()
        .any(|b| b.position == PatternPosition::Object);
    // An `f:reifies*` chain tags a constant ref object with an explicit `@id`
    // datatype so the lookup key encodes as a ref. The probe compares a ref
    // constant against ref values only (`term_matches_probe_value`), so that
    // constraint is already enforced and must not cost the lane: without it
    // every reifier candidate of a predicate-only or object-bound quoted
    // triple opened its own point scan.
    let no_constraint = match &right_pattern.dtc {
        None => true,
        Some(fluree_db_core::DatatypeConstraint::Explicit(dt)) => {
            matches!(&right_pattern.o, Term::Sid(_) | Term::Iri(_))
                && *dt == fluree_db_core::edge::id_datatype_sid()
        }
        Some(_) => false,
    };

    has_subject_bind && pred_fixed && obj_fixed && no_obj_bind && no_constraint
}

/// Check if the right pattern is eligible for a batched subject–object pair
/// join: `(?s, fixed_p, ?o)` with both `?s` and `?o` bound from the left, the
/// step that closes a cycle (`?x :advisor ?y . ?y :teacherOf ?z . ?x
/// :takesCourse ?z`). The per-row path opens one scan per left row for it.
///
/// Only the shape is checked here. Rows whose object is not a reference take
/// the per-row path at runtime, since the lane matches by reference id and
/// literals keep the scan's term rules.
fn is_batched_pair_eligible(
    bind_instructions: &[BindInstruction],
    right_pattern: &TriplePattern,
    has_object_bounds: bool,
) -> bool {
    let bound = |position| bind_instructions.iter().any(|b| b.position == position);
    bound(PatternPosition::Subject)
        && bound(PatternPosition::Object)
        && right_pattern.p.is_sid()
        && matches!(&right_pattern.s, Ref::Var(_))
        && matches!(&right_pattern.o, Term::Var(_))
        && !has_object_bounds
        && right_pattern.dtc.is_none()
}
/// Matched subjects of one bound-object flush, one list per probed object.
enum ObjectMatches {
    /// Subject ids; a row binds one as `EncodedSid`.
    Encoded(Vec<Vec<u64>>),
    /// Decoded subjects, for eager callers: each match is resolved once,
    /// however many left rows share its object.
    Decoded(Vec<Vec<Binding>>),
}

impl ObjectMatches {
    fn len(&self, list: usize) -> usize {
        match self {
            Self::Encoded(lists) => lists[list].len(),
            Self::Decoded(lists) => lists[list].len(),
        }
    }

    fn binding(&self, list: usize, at: usize) -> Binding {
        match self {
            Self::Encoded(lists) => Binding::encoded_sid(lists[list][at]),
            Self::Decoded(lists) => lists[list][at].clone(),
        }
    }

    fn extend_into(&self, list: usize, range: std::ops::Range<usize>, out: &mut Vec<Binding>) {
        match self {
            Self::Encoded(lists) => {
                out.extend(lists[list][range].iter().map(|&s| Binding::encoded_sid(s)));
            }
            Self::Decoded(lists) => out.extend_from_slice(&lists[list][range]),
        }
    }
}

/// One object type's share of a bound-object flush: its distinct keys in
/// order, and each key's list in [`ObjectMatches`].
struct ObjectProbeGroup {
    o_type: u16,
    keys: Vec<u64>,
    lists: Vec<u32>,
}

/// A bound-object flush's matches, not yet built into rows. A hub object can
/// match far more rows than the consumer reads, so rows are built a batch at
/// a time ([`NestedLoopJoinOperator::next_object_probe_step`]).
struct PendingObjectEmit {
    matches: ObjectMatches,
    /// Lists whose object passed [`object_probe_match_cap`]: they hold
    /// nothing, and each left row on one opens the per-row scan in its turn.
    streamed: LazyFlags,
    /// Per accumulator entry, its object's list in `matches`.
    entry_list: Vec<u32>,
    /// The accumulator entry and the match within its list to build next.
    next_entry: usize,
    next_match: usize,
}

/// What a bound-object flush's pending matches yield next.
enum ObjectProbeStep {
    Rows(Batch),
    /// The next left row, `(stored batch, row)`, is on a streamed object.
    PerRow(usize, usize),
    /// No row built; the matches may be spent.
    Idle,
}

/// Bind-join operator for nested-loop join
///
/// For each row from the left operator, substitutes bound variables into
/// the right pattern, executes a scan, and combines results.
///
/// # Var Unification
///
/// When a variable appears in both left schema and right pattern output,
/// the join enforces that both sides produce the same value. Rows with
/// conflicting bindings are dropped.
///
/// # Invariant
///
/// When a shared variable is `Unbound` on the left (e.g., from VALUES with UNDEF),
/// `combine_rows` falls back to the right-side value so the concrete binding
/// propagates through the join.
pub struct NestedLoopJoinOperator {
    /// Left (driving) operator
    left: BoxedOperator,
    /// Right pattern template (will be instantiated per left row)
    right_pattern: TriplePattern,
    /// Schema from left operator
    left_schema: Arc<[VarId]>,
    /// Which right-pattern variables to emit into the right scan schema.
    ///
    /// This enables pruning of unused right-side variables so the scan can avoid
    /// decoding and materializing values that do not affect the query result.
    right_emit: EmitMask,
    /// New variables introduced by right pattern (not in left schema)
    right_new_vars: Vec<VarId>,
    /// Combined output schema: left vars + new right vars
    combined_schema: Arc<[VarId]>,
    /// Instructions for binding left values into right pattern
    bind_instructions: Vec<BindInstruction>,
    /// Term normalization for [`Self::unify_check`], built at open.
    norm: Option<EqualityNorm>,
    /// Current state
    state: OperatorState,
    /// Current left batch being processed. Shared with `stored_left_batches`:
    /// a scan batch is a leaflet of rows, and every flush window retains it.
    current_left_batch: Option<Arc<Batch>>,
    /// Current row index in left batch
    current_left_row: usize,
    /// Pending output rows (batch_ref, left_row_idx, right_batch)
    pending_output: VecDeque<(BatchRef, usize, Batch)>,
    /// Current row index within the front right_batch (for partial processing across calls)
    pending_right_row: usize,
    /// Active right-side scan for the current left row.
    ///
    /// Keeping the scan open lets the join yield after each right batch instead of
    /// draining an entire left batch up front, which makes top-level LIMITs much
    /// more responsive on wide joins like `?s rdf:type <Class> ; ?p ?o`.
    active_right_scan: Option<BoxedOperator>,
    /// Left-row provenance for the active right scan or replay.
    active_right_batch_ref: Option<BatchRef>,
    /// Left-row index for the active right scan or replay.
    active_right_left_row: usize,
    /// Small independent scans can be replayed after the first streamed pass.
    right_replay: Option<replay::ScanReplay>,
    active_replay_batch: Option<usize>,
    logged_replay: bool,
    /// Optional object bounds for range filter pushdown
    object_bounds: Option<ObjectBounds>,
    wildcard_direction: Option<WildcardDirection>,
    wildcard_stream: Option<wildcard::WildcardJoin>,
    /// Scan only the right pattern's rows that are not list members (see
    /// [`crate::binary_scan::BinaryScanOperator::hiding_list_members`]); the
    /// batched lanes, which read leaflets directly, are off.
    hide_list_members: bool,
    /// Whether this join is eligible for batched subject join
    batched_eligible: bool,
    /// Whether this join is eligible for batched object join
    batched_object_eligible: bool,
    /// Whether this join is eligible for batched subject existence join
    batched_exists_eligible: bool,
    /// Whether this join is eligible for the batched subject–object pair join
    /// ([`is_batched_pair_eligible`])
    batched_pair_eligible: bool,
    /// The object id of each `batched_accumulator` entry, in step with it,
    /// for the pair join
    batched_pair_objects: Vec<u64>,
    /// Column index in left batch for the subject binding (batched mode)
    subject_left_col: Option<usize>,
    /// Column index in left batch for the object binding (batched object mode)
    object_left_col: Option<usize>,
    /// The fixed predicate SID (batched mode)
    batched_predicate: Option<Sid>,
    /// Overlay handling decision for the batched lanes, recomputed at the
    /// top of every `next_batch` call (cheap: the ops fetch hits the
    /// per-execution cache after the first call).
    batched_overlay_mode: ProbeLanePlan,
    /// Accumulated entries for batched processing: (stored_batch_idx, row_idx, key).
    /// Stores the raw key directly to avoid dictionary round-trips with encoded bindings.
    batched_accumulator: Vec<(usize, usize, LaneKey)>,
    /// The overlay plan waits for the first flush ([`Self::defers_batched_overlay`]).
    batched_overlay_deferred: bool,
    /// The memo caches of the member context the lanes of a neutral scope
    /// read through, derived per `next_batch` (`neutral_member_ctx`), kept
    /// from one call to the next so they fill once per open.
    member_caches: Option<crate::context::MemberCaches>,
    /// `(stored batch, row)` left rows a flush handed to the per-row path;
    /// drained before any further left row is read.
    per_row_backlog: VecDeque<(usize, usize)>,
    /// Decoded left keys (`Sid`/`IriMatch`) resolved to raw `s_id`s, for
    /// eager callers only: every row of an eager left stream is decoded, its
    /// subjects repeat across many rows, and each reverse dictionary lookup
    /// costs microseconds.
    batched_key_memo: FxHashMap<Sid, Option<u64>>,
    /// Decoded keys accumulated while the plan was deferred hold no id yet;
    /// the flush resolves them only once a lane will read them.
    batched_keys_unresolved: bool,
    /// Accumulator size that triggers a flush. `BATCHED_JOIN_SIZE` throughout
    /// unless `set_row_budget` starts it near the budget, so a small `LIMIT`
    /// doesn't buffer ~100k left rows before producing anything. A subject
    /// flush probes the whole key range of its batch, so ramping without a
    /// budget would repeat that walk on a full drain.
    flush_schedule: FlushSchedule,
    /// Left batches retained for the batched flush
    stored_left_batches: Vec<Arc<Batch>>,
    /// Pre-built output batches from the batched path, ready to emit
    batched_output: VecDeque<Batch>,
    /// Matches of a bound-object flush still to be built into rows. Drained
    /// before any further left row is read; the accumulator and its stored
    /// batches stay until then.
    pending_object_emit: Option<PendingObjectEmit>,
    /// Present only during `drain_count`: matches counted without constructing
    /// output batches. Runtime fallbacks still emit rows through `next_batch`.
    count_only: Option<u64>,
    /// Present during a grouped drain; only keys from the left are eligible.
    grouped_count: Option<GroupedCountDrain>,
    /// Cached index into `stored_left_batches` for the currently active left batch.
    ///
    /// This prevents storing the same `current_left_batch` repeatedly.
    current_left_batch_stored_idx: Option<usize>,
    /// Inline operators evaluated on combined rows during the join.
    ///
    /// These have all required variables bound by the combined (left + right)
    /// schema, so they can be evaluated immediately on each combined row rather than
    /// requiring separate Operator wrappers.
    inline_ops: Vec<InlineOperator>,
    /// Inline filters that depend only on right-side output vars and can run
    /// inside the right scan before row combination.
    right_scan_inline_ops: Vec<InlineOperator>,
    /// Preferred right-side scan order when planning can infer a better index.
    right_index_hint: Option<IndexType>,
    /// Variables required by downstream operators; if set, output is trimmed.
    out_schema: Option<Arc<[VarId]>>,
    /// Emit the runtime path decision once per open().
    logged_runtime_mode: bool,
    /// The batched probes over a union of graphs, decided once per `open()`
    /// (`plan_union_probe`): `None` until decided, `Some(None)` when they
    /// stand down.
    union_probe: Option<Option<Arc<UnionProbe>>>,
    /// Temporal mode captured at planner-time for the late per-row right scan.
    mode: crate::temporal_mode::TemporalMode,
    /// The object→subject hash-join decision that was evaluated and *lost* for
    /// this join (shape-eligible but rejected by cost/force), for `EXPLAIN`.
    /// `None` when no hash join was ever a candidate. Never read on the hot path.
    hj_decision: Option<crate::hash_join::HashJoinDecision>,
    /// The planner's estimate for this step, for `EXPLAIN` only.
    step_estimate: Option<crate::plan_node::StepEstimate>,
}

impl NestedLoopJoinOperator {
    fn partition_right_scan_inline_ops(
        left_schema: &[VarId],
        right_output_vars: &[VarId],
        inline_ops: Vec<InlineOperator>,
    ) -> (Vec<InlineOperator>, Vec<InlineOperator>) {
        let left_vars: HashSet<VarId> = left_schema.iter().copied().collect();
        let right_only_vars: HashSet<VarId> = right_output_vars
            .iter()
            .copied()
            .filter(|v| !left_vars.contains(v))
            .collect();
        let mut right_scan_inline_ops = Vec::new();
        let mut post_join_inline_ops = Vec::new();

        for op in inline_ops {
            match &op {
                InlineOperator::Filter(expr)
                    if expr
                        .referenced_vars()
                        .into_iter()
                        .all(|v| right_only_vars.contains(&v)) =>
                {
                    right_scan_inline_ops.push(op);
                }
                _ => post_join_inline_ops.push(op),
            }
        }

        (right_scan_inline_ops, post_join_inline_ops)
    }

    fn apply_right_scan_inline_ops(
        &self,
        ctx: &ExecutionContext<'_>,
        right_bindings: &mut Vec<Binding>,
    ) -> Result<bool> {
        if self.right_scan_inline_ops.is_empty() {
            return Ok(true);
        }
        apply_inline(
            &self.right_scan_inline_ops,
            &self.right_new_vars,
            right_bindings,
            Some(ctx),
        )
    }

    /// Create a new bind-join operator
    ///
    /// # Arguments
    ///
    /// * `left` - The left (driving) operator
    /// * `left_schema` - Schema of the left operator
    /// * `right_pattern` - Pattern to execute for each left row
    /// * `object_bounds` - Optional range bounds for object variable (filter pushdown)
    /// * `inline_ops` - Inline operators evaluated on combined rows
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        left: BoxedOperator,
        left_schema: Arc<[VarId]>,
        right_pattern: TriplePattern,
        object_bounds: Option<ObjectBounds>,
        inline_ops: Vec<InlineOperator>,
        right_emit: EmitMask,
        mode: crate::temporal_mode::TemporalMode,
    ) -> Self {
        // Build bind instructions: which left columns bind which right pattern positions
        let mut bind_instructions = Vec::new();
        let left_var_positions: std::collections::HashMap<VarId, usize> = left_schema
            .iter()
            .enumerate()
            .map(|(i, v)| (*v, i))
            .collect();

        // Check subject
        if let Ref::Var(v) = &right_pattern.s {
            if let Some(&col) = left_var_positions.get(v) {
                bind_instructions.push(BindInstruction {
                    position: PatternPosition::Subject,
                    left_col: col,
                });
            }
        }

        // Check predicate
        if let Ref::Var(v) = &right_pattern.p {
            if let Some(&col) = left_var_positions.get(v) {
                bind_instructions.push(BindInstruction {
                    position: PatternPosition::Predicate,
                    left_col: col,
                });
            }
        }

        // Check object
        if let Term::Var(v) = &right_pattern.o {
            if let Some(&col) = left_var_positions.get(v) {
                bind_instructions.push(BindInstruction {
                    position: PatternPosition::Object,
                    left_col: col,
                });
            }
        }

        // Determine right pattern output vars (vars that are still unbound after substitution),
        // filtered by the emission mask. This allows plan-time pruning of unused vars.
        //
        // A variable repeated across positions (`?x <p> ?x`, `?x ?x ?o`) is one
        // output column, not two: the right scan's own schema folds the repeat
        // into a single slot (`schema_from_pattern_with_emit`) and enforces the
        // implied equality per row (`within_row_var_equality_ok`), so emitting
        // it twice here would only build a batch schema that names the same
        // VarId in two columns — which `Batch::new` rejects outright.
        let mut right_output_vars: Vec<VarId> = Vec::new();
        let push_right_var = |out: &mut Vec<VarId>, v: VarId| {
            if !left_var_positions.contains_key(&v) && !out.contains(&v) {
                out.push(v);
            }
        };
        if right_emit.s {
            if let Ref::Var(v) = &right_pattern.s {
                push_right_var(&mut right_output_vars, *v);
            }
        }
        if right_emit.p {
            if let Ref::Var(v) = &right_pattern.p {
                push_right_var(&mut right_output_vars, *v);
            }
        }
        if right_emit.o {
            if let Term::Var(v) = &right_pattern.o {
                push_right_var(&mut right_output_vars, *v);
            }
        }

        let (right_scan_inline_ops, inline_ops) =
            Self::partition_right_scan_inline_ops(&left_schema, &right_output_vars, inline_ops);

        // Build combined schema: left schema + new right vars + inline bind vars
        let mut combined = left_schema.to_vec();
        combined.extend(right_output_vars.iter().copied());
        let combined_schema: Arc<[VarId]> = extend_schema(&combined, &inline_ops).into();
        let right_index_hint = crate::binary_scan::preferred_index_hint_for_prefix_filters(
            &right_pattern,
            &right_scan_inline_ops,
        );

        let has_bounds = object_bounds.is_some();

        let wildcard_direction = wildcard::eligible(&bind_instructions, &right_pattern, has_bounds);
        let batched_eligible = is_batched_eligible(&bind_instructions, &right_pattern)
            || wildcard_direction == Some(WildcardDirection::Outgoing);
        let batched_object_eligible = !batched_eligible
            && (is_batched_object_eligible(&bind_instructions, &right_pattern, has_bounds)
                || wildcard_direction == Some(WildcardDirection::IncomingRefs));
        let batched_exists_eligible = !batched_eligible
            && !batched_object_eligible
            && is_batched_subject_exists_eligible(&bind_instructions, &right_pattern);
        let batched_pair_eligible = !batched_eligible
            && !batched_object_eligible
            && !batched_exists_eligible
            && wildcard_direction.is_none()
            && right_scan_inline_ops.is_empty()
            && is_batched_pair_eligible(&bind_instructions, &right_pattern, has_bounds);
        let subject_left_col =
            if batched_eligible || batched_exists_eligible || batched_pair_eligible {
                bind_instructions
                    .iter()
                    .find(|b| b.position == PatternPosition::Subject)
                    .map(|b| b.left_col)
            } else {
                None
            };
        let object_left_col = if batched_object_eligible || batched_pair_eligible {
            bind_instructions
                .iter()
                .find(|b| b.position == PatternPosition::Object)
                .map(|b| b.left_col)
        } else {
            None
        };
        let batched_predicate = if batched_eligible
            || batched_object_eligible
            || batched_exists_eligible
            || batched_pair_eligible
        {
            match &right_pattern.p {
                Ref::Sid(sid) => Some(sid.clone()),
                _ => None,
            }
        } else {
            None
        };

        Self {
            left,
            right_pattern,
            left_schema,
            right_emit,
            right_new_vars: right_output_vars,
            combined_schema,
            bind_instructions,
            norm: None,
            state: OperatorState::Created,
            current_left_batch: None,
            current_left_row: 0,
            pending_output: VecDeque::new(),
            pending_right_row: 0,
            active_right_scan: None,
            active_right_batch_ref: None,
            active_right_left_row: 0,
            right_replay: None,
            active_replay_batch: None,
            logged_replay: false,
            object_bounds,
            wildcard_direction,
            wildcard_stream: None,
            batched_eligible,
            batched_object_eligible,
            batched_exists_eligible,
            batched_pair_eligible,
            batched_pair_objects: Vec::new(),
            hide_list_members: false,
            subject_left_col,
            object_left_col,
            batched_predicate,
            batched_overlay_mode: ProbeLanePlan::Clean,
            batched_accumulator: Vec::new(),
            batched_overlay_deferred: false,
            member_caches: None,
            per_row_backlog: VecDeque::new(),
            batched_key_memo: FxHashMap::default(),
            batched_keys_unresolved: false,
            flush_schedule: FlushSchedule::fixed(BATCHED_JOIN_SIZE),
            stored_left_batches: Vec::new(),
            batched_output: VecDeque::new(),
            pending_object_emit: None,
            count_only: None,
            grouped_count: None,
            current_left_batch_stored_idx: None,
            inline_ops,
            right_scan_inline_ops,
            right_index_hint,
            out_schema: None,
            logged_runtime_mode: false,
            union_probe: None,
            mode,
            hj_decision: None,
            step_estimate: None,
        }
    }

    /// Join only the right pattern's rows that are not list members (see
    /// [`Self::hide_list_members`]).
    pub fn hiding_list_members(mut self) -> Self {
        self.hide_list_members = true;
        self.batched_eligible = false;
        self.batched_object_eligible = false;
        self.batched_exists_eligible = false;
        self.batched_pair_eligible = false;
        self.wildcard_direction = None;
        self
    }

    /// Trim output to only the specified downstream variables.
    pub fn with_out_schema(mut self, downstream_vars: Option<&[VarId]>) -> Self {
        self.out_schema = compute_trimmed_vars(&self.combined_schema, downstream_vars);
        self
    }

    /// Attach the object→subject hash-join decision that lost to this nested-loop
    /// join, for `EXPLAIN`. Plan-only — does not affect execution.
    pub(crate) fn with_hash_join_decision(
        mut self,
        decision: Option<crate::hash_join::HashJoinDecision>,
    ) -> Self {
        self.hj_decision = decision;
        self
    }

    /// Check if any binding used in bind instructions is Poisoned
    ///
    /// If a left binding is Poisoned, the right pattern cannot match,
    /// so we should skip this left row entirely (produces no results).
    fn has_poisoned_binding(&self, left_batch: &Batch, row: usize) -> bool {
        self.bind_instructions
            .iter()
            .any(|instr| left_batch.get_by_col(row, instr.left_col).is_poisoned())
    }

    /// Check for invalid binding types on subject/predicate positions.
    ///
    /// Subject/predicate positions accept Sid and IriMatch bindings. If a shared var is
    /// bound to a literal, the pattern cannot match.
    fn has_invalid_binding_type(&self, left_batch: &Batch, row: usize) -> bool {
        self.bind_instructions.iter().any(|instr| {
            let binding = left_batch.get_by_col(row, instr.left_col);
            match instr.position {
                PatternPosition::Subject | PatternPosition::Predicate => {
                    // Unbound does not constrain; Sid, IriMatch, Iri, and encoded variants
                    // are valid. Iri can come from BIND(ex:foo AS ?s) when the IRI isn't
                    // in the namespace table — the scan will attempt encode_iri at open time.
                    // Anything else (Lit) cannot match subject/predicate.
                    !matches!(
                        binding,
                        Binding::Unbound
                            | Binding::Sid { .. }
                            | Binding::IriMatch { .. }
                            | Binding::Iri(_)
                            | Binding::EncodedSid { .. }
                            | Binding::EncodedPid { .. }
                    )
                }
                PatternPosition::Object => false,
            }
        })
    }

    /// Substitute left row bindings into right pattern, through
    /// [`substitute_binding`]. `None` when no triple can match the row: a
    /// correlated value that can never fill its slot. A value substitution
    /// leaves free is correlated by [`Self::unify_check`].
    fn substitute_pattern_with_store(
        &self,
        left_batch: &Batch,
        left_row: usize,
        view: Option<&TermView>,
    ) -> Result<Option<(TriplePattern, Option<ResolvedIds>)>> {
        let mut pattern = self.right_pattern.clone();
        let mut resolved = None;
        for instr in &self.bind_instructions {
            let binding = left_batch.get_by_col(left_row, instr.left_col);
            if substitute_binding(&mut pattern, instr.position, binding, view, &mut resolved)?
                == Substitution::Unmatchable
            {
                return Ok(None);
            }
        }
        Ok(Some((pattern, resolved)))
    }

    /// `(left column, right column)` of each variable a right batch binds
    /// that the left row also carries. Substitution makes a correlated slot a
    /// constant, so its variable is absent from the right batch; one present
    /// is a slot substitution left free — an unbound left value, or one it
    /// could not decode. Usually empty.
    fn shared_columns(&self, right_schema: &[VarId]) -> Vec<(usize, usize)> {
        right_schema
            .iter()
            .enumerate()
            .filter_map(|(right_col, var)| {
                let left_col = self.left_schema.iter().position(|v| v == var)?;
                Some((left_col, right_col))
            })
            .collect()
    }

    /// Whether a right row agrees with its left row on every variable both
    /// bind ([`Self::shared_columns`]): one RDF term, whichever form each side
    /// carries it in. An unbound left value constrains nothing —
    /// `combine_rows` takes the right side's.
    fn unify_check(
        &self,
        left_batch: &Batch,
        left_row: usize,
        right_batch: &Batch,
        right_row: usize,
        shared: &[(usize, usize)],
    ) -> Result<bool> {
        for &(left_col, right_col) in shared {
            let left_val = left_batch.get_by_col(left_row, left_col);
            if left_val.is_unbound_or_poisoned() {
                continue;
            }
            let right_val = right_batch.get_by_col(right_row, right_col);
            // An arena handle is never compared structurally here: across
            // graphs equal handles can name different values.
            let same = (!is_arena_encoded(left_val) && left_val.eq_for_join(right_val))
                || same_term(left_val, right_val, &self.norm)?;
            if !same {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Combine left row with right row into output row
    fn combine_rows(
        &self,
        left_batch: &Batch,
        left_row: usize,
        right_batch: &Batch,
        right_row: usize,
    ) -> Vec<Binding> {
        let right_schema = right_batch.schema();

        // Chain left columns with new right columns (skip shared vars already in left).
        //
        // Special case: when a left-side shared variable is Unbound or Poisoned
        // (e.g., from VALUES with UNDEF, or failed OPTIONAL), the right scan may
        // still produce a concrete value for it (because the bind substitution left
        // it as a variable in the scan pattern).  In that case, we take the right-side
        // value instead of propagating the unbound marker.
        //
        // Perf note: the `right_schema` scan is O(right_schema.len()) which is at most
        // 3 for a single triple pattern (s, p, o).  The `is_unbound_or_poisoned()` check
        // is two enum-discriminant comparisons and almost always false for normal queries,
        // so the branch predictor handles it efficiently.  Pre-computing a right-col map
        // is not feasible here because the right schema varies per left row (depends on
        // which bindings were substituted at scan time).
        (0..self.left_schema.len())
            .map(|col| {
                let left_val = left_batch.get_by_col(left_row, col);
                if left_val.is_unbound_or_poisoned() {
                    let var = self.left_schema[col];
                    if let Some(right_col) = right_schema.iter().position(|v| *v == var) {
                        let right_val = right_batch.get_by_col(right_row, right_col);
                        if !right_val.is_unbound_or_poisoned() {
                            return right_val.clone();
                        }
                    }
                }
                left_val.clone()
            })
            .chain(self.right_new_vars.iter().map(|var| {
                right_schema
                    .iter()
                    .position(|v| v == var)
                    .map(|right_col| right_batch.get_by_col(right_row, right_col).clone())
                    .unwrap_or(Binding::Unbound)
            }))
            .collect()
    }

    /// Ordinary indexed scans whose inputs cannot depend on a driving row.
    fn independent_scan_eligible(&self, ctx: &ExecutionContext<'_>) -> bool {
        self.bind_instructions.is_empty()
            && self.right_scan_inline_ops.is_empty()
            && !self.left.is_identity_seed()
            && !crate::execute::fast_paths_disabled()
            && self.mode.is_current()
            && ctx.from_t.is_none()
            && ctx.binary_store().is_some()
            && ctx.dataset.is_none()
            && !ctx.is_multi_ledger()
            && !ctx.eager_materialization
            && !ctx.reasoning_active
            && ctx.policy_enforcer.as_ref().is_none_or(|p| p.is_root())
            && ctx.overlay().is_effectively_empty()
    }

    fn bounds_for_row(
        &self,
        _left_batch: &Batch,
        _left_row: usize,
        _ctx: &ExecutionContext<'_>,
    ) -> Result<Option<ObjectBounds>> {
        Ok(self.object_bounds.clone())
    }
}

#[async_trait]
impl Operator for NestedLoopJoinOperator {
    fn plan_children(&self) -> Vec<crate::plan_node::PlanChild<'_>> {
        vec![crate::plan_node::PlanChild::child(self.left.as_ref())]
    }
    fn children_mut(&mut self) -> Vec<&mut crate::operator::BoxedOperator> {
        vec![&mut self.left]
    }
    fn plan_details(&self) -> serde_json::Map<String, serde_json::Value> {
        let mut m = serde_json::Map::new();
        m.insert(
            "right".into(),
            crate::explain::format_pattern(&self.right_pattern).into(),
        );
        // A FILTER pushed into the right side's probes, as a scan reports it.
        if self.object_bounds.is_some() {
            m.insert("object-bounds".into(), true.into());
        }
        if let Some(d) = &self.hj_decision {
            d.write_details(&mut m);
        }
        if let Some(e) = &self.step_estimate {
            e.write_details(&mut m);
        }
        m
    }
    fn set_step_estimate(&mut self, estimate: crate::plan_node::StepEstimate) -> bool {
        self.step_estimate = Some(estimate);
        true
    }
    fn schema(&self) -> &[VarId] {
        effective_schema(&self.out_schema, &self.combined_schema)
    }

    /// Absorb the budget (do NOT forward to `self.left`): a join's output
    /// cardinality is not its left input's — a left row may match zero or many
    /// right rows — so no fixed count can be pushed down soundly. We use it only
    /// to cap the batched accumulator's first flush, which lets backpressure
    /// stop the left scan once the top-level `LIMIT` is satisfied.
    fn set_row_budget(&mut self, budget: usize) {
        // The bound-object and wildcard probes read only the leaflets holding
        // their keys, so their first window is taken in steps. A chain of
        // joins each holding back a whole `MIN_FLUSH` window drains far more
        // of the driving scan than a small `LIMIT` needs. The wildcard probe
        // emits a window in key order, so its steps must not move with the
        // budget: `OFFSET` pages of one answer would each see another order.
        self.flush_schedule = if self.wildcard_direction.is_some() {
            FlushSchedule::budgeted_in_fixed_steps(budget, BATCHED_JOIN_SIZE)
        } else if self.batched_object_eligible {
            FlushSchedule::budgeted_in_steps(budget, BATCHED_JOIN_SIZE)
        } else {
            FlushSchedule::budgeted(budget, BATCHED_JOIN_SIZE)
        };
        tracing::debug!(
            budget,
            flush_threshold = self.flush_schedule.size(),
            "nested-loop join: row budget set"
        );
    }

    async fn open(&mut self, ctx: &ExecutionContext<'_>) -> Result<()> {
        if !self.state.can_open() {
            if self.state.is_closed() {
                return Err(QueryError::OperatorClosed);
            }
            return Err(QueryError::OperatorAlreadyOpened);
        }

        // Open left operator
        self.left.open(ctx).await?;
        self.norm = equality_norm(ctx);
        // A typed string bound keys as the index the lanes read stores it: in a
        // neutral scope, the member's (see `next_batch`).
        if let Some(bounds) = self
            .object_bounds
            .as_mut()
            .filter(|bounds| bounds.string_datatype.is_some())
        {
            let member = ctx.neutral_member_ctx();
            let reader = member.as_ref().unwrap_or(ctx);
            crate::binary_scan::resolve_bound_datatype(
                bounds,
                reader,
                reader.binary_store().map(Arc::as_ref),
            );
        }

        // Reset state for fresh execution
        self.pending_output.clear();
        self.member_caches = None;
        self.count_only = None;
        self.grouped_count = None;
        self.pending_right_row = 0;
        self.current_left_batch = None;
        self.current_left_row = 0;
        if let Some(mut scan) = self.active_right_scan.take() {
            scan.close();
        }
        self.active_right_batch_ref = None;
        self.active_right_left_row = 0;
        self.logged_runtime_mode = false;
        self.union_probe = None;
        self.active_replay_batch = None;
        self.logged_replay = false;
        // No shared variables means substitution cannot change this scan.
        // Do not cache pushed FILTERs: even a variable-free expression may be
        // volatile (RAND/UUID) or inspect correlated state through EXISTS.
        // Keep the initial scope to ordinary indexed single-graph snapshots.
        self.right_replay = self
            .independent_scan_eligible(ctx)
            .then(|| replay::ScanReplay::new(ctx));
        self.batched_key_memo.clear();
        self.batched_overlay_deferred = false;
        self.batched_keys_unresolved = false;
        self.per_row_backlog.clear();
        self.pending_object_emit = None;

        tracing::trace!(
            left_schema_cols = self.left_schema.len(),
            right_new_vars = self.right_new_vars.len(),
            bind_instructions = self.bind_instructions.len(),
            subject_bound_from_left = self
                .bind_instructions
                .iter()
                .any(|b| b.position == PatternPosition::Subject),
            object_bound_from_left = self
                .bind_instructions
                .iter()
                .any(|b| b.position == PatternPosition::Object),
            has_object_bounds = self.object_bounds.is_some(),
            right_subject_is_var = matches!(&self.right_pattern.s, Ref::Var(_)),
            right_predicate_is_fixed = self.right_pattern.p.is_sid(),
            right_object_is_var = matches!(&self.right_pattern.o, Term::Var(_)),
            right_object_is_bound = !matches!(&self.right_pattern.o, Term::Var(_)),
            right_has_dtc = self.right_pattern.dtc.is_some(),
            batched_eligible = self.batched_eligible,
            batched_object_eligible = self.batched_object_eligible,
            batched_exists_eligible = self.batched_exists_eligible,
            "opened nested loop join"
        );

        self.state = OperatorState::Open;
        Ok(())
    }

    async fn next_batch(&mut self, ctx: &ExecutionContext<'_>) -> Result<Option<Batch>> {
        if !self.state.can_next() {
            if self.state == OperatorState::Created {
                return Err(QueryError::OperatorNotOpened);
            }
            return Ok(None);
        }

        // Check if batched mode is usable at runtime:
        // - Binary store must be available (batched path reads leaf files directly)
        // - Single-db mode (ActiveGraphs::Single), subjects are Binding::Sid
        // - Dataset mode with exactly one graph (ActiveGraphs::Many len==1), subjects are Binding::IriMatch
        //
        // Historical snapshots (`to_t < store.max_t()`) are handled inside each
        // batched flush helper via `replay_leaflet_at_t`, which reconstructs
        // leaflet state at `to_t` from the history sidecar.
        //
        // Novelty overlay: the subject-probe lane merges the predicate's
        // resolved overlay ops per probed key (`BatchedOverlayMode::Merge`);
        // the object/exists lanes still require an overlay-free graph and
        // otherwise force the per-row scan path (whose binary cursor merges
        // overlay ops).
        // A neutral scope over one member with a store of its own (a `GRAPH`
        // body over another ledger) has none: its lanes read the member
        // through the member's context, as its scans do, keying the carried
        // terms by IRI and stamping what they bind (`stamp_lane_rows`).
        // Only for a pattern the member codes as the query does, and with no
        // FILTER or BIND evaluated on the lane's rows before they are stamped.
        let member_ctx = ctx
            .neutral_member_ctx()
            .filter(|member| {
                self.inline_ops.is_empty()
                    && self.right_scan_inline_ops.is_empty()
                    && crate::context::constants_coded_alike(
                        ctx,
                        member.active_snapshot,
                        &self.right_pattern,
                        self.object_bounds.as_ref(),
                    )
            })
            .map(|member| member.keeping_caches(&mut self.member_caches));
        let lane_ctx = member_ctx.as_ref().unwrap_or(ctx);
        self.batched_overlay_deferred = self.defers_batched_overlay(lane_ctx);
        if !self.batched_overlay_deferred {
            self.batched_overlay_mode = self.compute_batched_overlay_mode(lane_ctx)?;
        }
        let pair_lane = self.batched_pair_eligible && !crate::fast_paths_disabled();
        let use_batched = (self.batched_eligible
            || self.batched_object_eligible
            || self.batched_exists_eligible
            || pair_lane)
                && lane_ctx.binary_store().is_some()
                && (self.batched_overlay_deferred
                    || !matches!(self.batched_overlay_mode, ProbeLanePlan::Decline))
                // Under eager materialization (reasoning, datalog rule
                // bodies) the lanes emit decoded bindings, as the per-row path
                // does. Multi-ledger eager rows also need `IriMatch`
                // provenance, which only the per-row path stamps.
                && !(lane_ctx.eager_materialization && lane_ctx.is_multi_ledger())
                // The pair lane does not decode what it emits.
                && !(lane_ctx.eager_materialization && self.batched_pair_eligible)
                // A member's lanes stamp the rows they emit; the wildcard
                // cursor's are not stamped.
                && !(member_ctx.is_some() && self.wildcard_direction.is_some())
                // The batched lanes read one graph's leaves (`binary_g_id`'s).
                && lane_ctx.reads_exactly_one_graph()
                // Object-batched path currently emits `Binding::EncodedSid` for the new
                // subject var. Keep it to a scope with no dataset, to avoid dataset-mode
                // IriMatch requirements.
                && (ctx.dataset.is_none() || self.batched_eligible || self.batched_exists_eligible);

        if !self.logged_runtime_mode {
            let (active_graph_mode, active_graph_count) = match ctx.active_graphs() {
                ActiveGraphs::Single => ("single", 1usize),
                ActiveGraphs::Many(graphs) => ("many", graphs.len()),
            };
            tracing::trace!(
                use_batched,
                batched_eligible = self.batched_eligible,
                batched_object_eligible = self.batched_object_eligible,
                batched_exists_eligible = self.batched_exists_eligible,
                has_binary_store = ctx.binary_store().is_some(),
                active_graph_mode,
                active_graph_count,
                "nested loop join runtime path"
            );
            if use_batched {
                crate::fast_path_outcome::stamp_fast_path(
                    NESTED_LOOP_BATCHED_SITE,
                    crate::fast_path_outcome::FastPathOutcome::Proceed,
                );
            }
            if self.batched_pair_eligible {
                use crate::fast_path_outcome::{
                    stamp_fast_path, FastPathFallback, FastPathOutcome,
                };
                stamp_fast_path(
                    BATCHED_PAIR_JOIN_SITE,
                    if use_batched {
                        FastPathOutcome::Proceed
                    } else if !pair_lane {
                        FastPathOutcome::Fallback(FastPathFallback::KillSwitch)
                    } else {
                        FastPathOutcome::Fallback(FastPathFallback::GateDeclined)
                    },
                );
            }
            self.logged_runtime_mode = true;
        }
        // Over a union of graphs of one ledger the one-graph lanes stand
        // down (`reads_exactly_one_graph`); the union variant probes every
        // member instead. Decided once per open, before anything accumulates.
        if self.union_probe.is_none() {
            let plan = if use_batched {
                None
            } else {
                self.plan_union_probe(ctx)?.map(Arc::new)
            };
            self.union_probe = Some(plan);
        }
        let use_batched = use_batched || matches!(self.union_probe, Some(Some(_)));

        // Built once for the whole next_batch call (avoids repeated Arc::clone
        // + construction per row).
        let cached_view = ctx.term_view();

        // Process until we have output or exhaust input
        loop {
            ctx.check_cancelled()?;
            if let Some(mut stream) = self.wildcard_stream.take() {
                if let Some(batch) = stream.next_batch(self, ctx)? {
                    self.wildcard_stream = Some(stream);
                    return Ok(trim_batch(&self.out_schema, batch));
                }
            }
            // 1. Pre-built output from batched flush
            if let Some(batch) = self.batched_output.pop_front() {
                let batch = self.stamp_lane_rows(batch, ctx, member_ctx.is_some())?;
                return Ok(trim_batch(&self.out_schema, batch));
            }

            // 2. Pending output from per-row path
            if !self.pending_output.is_empty() {
                if let Some(batch) = self.build_output_batch(ctx).await? {
                    return Ok(trim_batch(&self.out_schema, batch));
                }
                // All pending rows were filtered out — continue to process more left rows
                continue;
            }

            // Replay one batch at a time through the existing combination and
            // inline-expression path. Duplicate rows and output backpressure
            // have exactly the same handling as a freshly opened scan.
            if let Some(index) = self.active_replay_batch {
                let batch = self.right_replay.as_ref().and_then(|r| r.batch(index));
                if let Some(batch) = batch {
                    self.active_replay_batch = Some(index + 1);
                    self.pending_output.push_back((
                        self.active_right_batch_ref
                            .clone()
                            .expect("replay left batch"),
                        self.active_right_left_row,
                        batch,
                    ));
                } else {
                    self.active_replay_batch = None;
                    self.active_right_batch_ref = None;
                }
                continue;
            }

            // 3. Resume an in-flight right scan for the current left row.
            if let Some(scan) = &mut self.active_right_scan {
                ctx.check_cancelled()?;
                let next = scan.next_batch(ctx).await?;
                ctx.check_cancelled()?;

                match next {
                    Some(batch) if !batch.is_empty() => {
                        if let Some(replay) = &mut self.right_replay {
                            if !replay.record(&batch) {
                                self.right_replay = None;
                                tracing::debug!(
                                    "independent scan replay declined at capacity or binding guard"
                                );
                            }
                        }
                        let batch_ref = self
                            .active_right_batch_ref
                            .clone()
                            .expect("active scan should track left batch");
                        self.pending_output.push_back((
                            batch_ref,
                            self.active_right_left_row,
                            batch,
                        ));
                        continue;
                    }
                    Some(_) => continue,
                    None => {
                        if let Some(replay) = &mut self.right_replay {
                            replay.finish();
                        }
                        if let Some(mut scan) = self.active_right_scan.take() {
                            scan.close();
                        }
                        self.active_right_batch_ref = None;
                        self.active_right_left_row = 0;
                        continue;
                    }
                }
            }

            // 3a. Rows of a bound-object flush still held as matches. Behind
            // the per-row steps: a scan it opens for a streamed object drains
            // before the next left row's matches are built.
            if self.pending_object_emit.is_some() {
                match self.next_object_probe_step(ctx)? {
                    ObjectProbeStep::Rows(batch) => {
                        return Ok(trim_batch(&self.out_schema, batch));
                    }
                    ObjectProbeStep::PerRow(batch_idx, left_row) => {
                        self.open_per_row_scan(ctx, batch_idx, left_row, cached_view.as_ref())
                            .await?;
                    }
                    ObjectProbeStep::Idle => {}
                }
                continue;
            }

            // 3b. Left rows a flush handed back to the per-row path.
            if let Some((batch_idx, left_row)) = self.per_row_backlog.pop_front() {
                self.open_per_row_scan(ctx, batch_idx, left_row, cached_view.as_ref())
                    .await?;
                continue;
            }

            // 4. Need to process more left rows
            if self.current_left_batch.is_none() {
                ctx.check_cancelled()?;
                match self.left.next_batch(ctx).await? {
                    Some(batch) => {
                        self.current_left_batch = Some(Arc::new(batch));
                        self.current_left_row = 0;
                        // New batch loaded: reset stored index cache.
                        self.current_left_batch_stored_idx = None;
                    }
                    None => {
                        // Left exhausted — flush any remaining accumulator
                        if !self.batched_accumulator.is_empty() {
                            ctx.check_cancelled()?;
                            self.flush_batched_accumulator_for_ctx(lane_ctx, true)
                                .await?;
                            ctx.check_cancelled()?;
                            continue;
                        }
                        self.state = OperatorState::Exhausted;
                        return Ok(None);
                    }
                }
            }

            // Check if we've exhausted the current left batch
            let batch_len = self.current_left_batch.as_ref().unwrap().len();
            if self.current_left_row >= batch_len {
                self.current_left_batch = None;
                self.current_left_batch_stored_idx = None;
                continue;
            }

            let left_row = self.current_left_row;
            self.current_left_row += 1;

            // Check for poisoned bindings
            {
                let left_batch = self.current_left_batch.as_ref().unwrap();
                if self.has_poisoned_binding(left_batch, left_row) {
                    continue;
                }
                if self.has_invalid_binding_type(left_batch, left_row) {
                    continue;
                }
            }

            if use_batched {
                // Batched path: extract the bound key directly to avoid dictionary round-trips.
                // - Subject-batched: key is subject s_id (bound to right subject).
                // - Object-batched: key is the object's (o_type, o_key) (bound to right object).
                let left_col = self.batched_left_col();
                // The wildcard cursor reads refs only.
                let object_lane = self.object_lane_keys();
                let mut pair_object = None;
                let resolved: Option<LaneKey> = {
                    let left_batch = self.current_left_batch.as_ref().unwrap();
                    let binding = left_batch.get_by_col(left_row, left_col);
                    let key = if self.batched_overlay_deferred
                        && key_reads_dictionary(binding, object_lane)
                    {
                        // The deferred plan may send these rows per-row,
                        // which never reads the id.
                        self.batched_keys_unresolved = true;
                        Some(UNRESOLVED_LANE_KEY)
                    } else {
                        let memo = lane_ctx
                            .eager_materialization
                            .then_some(&mut self.batched_key_memo);
                        resolve_lane_key(lane_ctx, memo, binding, object_lane)
                    };
                    key.filter(|_| {
                        // The pair join matches a reference object by id; any
                        // other object (a literal, unbound) keeps the per-row
                        // path and its term rules.
                        if !self.batched_pair_eligible {
                            return true;
                        }
                        pair_object =
                            match left_batch.get_by_col(left_row, self.object_left_col.unwrap()) {
                                object @ (Binding::EncodedSid { .. } | Binding::Sid { .. }) => {
                                    resolve_left_key(lane_ctx, None, object)
                                }
                                _ => None,
                            };
                        pair_object.is_some()
                    })
                };

                if let Some(key) = resolved {
                    let batch_idx = self.ensure_current_batch_stored();
                    self.batched_accumulator.push((batch_idx, left_row, key));
                    if let Some(object) = pair_object {
                        self.batched_pair_objects.push(object);
                    }
                    if self.batched_accumulator.len() >= self.flush_schedule.size() {
                        ctx.check_cancelled()?;
                        self.flush_batched_accumulator_for_ctx(lane_ctx, false)
                            .await?;
                        ctx.check_cancelled()?;
                        self.flush_schedule.advance();
                    }
                } else {
                    // Fall back to per-row scan for unsupported binding types.
                    let batch_idx = self.ensure_current_batch_stored();
                    self.open_per_row_scan(ctx, batch_idx, left_row, cached_view.as_ref())
                        .await?;
                }
            } else {
                // Non-batched path: existing per-row join
                let batch_idx = self.ensure_current_batch_stored();
                if self
                    .right_replay
                    .as_ref()
                    .is_some_and(replay::ScanReplay::is_complete)
                {
                    self.active_replay_batch = Some(0);
                    self.active_right_batch_ref = Some(BatchRef::Stored(batch_idx));
                    self.active_right_left_row = left_row;
                    if !self.logged_replay {
                        tracing::debug!("independent scan replay engaged");
                        self.logged_replay = true;
                    }
                    continue;
                }
                self.open_per_row_scan(ctx, batch_idx, left_row, cached_view.as_ref())
                    .await?;
            }
        }
    }

    async fn drain_count(&mut self, ctx: &ExecutionContext<'_>) -> Result<Option<u64>> {
        // Only a fresh stream can be counted as a product. Once next_batch has
        // run, the remaining rows may start in the middle of a driving row.
        // Pair-dependent FILTER/BIND expressions must use normal row evaluation.
        if self.state == OperatorState::Open
            && !self.logged_runtime_mode
            && self.inline_ops.is_empty()
            && self.independent_scan_eligible(ctx)
        {
            ctx.check_cancelled()?;
            let left_count = crate::operator::count_operator(self.left.as_mut(), ctx).await?;
            let right_count = if left_count == 0 {
                0
            } else {
                let mut right = make_right_scan(
                    self.right_pattern.clone(),
                    self.object_bounds.clone(),
                    self.right_emit,
                    Vec::new(),
                    self.right_index_hint,
                    None,
                    self.mode,
                    self.hide_list_members,
                );
                right.open(ctx).await?;
                let count = crate::operator::count_operator(right.as_mut(), ctx).await;
                right.close();
                count?
            };
            let count = left_count
                .checked_mul(right_count)
                .ok_or_else(|| QueryError::execution("COUNT(*) overflow in independent join"))?;
            ctx.check_cancelled()?;
            self.right_replay = None;
            self.state = OperatorState::Exhausted;
            tracing::debug!(
                left_count,
                right_count,
                "independent join count product engaged"
            );
            return Ok(Some(count));
        }
        // Reuse the regular driver and all its runtime admission/fallback
        // rules. Only subject probes without BIND on joined rows avoid emission.
        if !self.state.can_next()
            || !self.batched_eligible
            || self.right_new_vars.is_empty()
            || self.inline_has_bind()
        {
            return Ok(None);
        }
        self.count_only = Some(0);
        let result: Result<u64> = async {
            let mut materialized_rows = 0;
            loop {
                ctx.checkpoint()?;
                match self.next_batch(ctx).await? {
                    Some(batch) => {
                        // Includes buffered output from an earlier next_batch
                        // call and rows from any per-row runtime fallback.
                        materialized_rows =
                            checked_join_count(materialized_rows, batch.len() as u64)?;
                    }
                    None => break,
                }
            }
            ctx.checkpoint()?;
            Ok(materialized_rows)
        }
        .await;
        // Clear the mode even on cancellation/error, before propagating it.
        let counted_rows = self.count_only.take().expect("count drain mode");
        let materialized_rows = result?;
        let total = checked_join_count(counted_rows, materialized_rows)?;
        tracing::debug!(
            counted_rows,
            materialized_rows,
            "nested-loop count drain complete"
        );
        Ok(Some(total))
    }

    async fn drain_grouped_count(
        &mut self,
        ctx: &ExecutionContext<'_>,
        group_vars: &[VarId],
        bound_vars: &[VarId],
    ) -> Result<Option<Vec<CountGroup>>> {
        if !self.state.can_next()
            || !self.batched_eligible
            || self.right_new_vars.is_empty()
            || self.inline_has_bind()
            || group_vars.is_empty()
            || !bound_vars.is_empty()
        {
            return Ok(None);
        }
        let left_columns: Option<Vec<_>> = group_vars
            .iter()
            .map(|var| self.left_schema.iter().position(|v| v == var))
            .collect();
        let output_columns: Option<Vec<_>> = group_vars
            .iter()
            .map(|var| self.schema().iter().position(|v| v == var))
            .collect();
        let (Some(left_columns), Some(output_columns)) = (left_columns, output_columns) else {
            return Ok(None);
        };
        self.grouped_count = Some(GroupedCountDrain {
            left_columns,
            output_columns,
            groups: hashbrown::HashMap::with_hasher(FxBuildHasher),
            key: CompositeGroupKey(Vec::with_capacity(group_vars.len())),
            graph_view: ctx.term_view(),
            counted_rows: 0,
        });
        let result: Result<u64> = async {
            let mut materialized_rows = 0;
            loop {
                ctx.checkpoint()?;
                let Some(batch) = self.next_batch(ctx).await? else {
                    break;
                };
                // Buffered output and runtime fallbacks contain fully unified
                // bindings, including previously unbound left subject keys.
                let groups = self.grouped_count.as_mut().expect("grouped drain mode");
                let before = groups.groups.len();
                for row in 0..batch.len() {
                    groups.add_row(&batch, row, 1, false)?;
                }
                groups.record_growth(ctx, before)?;
                materialized_rows = checked_join_count(materialized_rows, batch.len() as u64)?;
            }
            ctx.checkpoint()?;
            Ok(materialized_rows)
        }
        .await;
        let groups = self.grouped_count.take().expect("grouped drain mode");
        let materialized_rows = result?;
        tracing::debug!(
            counted_rows = groups.counted_rows,
            materialized_rows,
            groups = groups.groups.len(),
            "nested-loop grouped count drain complete"
        );
        Ok(Some(groups.groups.into_values().collect()))
    }

    fn close(&mut self) {
        self.left.close();
        self.member_caches = None;
        self.right_replay = None;
        self.active_replay_batch = None;
        self.wildcard_stream = None;
        self.current_left_batch = None;
        self.current_left_batch_stored_idx = None;
        self.pending_output.clear();
        self.pending_right_row = 0;
        if let Some(mut scan) = self.active_right_scan.take() {
            scan.close();
        }
        self.active_right_batch_ref = None;
        self.active_right_left_row = 0;
        self.batched_accumulator.clear();
        self.per_row_backlog.clear();
        self.stored_left_batches.clear();
        self.batched_output.clear();
        self.pending_object_emit = None;
        self.count_only = None;
        self.grouped_count = None;
        self.state = OperatorState::Closed;
    }

    fn estimated_rows(&self) -> Option<usize> {
        // Estimate: left rows * some fanout factor
        self.left.estimated_rows().map(|n| n * 10)
    }
}

impl NestedLoopJoinOperator {
    /// Resolve the left batch for a given `BatchRef`.
    fn resolve_left_batch<'a>(&'a self, batch_ref: &BatchRef) -> Option<&'a Batch> {
        match batch_ref {
            BatchRef::Stored(idx) => self.stored_left_batches.get(*idx).map(Arc::as_ref),
        }
    }

    /// Build output batch from pending results
    async fn build_output_batch(&mut self, ctx: &ExecutionContext<'_>) -> Result<Option<Batch>> {
        let batch_size = ctx.batch_size;
        // Size the columns by what is actually pending, capped at the batch
        // size. In per-row mode the pending output is one left row's matches
        // — StarBench P4 (`<< ?s ?p ?o >> ?d ?e`): ~22 rows per reifier over
        // 21.4M reifiers — and a column pre-allocated at full batch capacity
        // kept ~360 KB × columns alive per emitted batch. The server retains
        // every batch of a delimited response until it formats them, which
        // ran to 240 GB. Dense right batches still get the full capacity.
        let mut pending_rows = 0usize;
        for (_, _, right_batch) in &self.pending_output {
            pending_rows += right_batch.len();
            if pending_rows >= batch_size {
                break;
            }
        }
        let capacity = pending_rows
            .saturating_sub(self.pending_right_row)
            .clamp(1, batch_size);
        let mut output_columns: Vec<Vec<Binding>> = (0..self.combined_schema.len())
            .map(|_| Vec::with_capacity(capacity))
            .collect();

        let mut rows_added = 0;

        while rows_added < batch_size && !self.pending_output.is_empty() {
            let (batch_ref, left_row, right_batch) = self.pending_output.front().unwrap();
            let left_row = *left_row;
            let right_batch_len = right_batch.len();
            let shared = self.shared_columns(right_batch.schema());

            let left_batch = match self.resolve_left_batch(batch_ref) {
                Some(b) => b,
                None => {
                    self.pending_output.pop_front();
                    self.pending_right_row = 0;
                    continue;
                }
            };

            // Process rows from this right batch, starting from where we left off
            let mut right_row = self.pending_right_row;
            while right_row < right_batch_len && rows_added < batch_size {
                // Unification check: shared vars must match
                if self.unify_check(left_batch, left_row, right_batch, right_row, &shared)? {
                    // Combine and add to output
                    let mut combined =
                        self.combine_rows(left_batch, left_row, right_batch, right_row);

                    // Inline operators on the combined row
                    if !apply_inline(
                        &self.inline_ops,
                        &self.combined_schema,
                        &mut combined,
                        Some(ctx),
                    )? {
                        right_row += 1;
                        continue;
                    }

                    for (col, val) in combined.into_iter().enumerate() {
                        output_columns[col].push(val);
                    }
                    rows_added += 1;
                }
                right_row += 1;
            }

            // Check if we've fully processed this right batch
            if right_row >= right_batch_len {
                // Fully processed - remove and reset
                self.pending_output.pop_front();
                self.pending_right_row = 0;
            } else {
                // Partially processed - save our position for next call
                self.pending_right_row = right_row;
            }
        }

        if rows_added == 0 {
            return Ok(None);
        }

        // Special-case: empty schema batches still need a correct row count.
        if self.combined_schema.is_empty() {
            return Ok(Some(Batch::empty_schema_with_len(rows_added)));
        }

        Ok(Some(Batch::new(
            self.combined_schema.clone(),
            output_columns,
        )?))
    }

    /// Ensure the current left batch is stored in `stored_left_batches` and
    /// return its index. If the current batch is already the last stored batch,
    /// returns the existing index.
    fn ensure_current_batch_stored(&mut self) -> usize {
        if let Some(idx) = self.current_left_batch_stored_idx {
            return idx;
        }

        let current = Arc::clone(self.current_left_batch.as_ref().unwrap());
        self.stored_left_batches.push(current);
        let idx = self.stored_left_batches.len() - 1;
        self.current_left_batch_stored_idx = Some(idx);
        idx
    }

    /// Open the per-row right scan for one stored left row; a row whose
    /// bindings can't bind the pattern opens nothing.
    async fn open_per_row_scan(
        &mut self,
        ctx: &ExecutionContext<'_>,
        batch_idx: usize,
        left_row: usize,
        view: Option<&TermView>,
    ) -> Result<()> {
        let left_batch = &self.stored_left_batches[batch_idx];
        let Some((bound_pattern, resolved)) =
            self.substitute_pattern_with_store(left_batch, left_row, view)?
        else {
            return Ok(());
        };
        let bounds = self.bounds_for_row(left_batch, left_row, ctx)?;
        let mut right_scan = make_right_scan(
            bound_pattern,
            bounds,
            self.right_emit,
            self.right_scan_inline_ops.clone(),
            self.right_index_hint,
            resolved,
            self.mode,
            self.hide_list_members,
        );
        right_scan.open(ctx).await?;
        self.active_right_scan = Some(right_scan);
        self.active_right_batch_ref = Some(BatchRef::Stored(batch_idx));
        self.active_right_left_row = left_row;
        Ok(())
    }

    /// Whether to plan the overlay at the first flush instead of now. A cold
    /// eager lane translates its predicate's whole overlay extent, which a
    /// derived extent can make far larger than the left input; at the flush
    /// the rows are counted ([`Self::per_row_is_cheaper`]). Once translated,
    /// the ops are cached and later calls plan at once.
    fn defers_batched_overlay(&self, ctx: &ExecutionContext<'_>) -> bool {
        if !crate::fast_path_common::eager_with_overlay(ctx)
            || !(self.batched_eligible
                || self.batched_object_eligible
                || self.batched_exists_eligible)
        {
            return false;
        }
        let (Some(store), Some(pred)) = (ctx.binary_store(), self.batched_predicate.as_ref())
        else {
            return false;
        };
        crate::fast_path_common::probe_lane_admission(ctx, &[pred], self.batched_lane_output())
            .is_none()
            && store.sid_to_p_id(pred).is_some()
            && !crate::fast_path_common::overlay_ops_cached(
                ctx,
                store,
                ctx.binary_g_id,
                fluree_db_binary_index::RunSortOrder::Psot,
                pred,
            )
    }

    /// Whether the accumulated rows are too few to repay translating the
    /// predicate's overlay extent. An overlay that can't count says no.
    fn per_row_is_cheaper(&self, ctx: &ExecutionContext<'_>) -> bool {
        let Some(pred) = self.batched_predicate.as_ref() else {
            return false;
        };
        crate::fast_path_common::predicate_overlay_extent(ctx, ctx.binary_g_id, pred).is_some_and(
            |extent| {
                self.batched_accumulator
                    .len()
                    .saturating_mul(COLD_LANE_FLAKES_PER_ROW)
                    < extent
            },
        )
    }

    /// What this join's batched lane emits. The subject, object and exists
    /// lanes decode under eager; a lane not listed here is `Encoded`, so
    /// admission keeps it off reasoning until it decodes too.
    fn batched_lane_output(&self) -> LaneOutput {
        if self.batched_eligible || self.batched_object_eligible || self.batched_exists_eligible {
            LaneOutput::DecodesForEager
        } else {
            LaneOutput::Encoded
        }
    }

    /// `batch`, emitted by a batched lane, as the scope reads it: when the
    /// lane read a member of a neutral scope (`member`,
    /// [`ExecutionContext::neutral_member_ctx`]), the columns the lane bound
    /// are stamped with the scope's ledger, as the member's scans stamp
    /// theirs; the left rows' columns are the scope's already.
    fn stamp_lane_rows(
        &self,
        batch: Batch,
        ctx: &ExecutionContext<'_>,
        member: bool,
    ) -> Result<Batch> {
        match (&ctx.scan_provenance_ledger, member) {
            (Some(ledger), true) => {
                let left = self.left.schema();
                crate::dataset_operator::stamp_bound_columns(batch, ledger, ctx, |var| {
                    !left.contains(&var)
                })
            }
            _ => Ok(batch),
        }
    }

    /// The left column the batched lane keys on.
    fn batched_left_col(&self) -> usize {
        if self.batched_object_eligible {
            self.object_left_col.unwrap()
        } else {
            self.subject_left_col.unwrap()
        }
    }

    /// Resolve keys accumulated unresolved. Rows whose key has no id go to
    /// the per-row path, as they would have when accumulated.
    fn resolve_accumulated_keys(&mut self, ctx: &ExecutionContext<'_>) {
        let left_col = self.batched_left_col();
        let object_lane = self.object_lane_keys();
        let mut memo = ctx
            .eager_materialization
            .then_some(&mut self.batched_key_memo);
        let batches = &self.stored_left_batches;
        let backlog = &mut self.per_row_backlog;
        self.batched_accumulator
            .retain_mut(|(batch_idx, left_row, key)| {
                let binding = batches[*batch_idx].get_by_col(*left_row, left_col);
                match resolve_lane_key(ctx, memo.as_deref_mut(), binding, object_lane) {
                    Some(resolved) => {
                        *key = resolved;
                        true
                    }
                    None => {
                        backlog.push_back((*batch_idx, *left_row));
                        false
                    }
                }
            });
    }

    /// Whether left rows key the bound-object lane's literal and term objects.
    /// The wildcard cursor reads refs only.
    fn object_lane_keys(&self) -> bool {
        self.batched_object_eligible && self.wildcard_direction.is_none()
    }

    /// Hand the accumulated rows to the per-row path. Their stored batches
    /// stay: the backlog drains before another flush can clear them.
    fn reroute_accumulator_per_row(&mut self) {
        self.batched_keys_unresolved = false;
        self.batched_pair_objects.clear();
        self.per_row_backlog.extend(
            self.batched_accumulator
                .drain(..)
                .map(|(batch_idx, left_row, _)| (batch_idx, left_row)),
        );
    }
    /// Flush batched accumulator using the appropriate snapshot/overlay/to_t for the current context.
    ///
    /// - Single-db mode: uses ctx.active_snapshot/ctx.overlay()/ctx.to_t
    /// - Dataset mode with exactly one graph: uses that graph's snapshot/overlay/to_t
    async fn flush_batched_accumulator_for_ctx(
        &mut self,
        ctx: &ExecutionContext<'_>,
        left_exhausted: bool,
    ) -> Result<()> {
        tracing::debug!(
            input_rows = self.batched_accumulator.len(),
            "join batched probe input"
        );
        if ctx.binary_store().is_none() {
            return Err(crate::error::QueryError::execution(
                "binary_store is required for batched joins — no non-binary fallback exists",
            ));
        }
        if std::mem::take(&mut self.batched_overlay_deferred) {
            // Only a final flush knows its input is all there is.
            if left_exhausted && self.per_row_is_cheaper(ctx) {
                tracing::debug!(
                    input_rows = self.batched_accumulator.len(),
                    "join batched probe: too few rows for the overlay extent; per-row"
                );
                self.reroute_accumulator_per_row();
                return Ok(());
            }
            self.batched_overlay_mode = self.compute_batched_overlay_mode(ctx)?;
        }
        // The union variant carries its members' own plans; the one-graph
        // plan declines every union scope (`probe_lane_admission`).
        if self.union_plans().is_none()
            && matches!(self.batched_overlay_mode, ProbeLanePlan::Decline)
        {
            tracing::debug!(
                input_rows = self.batched_accumulator.len(),
                "join batched probe: overlay plan declined; per-row"
            );
            self.reroute_accumulator_per_row();
            return Ok(());
        }
        if std::mem::take(&mut self.batched_keys_unresolved) {
            self.resolve_accumulated_keys(ctx);
        }

        let accum_len = self.batched_accumulator.len();
        if let Some(direction) = self.wildcard_direction {
            self.wildcard_stream = Some(wildcard::WildcardJoin::new(self, ctx));
            tracing::debug!(?direction, accum_len, "batched wildcard join engaged");
            return Ok(());
        }
        if self.batched_object_eligible {
            self.flush_batched_object_accumulator_binary(ctx)
                .instrument(tracing::debug_span!(
                    "join_flush_batched_object_binary",
                    accum_len,
                    batch_size = ctx.batch_size,
                    to_t = ctx.to_t,
                ))
                .await
        } else if self.batched_exists_eligible {
            self.flush_batched_exists_accumulator_binary(ctx)
                .instrument(tracing::debug_span!(
                    "join_flush_batched_exists_binary",
                    accum_len,
                    batch_size = ctx.batch_size,
                    to_t = ctx.to_t,
                ))
                .await
        } else if self.batched_pair_eligible {
            self.flush_batched_pair_accumulator_binary(ctx)
                .instrument(tracing::debug_span!(
                    "join_flush_batched_pair_binary",
                    accum_len,
                    batch_size = ctx.batch_size,
                    to_t = ctx.to_t,
                ))
                .await
        } else {
            self.flush_batched_accumulator_binary(ctx)
                .instrument(tracing::debug_span!(
                    "join_flush_batched_binary",
                    accum_len,
                    batch_size = ctx.batch_size,
                    to_t = ctx.to_t,
                ))
                .await
        }
    }

    /// Clear all batched accumulator state after a flush or early return.
    fn clear_batched_state(&mut self) {
        self.batched_accumulator.clear();
        self.batched_pair_objects.clear();
        // Backlog rows still read their stored batches; the backlog drains
        // before any further left row, so the next flush clears them.
        if self.per_row_backlog.is_empty() {
            self.stored_left_batches.clear();
            self.current_left_batch_stored_idx = None;
        }
    }

    /// The batched probes over a default graph of several graphs of one
    /// ledger, or `None` where they stand down (stamped at
    /// [`NESTED_LOOP_BATCHED_UNION_SITE`] when the scope is such a union).
    ///
    /// Each member is read under the context `DatasetOperator` gives it, and
    /// must be the member `IndexScope::Union` certified (one store, its
    /// graph and `t`). A member whose own graph has novelty for the probed
    /// predicate declines the variant for now (`Novelty`); a member with no
    /// novelty and no branch holds nothing for it and is no reason to
    /// decline.
    fn plan_union_probe(&self, ctx: &ExecutionContext<'_>) -> Result<Option<UnionProbe>> {
        use crate::fast_path_outcome::{stamp_fast_path, FastPathFallback, FastPathOutcome};
        use crate::index_scope::IndexScope;
        if self.hide_list_members {
            // The request reads this triple as RDF lists (the Graph Store
            // `GET`), which no stored row is (`hiding_list_members` turned the
            // probes off).
            if let Some(IndexScope::Union(_)) = ctx.index_scope_policy_cleared() {
                let reason = if crate::execute::fast_paths_disabled() {
                    FastPathFallback::KillSwitch
                } else {
                    FastPathFallback::ListView
                };
                stamp_fast_path(
                    NESTED_LOOP_BATCHED_UNION_SITE,
                    FastPathOutcome::Fallback(reason),
                );
            }
            return Ok(None);
        }
        if !(self.batched_eligible || self.batched_object_eligible || self.batched_exists_eligible)
        {
            return Ok(None);
        }
        let Some(IndexScope::Union(set)) = ctx.index_scope_policy_cleared() else {
            return Ok(None);
        };
        let decline = |reason| {
            stamp_fast_path(
                NESTED_LOOP_BATCHED_UNION_SITE,
                FastPathOutcome::Fallback(reason),
            );
            Ok(None)
        };
        if crate::execute::fast_paths_disabled() {
            return decline(FastPathFallback::KillSwitch);
        }
        let (Some(pred), Some(store)) = (self.batched_predicate.as_ref(), ctx.binary_store())
        else {
            return decline(FastPathFallback::GateDeclined);
        };
        if ctx.is_history_range() || ctx.eager_materialization {
            return decline(FastPathFallback::GateDeclined);
        }
        if !matches!(
            crate::fast_path_common::policy_lane_for_predicates(
                ctx,
                &[pred],
                crate::fast_path_common::POLICY_PREDICATE_PROBE_SITE,
            ),
            crate::fast_path_common::PredicateFastPath::Allow
        ) {
            return decline(FastPathFallback::GateDeclined);
        }
        let ActiveGraphs::Many(graphs) = ctx.active_graphs() else {
            return decline(FastPathFallback::StoreMismatch);
        };
        if graphs.len() != set.members().len() || !Arc::ptr_eq(store, set.store()) {
            return decline(FastPathFallback::StoreMismatch);
        }
        let mut plans = Vec::with_capacity(graphs.len());
        for (graph, certified) in graphs.iter().zip(set.members()) {
            let member_ctx = ctx.with_graph_ref(graph);
            match member_ctx.index_scope_policy_cleared() {
                Some(IndexScope::One(member))
                    if Arc::ptr_eq(member.store(), set.store())
                        && member.g_id() == certified.g_id()
                        && member.to_t() == certified.to_t() => {}
                _ => return decline(FastPathFallback::StoreMismatch),
            }
            // A pooled member has only the subject lane, as a pooled graph
            // has on its own (`compute_batched_overlay_mode`).
            if !self.batched_eligible && store.is_pooled(member_ctx.binary_g_id) {
                return decline(FastPathFallback::GateDeclined);
            }
            // `Encoded`: the union variant emits encoded rows and never runs
            // under eager materialization (declined above).
            let plan = if self.batched_object_eligible {
                object_probe_lane_plan(&member_ctx, store, pred, LaneOutput::Encoded)?
            } else {
                subject_probe_lane_plan(&member_ctx, store, pred, LaneOutput::Encoded)?
            };
            match plan {
                ProbeLanePlan::Clean => plans.push(plan),
                ProbeLanePlan::Merge(_) | ProbeLanePlan::Decline => {
                    return decline(FastPathFallback::Novelty)
                }
            }
        }
        stamp_fast_path(NESTED_LOOP_BATCHED_UNION_SITE, FastPathOutcome::Proceed);
        Ok(Some(UnionProbe { plans }))
    }

    /// The union probe's plans, when the union variant is running.
    fn union_plans(&self) -> Option<Arc<UnionProbe>> {
        self.union_probe.clone().flatten()
    }

    /// Decide how the batched lanes handle the active overlay this call.
    ///
    /// The subject-probe and exists lanes merge overlay ops per probed
    /// subject; the bound-object lane merges them per probed object. Decline
    /// cases route to the overlay-correct per-row fallback
    /// before any accumulation, except for a plan deferred to the first flush
    /// ([`Self::defers_batched_overlay`]): that flush hands its rows to the
    /// per-row path when the plan declines.
    fn compute_batched_overlay_mode(&self, ctx: &ExecutionContext<'_>) -> Result<ProbeLanePlan> {
        // The lane planners' own admission, so an overlay-free graph settles
        // as `Clean` without needing a store — and its history and policy
        // gates run before that `Clean` regardless of eligibility. With no
        // batched predicate there is nothing for a policy to clear, and the
        // empty set declines under any non-root policy.
        let preds: &[&Sid] = match self.batched_predicate.as_ref() {
            Some(pred) => &[pred],
            None => &[],
        };
        // A pooled graph has only the subject lane, read from the pooled GSPO,
        // and only where persisted rows are the whole answer.
        if crate::fast_path_common::active_graph_pooled(ctx) {
            let subject_lane_only = self.batched_eligible
                && !self.batched_object_eligible
                && !self.batched_exists_eligible
                && !self.batched_pair_eligible
                && self.wildcard_direction.is_none();
            return Ok(if subject_lane_only {
                crate::fast_path_common::pooled_probe_lane(ctx, preds)
            } else {
                ProbeLanePlan::Decline
            });
        }
        let admitted =
            crate::fast_path_common::probe_lane_admission(ctx, preds, self.batched_lane_output());
        if self.wildcard_direction.is_some() {
            // The shared cursor reads persisted state only. Keep the first
            // query lane restricted to HEAD, one ledger/graph, and no novelty.
            return Ok(
                if !matches!(admitted, Some(ProbeLanePlan::Decline))
                    && !crate::fast_paths_disabled()
                    && self.mode.is_current()
                    && ctx.from_t.is_none()
                    && !ctx.is_multi_ledger()
                    && !ctx.eager_materialization
                    && !ctx.reasoning_active
                    && matches!(ctx.active_graphs(), ActiveGraphs::Single)
                    && ctx.overlay_free_single_graph()
                    && ctx.binary_store().is_some_and(|s| ctx.to_t >= s.max_t())
                {
                    ProbeLanePlan::Clean
                } else {
                    ProbeLanePlan::Decline
                },
            );
        }
        if let Some(plan) = admitted {
            return Ok(plan);
        }
        if !(self.batched_eligible
            || self.batched_object_eligible
            || self.batched_exists_eligible
            || self.batched_pair_eligible)
        {
            return Ok(ProbeLanePlan::Decline);
        }
        let (Some(store), Some(pred)) = (ctx.binary_store(), self.batched_predicate.as_ref())
        else {
            return Ok(ProbeLanePlan::Decline);
        };
        if self.batched_object_eligible {
            object_probe_lane_plan(ctx, store, pred, self.batched_lane_output())
        } else {
            subject_probe_lane_plan(ctx, store, pred, self.batched_lane_output())
        }
    }

    /// Phase 1: Resolve the batched predicate SID to a binary-index p_id.
    ///
    /// Returns `None` if the predicate is not in the binary index (no results
    /// possible), and refuses when the lane merges its novelty
    /// ([`p_id_or_none`]): one graph's, or any union member's.
    fn resolve_batched_predicate(&self, store: &BinaryIndexStore) -> Result<Option<u32>> {
        let pred_sid = self.batched_predicate.as_ref().unwrap();
        let merges = |plan: &ProbeLanePlan| matches!(plan, ProbeLanePlan::Merge(_));
        let merging = match self.union_plans() {
            Some(union) => union.plans.iter().any(merges),
            None => merges(&self.batched_overlay_mode),
        };
        p_id_or_none(store, pred_sid, || Ok(merging))
    }

    /// Phase 2: Group accumulator entries by subject ID.
    ///
    /// Returns `(s_id → accumulator indices, sorted unique s_ids)`.
    /// The s_ids are already stored as raw u64 in the accumulator — no dictionary lookup needed.
    fn group_accumulator_by_subject(&self) -> (FxHashMap<u64, Vec<usize>>, Vec<u64>) {
        // Keyed on raw u64 subject IDs and rebuilt every flush, so use a fast
        // integer hash and pre-size to the accumulator length to avoid SipHash
        // and repeated rehash growth (a top self-time cost on star-join workloads).
        let mut s_id_to_accum: FxHashMap<u64, Vec<usize>> =
            FxHashMap::with_capacity_and_hasher(self.batched_accumulator.len(), FxBuildHasher);
        let mut unique_s_ids: Vec<u64> = Vec::with_capacity(self.batched_accumulator.len());
        for (accum_idx, (_, _, (_, s_id))) in self.batched_accumulator.iter().enumerate() {
            s_id_to_accum.entry(*s_id).or_default().push(accum_idx);
            unique_s_ids.push(*s_id);
        }
        unique_s_ids.sort_unstable();
        unique_s_ids.dedup();
        (s_id_to_accum, unique_s_ids)
    }

    /// Group accumulator entries by object. Returns, per object type, its
    /// distinct keys in order with each key's match-list index, and per
    /// accumulator entry its object's list.
    ///
    /// One map per type keeps the keys plain `u64`s to hash and sort. A join
    /// usually binds a single type, so only the first map is sized for the
    /// whole window.
    fn group_accumulator_by_object(&self) -> (Vec<ObjectProbeGroup>, Vec<u32>) {
        let mut by_type: Vec<(u16, FxHashMap<u64, u32>)> = Vec::new();
        let mut slot_of_type: FxHashMap<u16, usize> = FxHashMap::default();
        let mut entry_list: Vec<u32> = Vec::with_capacity(self.batched_accumulator.len());
        let mut lists = 0u32;
        let mut slot = usize::MAX;
        for (_, _, (o_type, o_key)) in &self.batched_accumulator {
            if by_type.get(slot).is_none_or(|(t, _)| t != o_type) {
                slot = *slot_of_type.entry(*o_type).or_insert_with(|| {
                    let capacity = if by_type.is_empty() {
                        self.batched_accumulator.len()
                    } else {
                        0
                    };
                    by_type.push((
                        *o_type,
                        FxHashMap::with_capacity_and_hasher(capacity, FxBuildHasher),
                    ));
                    by_type.len() - 1
                });
            }
            let list = *by_type[slot].1.entry(*o_key).or_insert_with(|| {
                lists += 1;
                lists - 1
            });
            entry_list.push(list);
        }
        let groups = by_type
            .into_iter()
            .map(|(o_type, list_of_key)| {
                let mut keyed: Vec<(u64, u32)> = list_of_key.into_iter().collect();
                keyed.sort_unstable();
                let (keys, lists) = keyed.into_iter().unzip();
                ObjectProbeGroup {
                    o_type,
                    keys,
                    lists,
                }
            })
            .collect();
        (groups, entry_list)
    }

    /// Phase 3: Compute the PSOT leaf range for a predicate + subject range.
    ///
    /// Restricts the scan to the predicate's PSOT partition AND the subject range
    /// of the current left batch. Without subject bounds we'd scan the entire
    /// predicate partition even when subjects fall into a narrow range.
    fn find_psot_leaf_range(
        branch: &fluree_db_binary_index::BranchManifest,
        _g_id: GraphId,
        p_id: u32,
        min_s_id: u64,
        max_s_id: u64,
    ) -> std::ops::Range<usize> {
        use fluree_db_binary_index::format::run_record_v2::{cmp_v2_for_order, RunRecordV2};
        use fluree_db_binary_index::RunSortOrder;

        let cmp = cmp_v2_for_order(RunSortOrder::Psot);
        let min_key = RunRecordV2 {
            s_id: SubjectId::from_u64(min_s_id),
            o_key: 0,
            p_id,
            t: 0,
            o_i: 0,
            o_type: 0,
            g_id: _g_id,
        };
        let max_key = RunRecordV2 {
            s_id: SubjectId::from_u64(max_s_id),
            o_key: u64::MAX,
            p_id,
            t: u32::MAX,
            o_i: LIST_INDEX_NONE,
            o_type: u16::MAX,
            g_id: _g_id,
        };
        branch.find_leaves_in_range(&min_key, &max_key, cmp)
    }

    /// GSPO leaves holding graph `g_id`'s rows for subjects in
    /// `[min_s_id, max_s_id]`.
    fn find_gspo_leaf_range(
        branch: &fluree_db_binary_index::BranchManifest,
        g_id: GraphId,
        min_s_id: u64,
        max_s_id: u64,
    ) -> std::ops::Range<usize> {
        use fluree_db_binary_index::format::run_record_v2::{cmp_v2_g_spot, RunRecordV2};
        let key = |s_id: u64, low: bool| RunRecordV2 {
            s_id: SubjectId::from_u64(s_id),
            o_key: if low { 0 } else { u64::MAX },
            p_id: if low { 0 } else { u32::MAX },
            t: if low { 0 } else { u32::MAX },
            o_i: if low { 0 } else { u64::MAX },
            o_type: if low { 0 } else { u16::MAX },
            g_id,
        };
        branch.find_leaves_in_range(&key(min_s_id, true), &key(max_s_id, false), cmp_v2_g_spot)
    }

    /// [`Self::scan_matches`] for a pooled graph: within GSPO the graph's rows
    /// are one run ordered by subject, so each leaflet narrows to the graph by
    /// its graph column and the predicate is checked per row. Persisted rows
    /// only: the lane admits a pooled graph only overlay-free at the index's
    /// `t`.
    #[allow(clippy::too_many_arguments)]
    fn scan_matches_pooled(
        &self,
        ctx: &ExecutionContext<'_>,
        store: &BinaryIndexStore,
        branch: &fluree_db_binary_index::BranchManifest,
        leaf_range: std::ops::Range<usize>,
        p_id: u32,
        g_id: GraphId,
        unique_s_ids: &[u64],
        s_id_to_accum: &FxHashMap<u64, Vec<usize>>,
        dict_overlay: &Option<crate::dict_overlay::DictOverlay>,
        on_match: &mut dyn FnMut(SubjectMatch<'_>) -> Result<()>,
    ) -> Result<()> {
        use fluree_db_binary_index::format::run_record_v2::read_ordered_key_v2;
        use fluree_db_binary_index::RunSortOrder;

        let (Some(&s_min), Some(&s_max)) = (unique_s_ids.first(), unique_s_ids.last()) else {
            return Ok(());
        };
        let proj = fluree_db_binary_index::ColumnProjection::all();
        for leaf_idx in leaf_range {
            ctx.check_cancelled()?;
            let leaf = prepare_leaf_for_scan(store, &branch.leaves[leaf_idx], false)?;
            for (leaflet_idx, entry) in leaf.dir().entries.iter().enumerate() {
                if entry.row_count == 0 {
                    continue;
                }
                let first = read_ordered_key_v2(RunSortOrder::Gspo, &entry.first_key);
                let last = read_ordered_key_v2(RunSortOrder::Gspo, &entry.last_key);
                if (first.g_id, first.s_id.as_u64()) > (g_id, s_max)
                    || (last.g_id, last.s_id.as_u64()) < (g_id, s_min)
                {
                    continue;
                }
                ctx.check_cancelled()?;
                let batch = leaf.load_leaflet(store, leaflet_idx, &proj, None, &ctx.tracker)?;
                let key = |i: usize| (batch.g_id.get_or(i, 0), batch.s_id.get(i));
                let start = partition_rows(batch.row_count, |i| key(i) < (g_id, s_min));
                let end = partition_rows(batch.row_count, |i| key(i) <= (g_id, s_max));
                for row in start..end {
                    if batch.p_id.get_or(row, 0) != p_id {
                        continue;
                    }
                    let s_id = batch.s_id.get(row);
                    let Some(accum_indices) = s_id_to_accum.get(&s_id) else {
                        continue;
                    };
                    let o_type_val = entry
                        .o_type_const
                        .unwrap_or_else(|| batch.o_type.get_or(row, 0));
                    let o_key_val = batch.o_key.get(row);
                    let o_i_val = batch.o_i.get_or(row, LIST_INDEX_NONE);
                    if !self.batched_row_matches_object_bounds(
                        store, g_id, p_id, o_type_val, o_key_val,
                    )? {
                        continue;
                    }
                    let obj_binding = if o_type_val == OType::IRI_REF.as_u16()
                        || o_type_val == OType::BLANK_NODE.as_u16()
                    {
                        Binding::encoded_sid(o_key_val)
                    } else {
                        build_probe_object_binding(
                            ctx,
                            store,
                            dict_overlay.as_ref(),
                            p_id,
                            o_type_val,
                            o_key_val,
                            o_i_val,
                            batch.t.get_or(row, 0) as i64,
                        )?
                    };
                    on_match(SubjectMatch {
                        s_id,
                        accum: accum_indices,
                        object: &obj_binding,
                        o_i: o_i_val,
                    })?;
                }
            }
        }
        Ok(())
    }

    /// Where a subject probe of `p_id` over `unique_s_ids` (sorted, non-empty)
    /// reads graph `g_id` under `plan`: a pooled graph's run of the pooled
    /// GSPO, otherwise the graph's PSOT leaves. `None` when the graph has no
    /// PSOT branch, so holds nothing for the probe; a merge over one is
    /// refused ([`branch_or_none`]).
    fn one_graph_subject_source<'s>(
        store: &'s BinaryIndexStore,
        g_id: GraphId,
        p_id: u32,
        unique_s_ids: &[u64],
        plan: &ProbeLanePlan,
    ) -> Result<Option<SubjectProbeSource<'s>>> {
        use fluree_db_binary_index::RunSortOrder;
        let (s_min, s_max) = (
            unique_s_ids[0],
            *unique_s_ids.last().expect("non-empty probe"),
        );
        // One reconciler per flush: probed keys recur across flushes with new
        // left rows, so consumed-state must not outlive this flush.
        let probe_ops = match plan {
            ProbeLanePlan::Merge(ops) => ProbeOps::new(ops.clone()),
            _ => None,
        };
        if store.is_pooled(g_id) {
            let branch = store
                .pool_branch(RunSortOrder::Gspo)
                .ok_or_else(|| QueryError::Internal("pooled GSPO index not found".into()))?;
            return Ok(Some(SubjectProbeSource::One {
                branch,
                leaf_range: Self::find_gspo_leaf_range(branch, g_id, s_min, s_max),
                pooled_graph: Some(g_id),
                probe_ops,
            }));
        }
        let merging = matches!(plan, ProbeLanePlan::Merge(_));
        let Some(branch) = branch_or_none(store, g_id, RunSortOrder::Psot, merging)? else {
            return Ok(None);
        };
        Ok(Some(SubjectProbeSource::One {
            branch,
            leaf_range: Self::find_psot_leaf_range(branch, g_id, p_id, s_min, s_max),
            pooled_graph: None,
            probe_ops,
        }))
    }

    /// Phase 4, from wherever the probe reads ([`SubjectProbeSource`]).
    #[allow(clippy::too_many_arguments)]
    fn probe_subjects(
        &self,
        ctx: &ExecutionContext<'_>,
        store: &Arc<BinaryIndexStore>,
        p_id: u32,
        unique_s_ids: &[u64],
        s_id_to_accum: &FxHashMap<u64, Vec<usize>>,
        dict_overlay: &Option<crate::dict_overlay::DictOverlay>,
        source: &mut SubjectProbeSource<'_>,
        on_match: &mut dyn FnMut(SubjectMatch<'_>) -> Result<()>,
    ) -> Result<()> {
        match source {
            SubjectProbeSource::One {
                branch,
                leaf_range,
                pooled_graph,
                probe_ops,
            } => self.scan_matches(
                ctx,
                store,
                branch,
                leaf_range.clone(),
                p_id,
                *pooled_graph,
                unique_s_ids,
                s_id_to_accum,
                dict_overlay,
                probe_ops.as_mut(),
                on_match,
            ),
            SubjectProbeSource::Union(union) => self.scan_matches_union(
                ctx,
                store,
                p_id,
                unique_s_ids,
                s_id_to_accum,
                &union.plans,
                on_match,
            ),
        }
    }

    /// [`Self::scan_matches`] over every member of a union of one ledger's
    /// graphs, each under its own context, then one row per fact of the union
    /// ([`union_keep`]). Rows leave decoded ([`UnionMatch`]).
    #[allow(clippy::too_many_arguments)]
    fn scan_matches_union(
        &self,
        ctx: &ExecutionContext<'_>,
        store: &Arc<BinaryIndexStore>,
        p_id: u32,
        unique_s_ids: &[u64],
        s_id_to_accum: &FxHashMap<u64, Vec<usize>>,
        plans: &[ProbeLanePlan],
        on_match: &mut dyn FnMut(SubjectMatch<'_>) -> Result<()>,
    ) -> Result<()> {
        let ActiveGraphs::Many(graphs) = ctx.active_graphs() else {
            return Err(QueryError::Internal(
                "a union probe ran without the union's graphs".into(),
            ));
        };
        let mut matches: Vec<UnionMatch> = Vec::new();
        for (member, (graph, plan)) in graphs.iter().zip(plans).enumerate() {
            let member_ctx = ctx.with_graph_ref(graph);
            // A member with no branch holds nothing for the probe, as on one
            // graph.
            let Some(mut source) = Self::one_graph_subject_source(
                store,
                member_ctx.binary_g_id,
                p_id,
                unique_s_ids,
                plan,
            )?
            else {
                continue;
            };
            let dict_overlay = make_dict_overlay(&member_ctx, store);
            self.probe_subjects(
                &member_ctx,
                store,
                p_id,
                unique_s_ids,
                s_id_to_accum,
                &dict_overlay,
                &mut source,
                &mut |m| {
                    matches.push(UnionMatch::new(m.s_id, member, m.object, m.o_i));
                    Ok(())
                },
            )?;
        }
        let (dicts, gv) = EqualityNorm::parts(&self.norm);
        let keep = union_keep(&matches, 2, |set, m| {
            Ok(set.insert(
                [&Binding::encoded_sid(m.key), &m.object],
                Some(FactRef {
                    object: None,
                    list_index: m.list_index(),
                }),
                dicts,
                gv,
            )?)
        })?;
        for (m, keep) in matches.iter().zip(keep) {
            let Some(accum) = s_id_to_accum.get(&m.key).filter(|_| keep) else {
                continue;
            };
            on_match(SubjectMatch {
                s_id: m.key,
                accum,
                object: &m.object,
                o_i: m.o_i,
            })?;
        }
        Ok(())
    }

    /// Phase 4: Scan PSOT leaves, matching accumulated subjects and invoking
    /// `on_match` per matched (left-row group, object) pair ([`SubjectMatch`]).
    ///
    /// Uses V3 column-based leaf loading via `get_leaf_bytes_sync` + `load_leaflet_columns_cached`,
    /// binary-searches for matching subjects within each leaflet's p_id segment, and builds the
    /// late-materialized object binding. The decoded object plus the accumulator indices that
    /// share the matched subject are handed to `on_match`, which owns the scatter representation
    /// (full combined rows for the Bind path, right-only tails for the fast path).
    #[allow(clippy::too_many_arguments)]
    fn scan_matches(
        &self,
        ctx: &ExecutionContext<'_>,
        store: &BinaryIndexStore,
        branch: &fluree_db_binary_index::BranchManifest,
        leaf_range: std::ops::Range<usize>,
        p_id: u32,
        pooled_graph: Option<GraphId>,
        unique_s_ids: &[u64],
        s_id_to_accum: &FxHashMap<u64, Vec<usize>>,
        dict_overlay: &Option<crate::dict_overlay::DictOverlay>,
        mut probe_ops: Option<&mut ProbeOps>,
        on_match: &mut dyn FnMut(SubjectMatch<'_>) -> Result<()>,
    ) -> Result<()> {
        let scan_start = Instant::now();

        let mut leaves_opened: u64 = 0;
        let mut leaflets_scanned: u64 = 0;
        let mut matched_rows: u64 = 0;
        let need_replay = ctx.to_t < store.max_t();
        let replay_to = need_replay.then_some(ctx.to_t);
        let proj = fluree_db_binary_index::ColumnProjection::all();
        // Leaves are checked only while the probe set is under twice the
        // leaf range. Past that, scattered subjects leave few leaves empty,
        // and the check in this loop measurably slows a dense probe even
        // when it skips nothing; such a probe opens every leaf in range.
        let check_leaves = unique_s_ids.len() < 2 * leaf_range.len();

        if let Some(g_id) = pooled_graph {
            debug_assert!(probe_ops.is_none(), "pooled subject lane runs overlay-free");
            return self.scan_matches_pooled(
                ctx,
                store,
                branch,
                leaf_range,
                p_id,
                g_id,
                unique_s_ids,
                s_id_to_accum,
                dict_overlay,
                on_match,
            );
        }

        for leaf_idx in leaf_range {
            ctx.check_cancelled()?;
            let leaf_entry = &branch.leaves[leaf_idx];
            if check_leaves
                && !psot_leaf_may_hold_subjects(leaf_entry, p_id, unique_s_ids, need_replay)
            {
                continue;
            }
            leaves_opened += 1;
            let leaf = prepare_leaf_for_scan(store, leaf_entry, need_replay)?;

            for (leaflet_idx, entry) in leaf.dir().entries.iter().enumerate() {
                ctx.check_cancelled()?;
                // An empty-after-retract leaflet (`row_count == 0`) is preserved
                // by the indexer for time-travel replay. Skip only when there is
                // also no history past `to_t` to reconstruct.
                let needs_history_replay = entry.replays_history(replay_to);
                if entry.row_count == 0 && !needs_history_replay {
                    continue;
                }
                // Skip leaflets that don't contain our predicate. The indexer
                // preserves `p_const` on empty-after-retract leaflets so this
                // filter is still safe.
                if entry.p_const.is_some() && entry.p_const != Some(p_id) {
                    continue;
                }
                if !needs_history_replay
                    && !entry.may_hold_keys(
                        fluree_db_binary_index::RunSortOrder::Psot,
                        Some(p_id),
                        unique_s_ids,
                    )
                {
                    continue;
                }

                leaflets_scanned += 1;
                let batch =
                    leaf.load_leaflet(store, leaflet_idx, &proj, replay_to, &ctx.tracker)?;
                // Rows restored by replay keep their own types, which the
                // constant, taken over the live rows, does not describe.
                let o_type_const = entry.o_type_const_for(needs_history_replay);
                ctx.check_cancelled()?;

                let (p_start, p_end) =
                    psot_predicate_run(&batch, entry, p_id, needs_history_replay);
                if p_start == p_end {
                    continue;
                }

                let leaflet_s_min = batch.s_id.get(p_start);
                let leaflet_s_max = batch.s_id.get(p_end - 1);
                let subj_start = unique_s_ids.partition_point(|&x| x < leaflet_s_min);
                let subj_end = unique_s_ids.partition_point(|&x| x <= leaflet_s_max);
                if subj_start >= subj_end {
                    continue;
                }

                // Stream matched rows straight into the object-decode + on_match
                // path in PSOT `(p_id, s_id, ...)` order — no per-leaflet `matches`
                // Vec to allocate, grow, and replay.
                let mut runs = SubjectRuns::new(&batch, p_start, p_end);
                for &s_id in &unique_s_ids[subj_start..subj_end] {
                    let Some(accum_indices) = s_id_to_accum.get(&s_id) else {
                        continue;
                    };
                    let rows = runs.next_run(s_id);
                    if rows.is_empty() {
                        continue;
                    }
                    // One window of this subject's novelty ops per (leaflet,
                    // subject); empty (the common case) keeps the row loop free
                    // of per-row overlay work.
                    let probe_window = probe_ops
                        .as_mut()
                        .map(|p| p.subject_window(s_id))
                        .filter(|w| !w.is_empty());
                    for row in rows {
                        matched_rows += 1;
                        let o_type_val =
                            o_type_const.unwrap_or_else(|| batch.o_type.get_or(row, 0));
                        let o_key_val = batch.o_key.get(row);
                        let o_i_val = batch.o_i.get_or(row, LIST_INDEX_NONE);
                        if let (Some(probe), Some(win)) = (probe_ops.as_mut(), &probe_window) {
                            if probe.base_row_fate(win, p_id, o_type_val, o_key_val, o_i_val)
                                == RowFate::Drop
                            {
                                continue;
                            }
                        }
                        if !self.batched_row_matches_object_bounds(
                            store,
                            ctx.binary_g_id,
                            p_id,
                            o_type_val,
                            o_key_val,
                        )? {
                            continue;
                        }

                        let obj_binding = subject_lane_object_binding(
                            ctx,
                            store,
                            dict_overlay.as_ref(),
                            p_id,
                            o_type_val,
                            o_key_val,
                            o_i_val,
                            batch.t.get_or(row, 0) as i64,
                        )?;

                        on_match(SubjectMatch {
                            s_id,
                            accum: accum_indices,
                            object: &obj_binding,
                            o_i: o_i_val,
                        })?;
                    }
                }
            }
        }

        // Inject novelty-only matches: unconsumed asserts for probed subjects
        // (facts with no identical base row — including subjects absent from
        // the base index entirely). The `emit_overlay_only` analogue; runs
        // through the same bounds check and `on_match` path as base rows.
        if let Some(probe) = probe_ops {
            for &s_id in unique_s_ids {
                let Some(accum_indices) = s_id_to_accum.get(&s_id) else {
                    continue;
                };
                probe.drain_asserts_for_subject(s_id, |op| {
                    if !self.injected_op_matches_object_bounds(
                        store,
                        ctx,
                        dict_overlay,
                        p_id,
                        op.o_type,
                        op.o_key,
                    )? {
                        return Ok(());
                    }
                    let obj_binding = subject_lane_object_binding(
                        ctx,
                        store,
                        dict_overlay.as_ref(),
                        p_id,
                        op.o_type,
                        op.o_key,
                        op.o_i,
                        op.t,
                    )?;
                    matched_rows += 1;
                    on_match(SubjectMatch {
                        s_id,
                        accum: accum_indices,
                        object: &obj_binding,
                        o_i: op.o_i,
                    })
                })?;
            }
        }

        tracing::debug!(
            scan_ms = (scan_start.elapsed().as_secs_f64() * 1000.0) as u64,
            leaves_opened,
            leaflets_scanned,
            matched_rows,
            "join batched binary scan complete"
        );

        // The join reads leaflets itself here, so these rows cross no other
        // charging surface: without this a subject-driven NLJ chain expanded
        // its whole probe side for free. `matched_rows` is already tallied by
        // the loop above for the debug line, so the charge costs one
        // `fetch_add` at the scan boundary and nothing per row.
        charge_probe_rows(ctx, matched_rows as usize)?;

        Ok(())
    }

    fn batched_row_matches_object_bounds(
        &self,
        store: &BinaryIndexStore,
        g_id: GraphId,
        p_id: u32,
        o_type: u16,
        o_key: u64,
    ) -> Result<bool> {
        let Some(bounds) = &self.object_bounds else {
            return Ok(true);
        };
        let val = store
            .decode_value_v3(o_type, o_key, p_id, g_id)
            .map_err(|e| QueryError::Internal(format!("decode_value_v3 (batched bounds): {e}")))?;
        Ok(bounds.matches_encoded(&val, OType::from_u16(o_type)))
    }

    /// Object-bounds check for an injected novelty assert. Ids minted in dict
    /// novelty resolve through `dict_overlay` (which falls back to the base
    /// dictionaries for indexed ids), mirroring the binding decode path.
    fn injected_op_matches_object_bounds(
        &self,
        store: &BinaryIndexStore,
        ctx: &ExecutionContext<'_>,
        dict_overlay: &Option<crate::dict_overlay::DictOverlay>,
        p_id: u32,
        o_type: u16,
        o_key: u64,
    ) -> Result<bool> {
        let Some(bounds) = &self.object_bounds else {
            return Ok(true);
        };
        let val = decode_overlay_object(ctx, store, dict_overlay.as_ref(), p_id, o_type, o_key)?;
        Ok(bounds.matches_encoded(&val, OType::from_u16(o_type)))
    }

    /// Phase 5: Assemble scattered results into output batches in left-row order.
    ///
    /// Drains the scatter buffer (indexed by accumulator position) into columnar
    /// output batches, respecting `batch_size`. Clears accumulator state when done.
    fn emit_scatter_to_output(
        &mut self,
        mut scatter: Vec<Vec<Vec<Binding>>>,
        batch_size: usize,
    ) -> Result<()> {
        let accum_len = scatter.len();
        let num_cols = self.combined_schema.len();
        let mut output_columns: Vec<Vec<Binding>> = (0..num_cols)
            .map(|_| Vec::with_capacity(batch_size))
            .collect();
        let mut rows_added = 0;

        for scatter_item in scatter.iter_mut().take(accum_len) {
            for combined in scatter_item.drain(..) {
                for (col, val) in combined.into_iter().enumerate() {
                    output_columns[col].push(val);
                }
                rows_added += 1;

                if rows_added >= batch_size {
                    if num_cols == 0 {
                        self.batched_output
                            .push_back(Batch::empty_schema_with_len(rows_added));
                    } else {
                        let batch = Batch::new(self.combined_schema.clone(), output_columns)?;
                        self.batched_output.push_back(batch);
                    }
                    output_columns = (0..num_cols)
                        .map(|_| Vec::with_capacity(batch_size))
                        .collect();
                    rows_added = 0;
                }
            }
        }

        if rows_added > 0 {
            if num_cols == 0 {
                self.batched_output
                    .push_back(Batch::empty_schema_with_len(rows_added));
            } else {
                let batch = Batch::new(self.combined_schema.clone(), output_columns)?;
                self.batched_output.push_back(batch);
            }
        }

        self.clear_batched_state();
        Ok(())
    }

    /// Whether any inline operator is a `Bind` (which appends or clobbers a
    /// column and therefore requires a materialized combined row).
    fn inline_has_bind(&self) -> bool {
        self.inline_ops
            .iter()
            .any(|op| matches!(op, InlineOperator::Bind { .. }))
    }

    /// Phase 5 (fast path): assemble a right-only flat scatter into output
    /// batches in left-row order.
    ///
    /// `scatter[accum_idx]` holds the right-side tails of every match for that
    /// accumulator slot, concatenated (each tail is `right_width` bindings). The
    /// left columns are reconstructed from the stored left batch via the
    /// accumulator's `(batch_idx, row_idx)` and written directly into the output
    /// columns — no per-match `combined` Vec and no transpose. Only used when
    /// `right_width >= 1`, so `combined_schema` is never empty here.
    fn emit_right_scatter_to_output(
        &mut self,
        scatter: Vec<Vec<Binding>>,
        right_width: usize,
        batch_size: usize,
    ) -> Result<()> {
        let num_cols = self.combined_schema.len();
        let left_len = self.left_schema.len();
        let mut output_columns: Vec<Vec<Binding>> = (0..num_cols)
            .map(|_| Vec::with_capacity(batch_size))
            .collect();
        let mut rows_added = 0usize;

        for (accum_idx, tails) in scatter.into_iter().enumerate() {
            if tails.is_empty() {
                continue;
            }
            let (batch_idx, row_idx, _) = self.batched_accumulator[accum_idx];
            let n_matches = tails.len() / right_width;
            let mut tail_iter = tails.into_iter();
            for _ in 0..n_matches {
                for (col, out_col) in output_columns.iter_mut().enumerate().take(left_len) {
                    out_col.push(
                        self.stored_left_batches[batch_idx]
                            .get_by_col(row_idx, col)
                            .clone(),
                    );
                }
                for off in 0..right_width {
                    // `tails.len()` is a multiple of `right_width` by construction.
                    output_columns[left_len + off].push(tail_iter.next().unwrap());
                }
                rows_added += 1;

                if rows_added >= batch_size {
                    let batch = Batch::new(self.combined_schema.clone(), output_columns)?;
                    self.batched_output.push_back(batch);
                    output_columns = (0..num_cols)
                        .map(|_| Vec::with_capacity(batch_size))
                        .collect();
                    rows_added = 0;
                }
            }
        }

        if rows_added > 0 {
            let batch = Batch::new(self.combined_schema.clone(), output_columns)?;
            self.batched_output.push_back(batch);
        }

        self.clear_batched_state();
        Ok(())
    }

    /// Binary-index batched scan orchestrator.
    ///
    /// Implements a true batched scan over PSOT leaf files:
    /// 1. Resolve the fixed predicate to a binary-index p_id
    /// 2. Group accumulated subjects by s_id
    /// 3. Compute the PSOT leaf range for the subject range
    /// 4. Scan candidate leaves, matching subjects and scattering results
    /// 5. Emit output batches in left-row order
    ///
    /// This avoids opening/decompressing leaflets once per subject, which can be
    /// catastrophically slow for large left batches.
    async fn flush_batched_accumulator_binary(&mut self, ctx: &ExecutionContext<'_>) -> Result<()> {
        if self.batched_accumulator.is_empty() {
            return Ok(());
        }

        let overall_start = Instant::now();
        let store = ctx.binary_store().unwrap().clone();

        // Create DictOverlay for novelty-aware decoding in the fallback path.
        let dict_overlay = make_dict_overlay(ctx, &store);

        // Phase 1: Resolve predicate
        let p_id = match self.resolve_batched_predicate(&store)? {
            Some(id) => id,
            None => {
                self.clear_batched_state();
                return Ok(());
            }
        };

        // Phase 2+3: Group by subject and find PSOT leaf range
        let (s_id_to_accum, unique_s_ids) = self.group_accumulator_by_subject();
        if unique_s_ids.is_empty() {
            self.clear_batched_state();
            return Ok(());
        }
        let mut source = match self.union_plans() {
            Some(union) => SubjectProbeSource::Union(union),
            // A graph the index has no PSOT branch for holds nothing for the
            // probe, so its left rows (from novelty) match nothing.
            None => match Self::one_graph_subject_source(
                &store,
                ctx.binary_g_id,
                p_id,
                &unique_s_ids,
                &self.batched_overlay_mode,
            )? {
                Some(source) => source,
                None => {
                    self.clear_batched_state();
                    return Ok(());
                }
            },
        };

        // Phase 4+5: Scan leaves, scatter matches by accumulator position, emit
        // output batches in left-row order. Two scatter representations:
        //
        //  * Fast path (`right_width >= 1` and no `Bind` inline ops): a right-only
        //    flat scatter (`Vec<Vec<Binding>>`, the right-side tails concatenated
        //    per accumulator slot). Inline FILTERs run against a `CombinedRowView`
        //    over the stored left row + right tail — no per-match `combined` Vec.
        //    `emit_right_scatter_to_output` writes left columns (cloned once) and
        //    right tails directly into the output columns. During `drain_count`,
        //    the same callback counts surviving matches without scatter/output.
        //  * Bind/general path: full combined rows scattered into
        //    `Vec<Vec<Vec<Binding>>>`, then transposed by `emit_scatter_to_output`.
        //    Binds may append or clobber columns, so the row must be materialized.
        let right_width = self.combined_schema.len() - self.left_schema.len();
        if right_width >= 1 && !self.inline_has_bind() {
            let left_len = self.left_schema.len();
            let combined_schema = self.combined_schema.clone();
            let count_only = self.count_only.is_some();
            let grouped_count = self.grouped_count.is_some();
            let mut row_counts = if grouped_count {
                vec![0u64; self.batched_accumulator.len()]
            } else {
                Vec::new()
            };
            let mut counted_rows = 0;
            let mut scatter: Vec<Vec<Binding>> = if count_only || grouped_count {
                ctx.checkpoint()?;
                Vec::new()
            } else {
                vec![Vec::new(); self.batched_accumulator.len()]
            };
            {
                let mut on_match = |m: SubjectMatch<'_>| -> Result<()> {
                    let (accum_indices, obj) = (m.accum, m.object);
                    // Right-side tail (object + any right-scan inline outputs) is
                    // independent of the left row, so build it once per match.
                    let mut right_bindings = Vec::with_capacity(self.right_new_vars.len());
                    for _ in 0..self.right_new_vars.len() {
                        right_bindings.push(obj.clone());
                    }
                    if !self.apply_right_scan_inline_ops(ctx, &mut right_bindings)? {
                        return Ok(());
                    }
                    if count_only && self.inline_ops.is_empty() {
                        counted_rows =
                            checked_join_count(counted_rows, accum_indices.len() as u64)?;
                        return Ok(());
                    }
                    for &accum_idx in accum_indices {
                        let (batch_idx, row_idx, _) = self.batched_accumulator[accum_idx];
                        if !self.inline_ops.is_empty() {
                            let view = CombinedRowView {
                                left_batch: &self.stored_left_batches[batch_idx],
                                left_row: row_idx,
                                left_len,
                                right: &right_bindings,
                                schema: &combined_schema,
                            };
                            if !apply_inline_filters_view(&self.inline_ops, &view, ctx)? {
                                continue;
                            }
                        }
                        if count_only {
                            counted_rows = checked_join_count(counted_rows, 1)?;
                        } else if grouped_count {
                            row_counts[accum_idx] = checked_join_count(row_counts[accum_idx], 1)?;
                        } else {
                            scatter[accum_idx].extend(right_bindings.iter().cloned());
                        }
                    }
                    Ok(())
                };
                self.probe_subjects(
                    ctx,
                    &store,
                    p_id,
                    &unique_s_ids,
                    &s_id_to_accum,
                    &dict_overlay,
                    &mut source,
                    &mut on_match,
                )?;
            }
            if let Some(groups) = self.grouped_count.as_mut() {
                // A flush may contain many input batches. Bound the interval
                // between budget/deadline checks while growing the group map.
                let batch_size = ctx.batch_size.max(1);
                for (chunk_idx, counts) in row_counts.chunks(batch_size).enumerate() {
                    let before = groups.groups.len();
                    for (offset, &count) in counts.iter().enumerate() {
                        let (batch_idx, row_idx, _) =
                            self.batched_accumulator[chunk_idx * batch_size + offset];
                        groups.add_row(
                            &self.stored_left_batches[batch_idx],
                            row_idx,
                            count,
                            true,
                        )?;
                        groups.counted_rows = checked_join_count(groups.counted_rows, count)?;
                    }
                    groups.record_growth(ctx, before)?;
                }
                self.clear_batched_state();
            } else if let Some(total) = self.count_only.as_mut() {
                ctx.checkpoint()?;
                *total = checked_join_count(*total, counted_rows)?;
                tracing::debug!(counted_rows, "join batched count flush complete");
                self.clear_batched_state();
            } else {
                self.emit_right_scatter_to_output(scatter, right_width, ctx.batch_size)?;
            }
        } else {
            let mut scatter: Vec<Vec<Vec<Binding>>> =
                vec![Vec::new(); self.batched_accumulator.len()];
            {
                let mut on_match = |m: SubjectMatch<'_>| -> Result<()> {
                    let (accum_indices, obj) = (m.accum, m.object);
                    for &accum_idx in accum_indices {
                        let (batch_idx, row_idx, _) = &self.batched_accumulator[accum_idx];
                        let left_batch = &self.stored_left_batches[*batch_idx];
                        let mut right_bindings = Vec::with_capacity(self.right_new_vars.len());
                        for _ in &self.right_new_vars {
                            right_bindings.push(obj.clone());
                        }
                        if !self.apply_right_scan_inline_ops(ctx, &mut right_bindings)? {
                            continue;
                        }

                        let mut combined = Vec::with_capacity(self.combined_schema.len());
                        for col in 0..self.left_schema.len() {
                            combined.push(left_batch.get_by_col(*row_idx, col).clone());
                        }
                        combined.extend(right_bindings);

                        if !apply_inline(
                            &self.inline_ops,
                            &self.combined_schema,
                            &mut combined,
                            Some(ctx),
                        )? {
                            continue;
                        }

                        scatter[accum_idx].push(combined);
                    }
                    Ok(())
                };
                self.probe_subjects(
                    ctx,
                    &store,
                    p_id,
                    &unique_s_ids,
                    &s_id_to_accum,
                    &dict_overlay,
                    &mut source,
                    &mut on_match,
                )?;
            }
            self.emit_scatter_to_output(scatter, ctx.batch_size)?;
        }

        if let SubjectProbeSource::One {
            probe_ops: Some(probe),
            ..
        } = &source
        {
            tracing::debug!(
                dropped_rows = probe.dropped_rows,
                injected_rows = probe.injected_rows,
                "join batched flush merged novelty overlay"
            );
        }

        tracing::debug!(
            total_ms = (overall_start.elapsed().as_secs_f64() * 1000.0) as u64,
            output_rows = self
                .batched_output
                .iter()
                .map(super::binding::Batch::len)
                .sum::<usize>(),
            "join batched binary flush complete"
        );

        Ok(())
    }

    /// Binary-index batched scan for object-bound joins.
    ///
    /// Probes POST for `(p_id=fixed, (o_type, o_key) in accumulator set)` and
    /// leaves the matched subjects pending; [`Self::next_object_probe_step`]
    /// builds the combined rows that bind the right pattern's new subject var.
    async fn flush_batched_object_accumulator_binary(
        &mut self,
        ctx: &ExecutionContext<'_>,
    ) -> Result<()> {
        use fluree_db_binary_index::RunSortOrder;

        if self.batched_accumulator.is_empty() {
            return Ok(());
        }

        let overall_start = Instant::now();
        let store = ctx.binary_store().unwrap().clone();

        // Resolve predicate
        let p_id = match self.resolve_batched_predicate(&store)? {
            Some(id) => id,
            None => {
                self.clear_batched_state();
                return Ok(());
            }
        };

        // Group by object
        let (groups, entry_list) = self.group_accumulator_by_object();
        if groups.is_empty() {
            self.clear_batched_state();
            return Ok(());
        }

        let list_count: usize = groups.iter().map(|group| group.keys.len()).sum();
        let mut subjects: Vec<Vec<u64>> = vec![Vec::new(); list_count];
        let mut streamed = LazyFlags::default();
        let mut discarded = 0u64;
        let mut leaflets_read = 0usize;

        if let Some(union) = self.union_plans() {
            // Over a union each member's walk keeps its matches' list
            // positions, and one match per fact of the union is kept
            // (`Self::object_matches_union`). The members share one store
            // and its dictionary novelty, so a ref or string object's key is
            // one key in every member. A left row on any other object goes to
            // the per-row scan, which reads the union.
            let ref_type = fluree_db_core::o_type::OType::IRI_REF.as_u16();
            for group in &groups {
                if group.o_type != ref_type && !object_probe_covers(group.o_type) {
                    for &list in &group.lists {
                        streamed.set(list as usize, list_count);
                    }
                    continue;
                }
                for m in self.object_matches_union(
                    ctx,
                    &store,
                    p_id,
                    group.o_type,
                    &group.keys,
                    &union.plans,
                )? {
                    let Binding::EncodedSid { s_id, .. } = m.object else {
                        return Err(QueryError::Internal(
                            "a union object probe matched a subject that is not an encoded ref"
                                .into(),
                        ));
                    };
                    subjects[group.lists[m.key as usize] as usize].push(s_id);
                }
            }
        } else {
            let merging = matches!(self.batched_overlay_mode, ProbeLanePlan::Merge(_));
            let Some(branch) =
                branch_or_none(&store, ctx.binary_g_id, RunSortOrder::Post, merging)?
            else {
                self.clear_batched_state();
                return Ok(());
            };
            let branch = Arc::clone(branch);

            let overlay_ops = match &self.batched_overlay_mode {
                ProbeLanePlan::Merge(ops) => Some(ops),
                _ => None,
            };

            // One walk per object type: POST keeps each type's rows in one run.
            // Base and injected matches land in the same lists. A type's walk
            // reconciles against that type's ops alone, with one reconciler per
            // flush (see `flush_batched_accumulator_binary`).
            let mut merged: Option<(u64, u64)> = None;
            for group in &groups {
                let mut probe_ops =
                    overlay_ops.and_then(|ops| ObjectProbeOps::for_type(ops, group.o_type));
                let cap = object_probe_match_cap(group.o_type);
                leaflets_read += for_each_object_probe_match(
                    ctx,
                    &store,
                    &branch,
                    (p_id, group.o_type),
                    &group.keys,
                    probe_ops.as_mut(),
                    |obj_idx, s_ids| {
                        let list = group.lists[obj_idx] as usize;
                        debug_assert!(!streamed.get(list), "match for a closed object");
                        let held = &mut subjects[list];
                        if s_ids.len() > cap - held.len() {
                            discarded += cap as u64 + 1;
                            *held = Vec::new();
                            streamed.set(list, list_count);
                            return Ok(std::ops::ControlFlow::Break(()));
                        }
                        held.extend_from_slice(s_ids);
                        Ok(std::ops::ControlFlow::Continue(()))
                    },
                )?;
                if let Some(probe) = &probe_ops {
                    let (dropped, injected) = merged.get_or_insert((0, 0));
                    *dropped += probe.dropped_rows;
                    *injected += probe.injected_rows;
                }
            }
            if let Some((dropped_rows, injected_rows)) = merged {
                tracing::debug!(
                    dropped_rows,
                    injected_rows,
                    "join batched object flush merged novelty overlay"
                );
            }
        }

        let matched_rows: u64 = entry_list
            .iter()
            .map(|&list| subjects[list as usize].len() as u64)
            .sum();
        // This lane reads its own leaflets rather than going through
        // `scan_matches`, so the matches it read are charged here, whether or
        // not a `LIMIT` lets them all be built into rows. Those read for an
        // object before it was handed to the per-row scan are charged too.
        charge_probe_rows(ctx, (matched_rows + discarded) as usize)?;
        let matches = if ctx.eager_materialization {
            let dicts = make_dict_overlay(ctx, &store);
            let decode =
                |s_id: &u64| probe_subject_sid(&store, dicts.as_ref(), *s_id).map(Binding::sid);
            ObjectMatches::Decoded(
                subjects
                    .iter()
                    .map(|ids| ids.iter().map(decode).collect())
                    .collect::<Result<_>>()?,
            )
        } else {
            ObjectMatches::Encoded(subjects)
        };
        let streamed_objects = streamed.count();
        tracing::debug!(
            total_ms = (overall_start.elapsed().as_secs_f64() * 1000.0) as u64,
            matched_rows,
            streamed_objects,
            leaflets_read,
            "join batched object flush complete"
        );

        if matched_rows == 0 && streamed_objects == 0 {
            self.clear_batched_state();
        } else {
            self.pending_object_emit = Some(PendingObjectEmit {
                matches,
                streamed,
                entry_list,
                next_entry: 0,
                next_match: 0,
            });
        }
        Ok(())
    }

    /// The object probe over every member of a union, one match per fact of
    /// the union ([`union_keep`]): a match is `(subject, probed object, list
    /// position)`, keyed by the probed object's index in `objs`.
    fn object_matches_union(
        &self,
        ctx: &ExecutionContext<'_>,
        store: &Arc<BinaryIndexStore>,
        p_id: u32,
        o_type: u16,
        objs: &[u64],
        plans: &[ProbeLanePlan],
    ) -> Result<Vec<UnionMatch>> {
        use fluree_db_binary_index::RunSortOrder;
        let ActiveGraphs::Many(graphs) = ctx.active_graphs() else {
            return Err(QueryError::Internal(
                "a union probe ran without the union's graphs".into(),
            ));
        };
        let mut matches: Vec<UnionMatch> = Vec::new();
        for (member, (graph, plan)) in graphs.iter().zip(plans).enumerate() {
            let member_ctx = ctx.with_graph_ref(graph);
            let merging = matches!(plan, ProbeLanePlan::Merge(_));
            let Some(branch) =
                branch_or_none(store, member_ctx.binary_g_id, RunSortOrder::Opst, merging)?
            else {
                continue;
            };
            let mut probe_ops = match plan {
                ProbeLanePlan::Merge(ops) => ObjectProbeOps::for_type(ops, o_type),
                _ => None,
            };
            // Charged as the one-graph lane charges: per match, by the flush.
            for_each_object_probe_match_by_fact(
                &member_ctx,
                store,
                branch,
                p_id,
                o_type,
                objs,
                probe_ops.as_mut(),
                true,
                |obj_idx, s_id, o_i| {
                    matches.push(UnionMatch::new(
                        obj_idx as u64,
                        member,
                        &Binding::encoded_sid(s_id),
                        o_i,
                    ));
                    Ok(())
                },
            )?;
        }
        let (dicts, gv) = EqualityNorm::parts(&self.norm);
        let keep = union_keep(&matches, 2, |set, m| {
            Ok(set.insert(
                [&m.object, &Binding::encoded_sid(objs[m.key as usize])],
                Some(FactRef {
                    object: None,
                    list_index: m.list_index(),
                }),
                dicts,
                gv,
            )?)
        })?;
        Ok(matches
            .into_iter()
            .zip(keep)
            .filter_map(|(m, keep)| keep.then_some(m))
            .collect())
    }

    /// The existence probe over every member of a union, one match per fact
    /// of the union ([`union_keep`]): a match is `(subject, the term the
    /// constant object matched, list position)`.
    fn exists_matches_union(
        &self,
        ctx: &ExecutionContext<'_>,
        store: &Arc<BinaryIndexStore>,
        pred: &Sid,
        unique_s_ids: &[u64],
        plans: &[ProbeLanePlan],
    ) -> Result<Vec<BatchedSubjectProbeMatch>> {
        let ActiveGraphs::Many(graphs) = ctx.active_graphs() else {
            return Err(QueryError::Internal(
                "a union probe ran without the union's graphs".into(),
            ));
        };
        let mut matches: Vec<UnionMatch> = Vec::new();
        for (member, (graph, plan)) in graphs.iter().zip(plans).enumerate() {
            let member_ctx = ctx.with_graph_ref(graph);
            let mut probe_ops = match plan {
                ProbeLanePlan::Merge(ops) => ProbeOps::new(ops.clone()),
                _ => None,
            };
            let dict_overlay = make_dict_overlay(&member_ctx, store);
            let found = batched_subject_probe_binary(
                &member_ctx,
                store,
                &SubjectProbeParams {
                    pred_sid: pred,
                    subject_ids: unique_s_ids,
                    object_bounds: None,
                    bound_object: Some(&self.right_pattern.o),
                    emit_object: true,
                    dict_overlay: dict_overlay.as_ref(),
                },
                probe_ops.as_mut(),
            )?;
            for m in found {
                let object = m.object.as_ref().ok_or_else(|| {
                    QueryError::Internal("an object-emitting probe returned no object".into())
                })?;
                matches.push(UnionMatch::new(m.subject_id, member, object, m.o_i));
            }
        }
        let (dicts, gv) = EqualityNorm::parts(&self.norm);
        let keep = union_keep(&matches, 1, |set, m| {
            Ok(set.insert(
                [&Binding::encoded_sid(m.key)],
                Some(FactRef {
                    object: Some(&m.object),
                    list_index: m.list_index(),
                }),
                dicts,
                gv,
            )?)
        })?;
        Ok(matches
            .into_iter()
            .zip(keep)
            .filter_map(|(m, keep)| {
                keep.then_some(BatchedSubjectProbeMatch {
                    subject_id: m.key,
                    object: None,
                    o_i: m.o_i,
                })
            })
            .collect())
    }

    /// The next output of a bound-object flush, from its pending matches in
    /// left-row order: a batch built through the same inline-op stages for
    /// base and injected matches, or the left row whose object the per-row
    /// scan reads. The flush's state is cleared once the matches are spent.
    fn next_object_probe_step(&mut self, ctx: &ExecutionContext<'_>) -> Result<ObjectProbeStep> {
        let Some(mut pending) = self.pending_object_emit.take() else {
            return Ok(ObjectProbeStep::Idle);
        };
        let batch_size = ctx.batch_size.max(1);
        let num_cols = self.combined_schema.len();
        let left_len = self.left_schema.len();
        let right_width = self.right_new_vars.len();
        // With no inline op to run, a left row's matches fill the columns
        // directly.
        let plain = self.inline_ops.is_empty() && self.right_scan_inline_ops.is_empty();
        let mut columns: Vec<Vec<Binding>> = (0..num_cols)
            .map(|_| Vec::with_capacity(batch_size))
            .collect();
        let mut rows = 0usize;
        let mut row: Vec<Binding> = Vec::new();
        let mut right: Vec<Binding> = Vec::new();
        let mut per_row = None;
        let mut evaluated = 0usize;

        while rows < batch_size && pending.next_entry < pending.entry_list.len() {
            let list = pending.entry_list[pending.next_entry] as usize;
            if pending.streamed.get(list) {
                // Rows built so far go out first, to keep left-row order.
                if rows == 0 {
                    let (batch_idx, row_idx, _) = self.batched_accumulator[pending.next_entry];
                    pending.next_entry += 1;
                    per_row = Some((batch_idx, row_idx));
                }
                break;
            }
            let remaining = pending.matches.len(list) - pending.next_match;
            if remaining == 0 {
                pending.next_entry += 1;
                pending.next_match = 0;
                continue;
            }
            let (batch_idx, row_idx, _) = self.batched_accumulator[pending.next_entry];
            let left_batch = self.stored_left_batches.get(batch_idx).ok_or_else(|| {
                QueryError::Internal("batched object join: left batch missing".into())
            })?;

            if plain {
                let take = remaining.min(batch_size - rows);
                let from = pending.next_match;
                for (col, out) in columns.iter_mut().enumerate() {
                    if col < left_len {
                        let binding = left_batch.get_by_col(row_idx, col);
                        out.extend(std::iter::repeat_n(binding, take).cloned());
                    } else {
                        pending.matches.extend_into(list, from..from + take, out);
                    }
                }
                pending.next_match += take;
                rows += take;
                continue;
            }

            evaluated += 1;
            if evaluated.is_multiple_of(OBJECT_PROBE_CANCEL_STRIDE) {
                ctx.check_cancelled()?;
            }
            let subject = pending.matches.binding(list, pending.next_match);
            pending.next_match += 1;
            right.clear();
            right.extend(std::iter::repeat_n(subject, right_width));
            if !self.apply_right_scan_inline_ops(ctx, &mut right)? {
                continue;
            }
            row.clear();
            row.extend((0..left_len).map(|col| left_batch.get_by_col(row_idx, col).clone()));
            row.append(&mut right);
            if !apply_inline(&self.inline_ops, &self.combined_schema, &mut row, Some(ctx))? {
                continue;
            }
            for (out, value) in columns.iter_mut().zip(row.drain(..)) {
                out.push(value);
            }
            rows += 1;
        }

        if let Some((batch_idx, left_row)) = per_row {
            // Kept even past the last entry: the scan reads its stored left
            // batch, which the next step releases.
            self.pending_object_emit = Some(pending);
            return Ok(ObjectProbeStep::PerRow(batch_idx, left_row));
        }
        if pending.next_entry < pending.entry_list.len() {
            self.pending_object_emit = Some(pending);
        } else {
            self.clear_batched_state();
        }
        if rows == 0 {
            return Ok(ObjectProbeStep::Idle);
        }

        tracing::debug!(rows, "join batched object rows built");
        let batch = if num_cols == 0 {
            Batch::empty_schema_with_len(rows)
        } else {
            Batch::new(self.combined_schema.clone(), columns)?
        };
        Ok(ObjectProbeStep::Rows(batch))
    }

    /// Binary-index batched existence scan for subject-bound joins with fixed objects.
    ///
    /// Probes PSOT once for the batch of bound subjects and scatters a copy of the
    /// left row for each matching existence hit.
    async fn flush_batched_exists_accumulator_binary(
        &mut self,
        ctx: &ExecutionContext<'_>,
    ) -> Result<()> {
        if self.batched_accumulator.is_empty() {
            return Ok(());
        }

        let overall_start = Instant::now();
        let store = ctx.binary_store().unwrap().clone();
        let (s_id_to_accum, unique_s_ids) = self.group_accumulator_by_subject();
        if unique_s_ids.is_empty() {
            self.clear_batched_state();
            return Ok(());
        }

        let pred = self
            .batched_predicate
            .as_ref()
            .expect("batched predicate set");
        let probe_matches = if let Some(union) = self.union_plans() {
            self.exists_matches_union(ctx, &store, pred, &unique_s_ids, &union.plans)?
        } else {
            // One reconciler per flush (see `flush_batched_accumulator_binary`).
            let mut probe_ops = match &self.batched_overlay_mode {
                ProbeLanePlan::Merge(ops) => ProbeOps::new(ops.clone()),
                _ => None,
            };
            // Needed to decode novelty-minted object values for the
            // bound-object filter on injected asserts.
            let dict_overlay = make_dict_overlay(ctx, &store);
            let probe_matches = batched_subject_probe_binary(
                ctx,
                &store,
                &SubjectProbeParams {
                    pred_sid: pred,
                    subject_ids: &unique_s_ids,
                    object_bounds: None,
                    bound_object: Some(&self.right_pattern.o),
                    emit_object: false,
                    dict_overlay: dict_overlay.as_ref(),
                },
                probe_ops.as_mut(),
            )?;
            if let Some(probe) = &probe_ops {
                tracing::debug!(
                    dropped_rows = probe.dropped_rows,
                    injected_rows = probe.injected_rows,
                    "join batched existence flush merged novelty overlay"
                );
            }
            probe_matches
        };

        let accum_len = self.batched_accumulator.len();
        let mut scatter: Vec<Vec<Vec<Binding>>> = vec![Vec::new(); accum_len];
        let mut matched_rows: u64 = 0;

        for probe_match in probe_matches {
            if let Some(accum_indices) = s_id_to_accum.get(&probe_match.subject_id) {
                for &accum_idx in accum_indices {
                    let (batch_idx, row_idx, _) = self.batched_accumulator[accum_idx];
                    let left_batch = self.stored_left_batches.get(batch_idx).ok_or_else(|| {
                        QueryError::Internal("batched existence join: left batch missing".into())
                    })?;
                    let mut combined = Vec::with_capacity(self.combined_schema.len());
                    for col in 0..self.left_schema.len() {
                        combined.push(left_batch.get_by_col(row_idx, col).clone());
                    }
                    if !apply_inline(
                        &self.inline_ops,
                        &self.combined_schema,
                        &mut combined,
                        Some(ctx),
                    )? {
                        continue;
                    }
                    scatter[accum_idx].push(combined);
                    matched_rows += 1;
                }
            }
        }

        self.emit_scatter_to_output(scatter, ctx.batch_size)?;
        let total_ms = (overall_start.elapsed().as_secs_f64() * 1000.0) as u64;
        if accum_len >= BATCHED_EXISTS_DEBUG_MIN_ACCUM || total_ms >= BATCHED_EXISTS_DEBUG_MIN_MS {
            tracing::debug!(
                total_ms,
                accum_len,
                matched_rows,
                "join batched existence flush complete"
            );
        } else {
            tracing::trace!(
                total_ms,
                accum_len,
                matched_rows,
                "join batched existence flush complete"
            );
        }
        Ok(())
    }

    /// Batched subject–object pair join: count each accumulated row's
    /// `(subject, object)` pair in PSOT and emit the row once per live
    /// matching flake, as the per-row scan would (list positions repeat a
    /// pair; duplicate left rows each emit).
    async fn flush_batched_pair_accumulator_binary(
        &mut self,
        ctx: &ExecutionContext<'_>,
    ) -> Result<()> {
        if self.batched_accumulator.is_empty() {
            return Ok(());
        }
        debug_assert_eq!(
            self.batched_accumulator.len(),
            self.batched_pair_objects.len()
        );
        let store = ctx.binary_store().unwrap().clone();
        let entry_pairs: Vec<(u64, u64)> = self
            .batched_accumulator
            .iter()
            .zip(&self.batched_pair_objects)
            .map(|(&(_, _, (_, s_id)), &o_id)| (s_id, o_id))
            .collect();
        let mut pairs = entry_pairs.clone();
        pairs.sort_unstable();
        pairs.dedup();

        let mut probe_ops = match &self.batched_overlay_mode {
            ProbeLanePlan::Merge(ops) => ProbeOps::new(ops.clone()),
            _ => None,
        };
        let PairProbe {
            counts,
            leaves_opened,
            leaflets_loaded,
        } = batched_pair_probe_binary(
            ctx,
            &store,
            self.batched_predicate
                .as_ref()
                .expect("batched predicate set"),
            &pairs,
            probe_ops.as_mut(),
        )?;

        let mut scatter: Vec<Vec<Vec<Binding>>> = vec![Vec::new(); entry_pairs.len()];
        let mut matched_rows: u64 = 0;
        for (accum_idx, pair) in entry_pairs.iter().enumerate() {
            let at = pairs
                .binary_search(pair)
                .expect("pair of an accumulated row");
            if counts[at] == 0 {
                continue;
            }
            let (batch_idx, row_idx, _) = self.batched_accumulator[accum_idx];
            let left_batch = self.stored_left_batches.get(batch_idx).ok_or_else(|| {
                QueryError::Internal("batched pair join: left batch missing".into())
            })?;
            for _ in 0..counts[at] {
                let mut combined = Vec::with_capacity(self.combined_schema.len());
                for col in 0..self.left_schema.len() {
                    combined.push(left_batch.get_by_col(row_idx, col).clone());
                }
                if !apply_inline(
                    &self.inline_ops,
                    &self.combined_schema,
                    &mut combined,
                    Some(ctx),
                )? {
                    continue;
                }
                scatter[accum_idx].push(combined);
                matched_rows += 1;
            }
        }
        if let Some(probe) = &probe_ops {
            tracing::debug!(
                dropped_rows = probe.dropped_rows,
                injected_rows = probe.injected_rows,
                "join batched pair flush merged novelty overlay"
            );
        }
        tracing::debug!(
            accum_len = entry_pairs.len(),
            pairs = pairs.len(),
            leaves_opened,
            leaflets_loaded,
            matched_rows,
            "join batched pair flush complete"
        );
        self.emit_scatter_to_output(scatter, ctx.batch_size)
    }
}

fn term_matches_probe_value(
    store: &BinaryIndexStore,
    term: &Term,
    decoded: &fluree_db_core::FlakeValue,
) -> bool {
    match term {
        Term::Var(_) => true,
        Term::Sid(sid) => matches!(decoded, fluree_db_core::FlakeValue::Ref(found) if found == sid),
        Term::Iri(iri) => {
            let sid = store.encode_iri(iri);
            matches!(decoded, fluree_db_core::FlakeValue::Ref(found) if *found == sid)
        }
        Term::Value(value) => decoded == value,
    }
}

/// The raw subject id a batched lane keys a left binding on. Decoded
/// bindings read the dictionaries (through `memo` when given); a subject
/// minted after the last index resolves to its novelty id, the id space the
/// overlay ops are translated into.
fn resolve_left_key(
    ctx: &ExecutionContext<'_>,
    memo: Option<&mut FxHashMap<Sid, Option<u64>>>,
    binding: &Binding,
) -> Option<u64> {
    let recoded;
    let sid = match binding {
        Binding::EncodedSid { s_id, .. } => return Some(*s_id),
        Binding::Sid { sid, .. } => sid,
        // Coded in the ledger it came from: in another ledger's store, by its
        // IRI.
        Binding::IriMatch {
            iri,
            primary_sid,
            ledger_alias,
        } => {
            if ledger_alias.as_ref() == ctx.active_snapshot.ledger_id.as_str() {
                primary_sid
            } else {
                recoded = ctx.active_snapshot.encode_iri(iri)?;
                &recoded
            }
        }
        _ => return None,
    };
    let lookup = || {
        TermDicts::of(ctx)?
            .subject_id(sid.namespace_code, &sid.name)
            .ok()
            .flatten()
    };
    let Some(memo) = memo else {
        return lookup();
    };
    if let Some(&hit) = memo.get(sid) {
        return hit;
    }
    let s_id = lookup();
    if memo.len() >= BATCHED_KEY_MEMO_CAP {
        memo.clear();
    }
    memo.insert(sid.clone(), s_id);
    s_id
}

/// Placeholder for a key accumulated before its lane is planned.
const UNRESOLVED_LANE_KEY: LaneKey = (0, 0);

/// Whether resolving `binding`'s lane key reads a reverse dictionary.
fn key_reads_dictionary(binding: &Binding, object_lane: bool) -> bool {
    match binding {
        Binding::Sid { .. } | Binding::IriMatch { .. } => true,
        Binding::Lit { .. } => object_lane && crate::binding::is_string_dict_term(binding),
        _ => false,
    }
}

/// The key a batched lane probes for a left binding, or `None` for a row the
/// per-row scan must answer.
///
/// A ref keys its subject id. The bound-object lane also keys a string term —
/// `"abc"`, `"abc"@en`, `"abc"^^ex:custom` — on the exact `(o_type, o_key)` the
/// per-row scan seeks for it, so the two read the same rows, and a triple-term
/// handle on its handle, as overlay ops key it. Every other literal matches
/// across datatypes there (`1` joins `1.0`) and has no single key.
fn resolve_lane_key(
    ctx: &ExecutionContext<'_>,
    memo: Option<&mut FxHashMap<Sid, Option<u64>>>,
    binding: &Binding,
    object_lane: bool,
) -> Option<LaneKey> {
    use fluree_db_core::o_type::OType;
    match binding {
        // Per row the scan would decode the term only to re-derive its handle.
        Binding::EncodedLit { o_kind, o_key, .. }
            if object_lane && *o_kind == ObjKind::TRIPLE_TERM.as_u8() =>
        {
            Some((OType::TRIPLE_TERM.as_u16(), *o_key))
        }
        Binding::EncodedLit {
            o_kind,
            o_key,
            dt_id,
            lang_id,
            ..
        } if object_lane => {
            if *o_kind != fluree_db_core::value_id::ObjKind::LEX_ID.as_u8() {
                return None;
            }
            // The three datatypes an encoded string can carry
            // (`late_materialized_object_binding`).
            let dt = DatatypeDictId::from_u16(*dt_id);
            let o_type = if dt == DatatypeDictId::STRING {
                OType::XSD_STRING
            } else if dt == DatatypeDictId::LANG_STRING {
                OType::lang_string(*lang_id)
            } else if dt == DatatypeDictId::FULL_TEXT {
                OType::FULLTEXT
            } else {
                return None;
            };
            Some((o_type.as_u16(), *o_key))
        }
        Binding::Lit { val, dtc, .. } if object_lane => {
            if !crate::binding::is_string_dict_term(binding) {
                return None;
            }
            // The per-row scan's own encoding, and the one overlay ops are
            // translated with. A term it cannot encode stays per-row.
            let store = ctx.binary_store().map(Arc::as_ref)?;
            crate::binary_scan::value_to_otype_okey(
                val,
                dtc.datatype(),
                dtc.lang_tag(),
                store,
                ctx.dict_novelty(),
                None,
            )
            .ok()
            .map(|(o_type, o_key)| (o_type.as_u16(), o_key))
            .filter(|&(o_type, _)| object_probe_covers(o_type))
        }
        _ => resolve_left_key(ctx, memo, binding).map(|s_id| (OType::IRI_REF.as_u16(), s_id)),
    }
}

/// Object binding for a row of the subject-probe lane. Refs stay raw
/// subject ids except under eager materialization.
#[allow(clippy::too_many_arguments)]
fn subject_lane_object_binding(
    ctx: &ExecutionContext<'_>,
    store: &BinaryIndexStore,
    dict_overlay: Option<&crate::dict_overlay::DictOverlay>,
    p_id: u32,
    o_type: u16,
    o_key: u64,
    o_i: u64,
    t: i64,
) -> Result<Binding> {
    use fluree_db_core::o_type::OType;
    let is_ref = o_type == OType::IRI_REF.as_u16() || o_type == OType::BLANK_NODE.as_u16();
    if is_ref && !ctx.eager_materialization {
        return Ok(Binding::encoded_sid(o_key));
    }
    build_probe_object_binding(ctx, store, dict_overlay, p_id, o_type, o_key, o_i, t)
}

/// The `Sid` the per-row scan decodes for `s_id`: through the overlay's
/// novelty-aware graph view when there is one, else the store's parts.
fn probe_subject_sid(
    store: &BinaryIndexStore,
    dict_overlay: Option<&crate::dict_overlay::DictOverlay>,
    s_id: u64,
) -> Result<Sid> {
    let sid = match dict_overlay {
        Some(ov) => ov.resolve_subject_sid(s_id),
        None => store
            .resolve_subject_parts(s_id)
            .and_then(|(ns_code, suffix)| store.subject_sid_of_parts(ns_code, suffix)),
    };
    sid.map_err(|e| QueryError::from_io("resolve_subject_sid", e))
}

/// Object binding for a row matched on a batched lane: the scan's
/// late-materialized form when it has one, so every lane keys a literal
/// alike, else the decoded value (novelty ids resolve through `dict_overlay`).
/// Eager callers always get the decoded form.
#[allow(clippy::too_many_arguments)]
fn build_probe_object_binding(
    ctx: &ExecutionContext<'_>,
    store: &BinaryIndexStore,
    dict_overlay: Option<&crate::dict_overlay::DictOverlay>,
    p_id: u32,
    o_type_val: u16,
    o_key_val: u64,
    o_i: u64,
    t: i64,
) -> Result<Binding> {
    if let Some(binding) =
        late_materialized_object_binding(o_type_val, o_key_val, p_id, t, o_i, None, ctx.binary_g_id)
    {
        // Eager callers get what the per-row scan emits: a datalog rule head
        // rejects an encoded binding.
        match binding {
            Binding::EncodedSid { .. } if ctx.eager_materialization => {
                return Ok(Binding::Sid {
                    sid: probe_subject_sid(store, dict_overlay, o_key_val)?,
                    t: Some(t),
                    op: None,
                    home: None,
                });
            }
            Binding::EncodedLit { .. } if ctx.eager_materialization => {}
            other => return Ok(other),
        }
    }

    let val = decode_overlay_object(ctx, store, dict_overlay, p_id, o_type_val, o_key_val)?;
    Ok(materialized_object_binding(
        store,
        o_type_val,
        p_id,
        val,
        Some(t),
        None,
    ))
}

/// Decode an object value from its `(o_type, o_key)`. Subject and string ids
/// resolve through `dict_overlay` when there is one, so ids minted in novelty
/// decode too (the overlay falls back to the base dictionaries); everything
/// else decodes from the store.
fn decode_overlay_object(
    ctx: &ExecutionContext<'_>,
    store: &BinaryIndexStore,
    dict_overlay: Option<&crate::dict_overlay::DictOverlay>,
    p_id: u32,
    o_type: u16,
    o_key: u64,
) -> Result<fluree_db_core::FlakeValue> {
    use fluree_db_core::o_type::{DecodeKind, OType};
    use fluree_db_core::FlakeValue;
    let decode_err = |what: &str, e: &dyn std::fmt::Display| {
        QueryError::Internal(format!("{what} (object decode): {e}"))
    };
    Ok(
        match (OType::from_u16(o_type).decode_kind(), dict_overlay) {
            (DecodeKind::IriRef, Some(ov)) => {
                let iri = ov
                    .resolve_subject_iri(o_key)
                    .map_err(|e| decode_err("resolve_subject_iri", &e))?;
                FlakeValue::Ref(store.encode_iri(&iri))
            }
            (DecodeKind::StringDict, Some(ov)) => FlakeValue::String(
                ov.resolve_string_value(o_key as u32)
                    .map_err(|e| decode_err("resolve_string_value", &e))?,
            ),
            (DecodeKind::JsonArena, Some(ov)) => FlakeValue::Json(
                ov.resolve_string_value(o_key as u32)
                    .map_err(|e| decode_err("resolve_string_value", &e))?,
            ),
            // A generic duration's key is the string id of its canonical
            // lexical form, which novelty may hold; parsed as the store's
            // decoder parses it.
            (DecodeKind::Duration, Some(ov)) => {
                let lexical = ov
                    .resolve_string_value(o_key as u32)
                    .map_err(|e| decode_err("resolve_string_value", &e))?;
                match fluree_db_core::temporal::Duration::parse(&lexical) {
                    Ok(d) => FlakeValue::Duration(Box::new(d)),
                    Err(_) => FlakeValue::String(lexical),
                }
            }
            (DecodeKind::TripleTermDict, _)
                if fluree_db_core::triple_term::novelty_term_index(o_key).is_some() =>
            {
                let term = fluree_db_core::triple_term::novelty_term_index(o_key)
                    .zip(ctx.dict_novelty())
                    .and_then(|(index, dn)| dn.terms.resolve(index))
                    .ok_or_else(|| {
                        decode_err("novelty term", &format!("no term for handle {o_key:#x}"))
                    })?;
                FlakeValue::TripleTerm(Box::new(term.clone()))
            }
            _ => store
                .decode_value_v3(o_type, o_key, p_id, ctx.binary_g_id)
                .map_err(|e| decode_err("decode_value_v3", &e))?,
        },
    )
}

/// The `o_key` interval a POST key range `[first, last]` leaves to the rows of
/// `want = (p_id, o_type)`, or `None` when the range holds none.
pub(crate) fn post_o_key_bounds(
    first: &fluree_db_binary_index::format::run_record_v2::RunRecordV2,
    last: &fluree_db_binary_index::format::run_record_v2::RunRecordV2,
    want: (u32, u16),
) -> Option<(u64, u64)> {
    use std::cmp::Ordering;
    let lo = match (first.p_id, first.o_type).cmp(&want) {
        Ordering::Less => 0,
        Ordering::Equal => first.o_key,
        Ordering::Greater => return None,
    };
    let hi = match (last.p_id, last.o_type).cmp(&want) {
        Ordering::Less => return None,
        Ordering::Equal => last.o_key,
        Ordering::Greater => u64::MAX,
    };
    Some((lo, hi))
}

/// The part of sorted `objs[within]` that falls inside `[lo, hi]`.
fn objs_within(
    objs: &[u64],
    within: std::ops::Range<usize>,
    (lo, hi): (u64, u64),
) -> std::ops::Range<usize> {
    let start = within.start + objs[within.clone()].partition_point(|&o| o < lo);
    start..start + objs[start..within.end].partition_point(|&o| o <= hi)
}

/// The rows of a POST-ordered `batch` holding `want = (p_id, o_type)`: one
/// run, because POST sorts by those two columns first.
fn post_rows_of(
    batch: &fluree_db_binary_index::ColumnBatch,
    want: (u32, u16),
) -> std::ops::Range<usize> {
    let key = |row: usize| (batch.p_id.get_or(row, 0), batch.o_type.get_or(row, 0));
    if batch.row_count == 0 {
        return 0..0;
    }
    if batch.p_id.is_const() && batch.o_type.is_const() {
        return if key(0) == want {
            0..batch.row_count
        } else {
            0..0
        };
    }
    let partition = |from: usize, pred: &dyn Fn(usize) -> bool| {
        let (mut lo, mut hi) = (from, batch.row_count);
        while lo < hi {
            let mid = usize::midpoint(lo, hi);
            if pred(mid) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    };
    let start = partition(0, &|row| key(row) < want);
    start..partition(start, &|row| key(row) == want)
}

/// Walk the POST rows of `want = (p_id, o_type)` whose object key is one of
/// `objs` (sorted, deduplicated), calling `visit(obj_idx, s_ids)` — `obj_idx`
/// indexes `objs` — with the subjects of its live rows, a leaflet's worth at a
/// time (an object can have millions, too many for a call each): base rows the
/// overlay does not retract, then the novelty-only asserts when `probe_ops`
/// (of that type) merges any.
/// A visitor that breaks is given no more of that object's matches, and a
/// leaf or leaflet holding only such objects is not read. Returns the leaflets
/// read.
///
/// POST keeps a predicate's rows together in `(o_type, o_key)` order, so an
/// object's run there is its matches and nothing else. Each leaf holding any of
/// the objects is read at most once and the `o_key` column is binary-searched
/// per object, so the work tracks the matches — not the leaflet, the predicate,
/// or the edges the object has under other predicates (which an object-major
/// OPST walk steps over row by row). Shared by the nested-loop join's
/// bound-object lane and OPTIONAL's.
pub(crate) fn for_each_object_probe_match(
    ctx: &ExecutionContext<'_>,
    store: &BinaryIndexStore,
    branch: &fluree_db_binary_index::BranchManifest,
    want: (u32, u16),
    objs: &[u64],
    mut probe_ops: Option<&mut ObjectProbeOps>,
    mut visit: impl FnMut(usize, &[u64]) -> Result<std::ops::ControlFlow<()>>,
) -> Result<usize> {
    use fluree_db_binary_index::format::run_record_v2::{
        cmp_v2_for_order, read_ordered_key_v2, RunRecordV2,
    };
    use fluree_db_binary_index::read::column_types::{ColumnData, ColumnProjection, ColumnSet};
    use fluree_db_binary_index::RunSortOrder;
    use std::ops::ControlFlow;

    // The walk reads POST keys; a branch of another order would hand it
    // wrong rows with no error.
    debug_assert!(
        store
            .dedicated_branch(ctx.binary_g_id, RunSortOrder::Post)
            .is_some_and(|post| std::ptr::eq(&**post, branch)),
        "bound-object probe walk handed a branch that is not the graph's POST branch"
    );
    let (Some(&first_obj), Some(&last_obj)) = (objs.first(), objs.last()) else {
        return Ok(0);
    };
    // Objects whose visitor broke.
    let mut closed = LazyFlags::default();
    let mut leaflets_read = 0usize;
    // A run's subjects, when they cannot be handed over as stored.
    let mut live: Vec<u64> = Vec::new();
    let (p_id, o_type) = want;
    let cmp = cmp_v2_for_order(RunSortOrder::Post);
    let key = |o_key: u64, o_i: u64, s_id: u64| RunRecordV2 {
        s_id: SubjectId(s_id),
        o_key,
        p_id,
        t: 0,
        o_i,
        o_type,
        g_id: ctx.binary_g_id,
    };
    let leaves = branch.find_leaves_in_range(
        &key(first_obj, 0, 0),
        &key(last_obj, LIST_INDEX_NONE, u64::MAX),
        cmp,
    );

    let need_replay = ctx.to_t < store.max_t();
    let replay_to = need_replay.then_some(ctx.to_t);
    // The join needs only the core identity columns. A historical snapshot
    // also needs `T`, so `replay_leaflet_at_t` can detect base rows that
    // postdate `to_t`. The overlay merge needs `OI`: CORE lacks it, and a fate
    // check reading `o_i` as a default would mis-reconcile retracts on
    // multi-entry (`@list`) refs. The leaflet cache widens an entry that lacks
    // a requested column, so this narrow read and a wider one share one entry.
    let proj = if need_replay {
        ColumnProjection::all()
    } else if probe_ops.is_some() {
        ColumnProjection {
            output: ColumnSet::CORE.union(ColumnSet::single(
                fluree_db_binary_index::format::column_block::ColumnId::OI,
            )),
            internal: ColumnSet::EMPTY,
        }
    } else {
        ColumnProjection {
            output: ColumnSet::CORE,
            internal: ColumnSet::EMPTY,
        }
    };

    let mut leaf_idx = leaves.start;
    while leaf_idx < leaves.end {
        let leaf_entry = &branch.leaves[leaf_idx];
        leaf_idx += 1;
        let Some(leaf_bounds) =
            post_o_key_bounds(&leaf_entry.first_key, &leaf_entry.last_key, want)
        else {
            continue;
        };
        let in_leaf = objs_within(objs, 0..objs.len(), leaf_bounds);
        if in_leaf.is_empty() {
            // No object routes here: jump to the leaf the next one routes to.
            let Some(&next) = objs.get(in_leaf.start) else {
                break;
            };
            let next_key = key(next, 0, 0);
            leaf_idx += branch.leaves[leaf_idx..leaves.end]
                .partition_point(|leaf| cmp(&leaf.last_key, &next_key).is_lt());
            continue;
        }
        if closed.all(in_leaf.clone()) {
            continue;
        }

        ctx.check_cancelled()?;
        let leaf = prepare_leaf_for_scan(store, leaf_entry, need_replay)?;
        for (leaflet_idx, entry) in leaf.dir().entries.iter().enumerate() {
            let needs_history_replay = entry.replays_history(replay_to);
            if entry.row_count == 0 && !needs_history_replay {
                continue;
            }
            if entry.p_const.is_some_and(|p| p != p_id) {
                continue;
            }
            // `o_type_const` describes the leaflet's live rows, so a replay
            // cannot skip by it: a retracted row keeps its own type in the
            // sidecar (a mixed-type predicate whose last row of that type in
            // the leaflet is gone). The leaflet's own keys span the history
            // it keeps (both writers widen them over it, #1624), so they
            // bound a replay as they bound a live read.
            if entry
                .o_type_const_for(needs_history_replay)
                .is_some_and(|ot| ot != o_type)
            {
                continue;
            }
            let first = read_ordered_key_v2(RunSortOrder::Post, &entry.first_key);
            let last = read_ordered_key_v2(RunSortOrder::Post, &entry.last_key);
            let in_leaflet = match post_o_key_bounds(&first, &last, want) {
                Some(bounds) => objs_within(objs, in_leaf.clone(), bounds),
                None => continue,
            };
            if in_leaflet.is_empty() || closed.all(in_leaflet.clone()) {
                continue;
            }

            ctx.check_cancelled()?;
            let batch = leaf.load_leaflet(store, leaflet_idx, &proj, replay_to, &ctx.tracker)?;
            leaflets_read += 1;
            let rows = post_rows_of(&batch, want);
            if rows.is_empty() {
                continue;
            }

            // Breaks when the visitor does. A run with nothing to reconcile
            // goes to the visitor as stored.
            let mut emit =
                |obj_idx: usize, run: std::ops::Range<usize>| -> Result<ControlFlow<()>> {
                    let window = probe_ops
                        .as_ref()
                        .map(|probe| probe.object_window(objs[obj_idx]))
                        .filter(|window| !window.is_empty());
                    let (Some(probe), Some(window)) = (probe_ops.as_mut(), &window) else {
                        if let ColumnData::Block(s_ids) = &batch.s_id {
                            return visit(obj_idx, &s_ids[run]);
                        }
                        live.clear();
                        live.extend(run.map(|row| batch.s_id.get_or(row, 0)));
                        return visit(obj_idx, &live);
                    };
                    live.clear();
                    for row in run {
                        let s_id = batch.s_id.get_or(row, 0);
                        let o_i = batch.o_i.get_or(row, LIST_INDEX_NONE);
                        if probe.base_row_fate(window, s_id, o_i) != RowFate::Drop {
                            live.push(s_id);
                        }
                    }
                    if live.is_empty() {
                        return Ok(ControlFlow::Continue(()));
                    }
                    visit(obj_idx, &live)
                };
            match &batch.o_key {
                // `rows` share `(p_id, o_type)`, so their keys are sorted.
                ColumnData::Block(keys) => {
                    let keys = &keys[rows.clone()];
                    let (mut row, mut obj_idx) = (0usize, in_leaflet.start);
                    while obj_idx < in_leaflet.end {
                        if closed.get(obj_idx) {
                            obj_idx += 1;
                            continue;
                        }
                        let target = objs[obj_idx];
                        row += keys[row..].partition_point(|&k| k < target);
                        let Some(&found) = keys.get(row) else {
                            break;
                        };
                        if found > target {
                            // Skip the objects this leaflet has no rows for.
                            obj_idx +=
                                objs[obj_idx..in_leaflet.end].partition_point(|&o| o < found);
                            continue;
                        }
                        let run_end = row + keys[row..].partition_point(|&k| k == target);
                        if emit(obj_idx, rows.start + row..rows.start + run_end)?.is_break() {
                            closed.set(obj_idx, objs.len());
                        }
                        row = run_end;
                        obj_idx += 1;
                    }
                }
                // One object fills the leaflet.
                ColumnData::Const(o_key) => {
                    if let Ok(found) = objs[in_leaflet.clone()].binary_search(o_key) {
                        let obj_idx = in_leaflet.start + found;
                        if !closed.get(obj_idx) && emit(obj_idx, rows)?.is_break() {
                            closed.set(obj_idx, objs.len());
                        }
                    }
                }
                ColumnData::AbsentDefault => {
                    return Err(QueryError::Internal(
                        "object probe: leaflet decoded without its o_key column".into(),
                    ));
                }
            }
        }
    }

    // Inject novelty-only matches: unconsumed asserts per probed object.
    // Novelty-asserting subjects are visited by id, the same representation
    // overlay-merged cursor rows use.
    if let Some(probe) = probe_ops {
        for (obj_idx, &o_key) in objs.iter().enumerate() {
            if closed.get(obj_idx) {
                continue;
            }
            live.clear();
            probe.drain_asserts_for_object(o_key, |s_id| {
                live.push(s_id);
                Ok(())
            })?;
            if !live.is_empty() {
                // An object's last run: a break leaves nothing to skip.
                let _ = visit(obj_idx, &live)?;
            }
        }
    }
    Ok(leaflets_read)
}

/// A probe's object filter verdicts by stored object, for the objects whose
/// decode reads a dictionary or an arena. A label check over thousands of
/// subjects meets one class thousands of times and decodes it once.
#[derive(Default)]
struct ObjectVerdicts {
    seen: FxHashMap<(u16, u64), bool>,
    hits: usize,
    distinct_objects: bool,
}

impl ObjectVerdicts {
    /// Past this many objects the probe stops remembering new ones.
    const MAX: usize = 1024;

    fn verdict(
        &mut self,
        o_type: u16,
        o_key: u64,
        decide: impl FnOnce() -> Result<bool>,
    ) -> Result<bool> {
        if self.distinct_objects || !OType::from_u16(o_type).is_dict_backed() {
            return decide();
        }
        if let Some(&passes) = self.seen.get(&(o_type, o_key)) {
            self.hits += 1;
            return Ok(passes);
        }
        let passes = decide()?;
        if self.seen.len() < Self::MAX {
            self.seen.insert((o_type, o_key), passes);
        } else if self.hits < Self::MAX {
            // Nearly every row brought a new object: the lookups buy nothing.
            self.distinct_objects = true;
            self.seen = FxHashMap::default();
        }
        Ok(passes)
    }
}

/// One probed row's emitted object: `None` when the row fails the probe's
/// object bound or bound term, `Some(None)` when it matches but the object is
/// not emitted.
#[allow(clippy::too_many_arguments)]
fn subject_probe_row_object(
    ctx: &ExecutionContext<'_>,
    store: &BinaryIndexStore,
    params: &SubjectProbeParams<'_>,
    p_id: u32,
    batch: &fluree_db_binary_index::ColumnBatch,
    row: usize,
    o_type: u16,
    verdicts: &mut ObjectVerdicts,
) -> Result<Option<Option<Binding>>> {
    let o_key = batch.o_key.get(row);
    if params.object_bounds.is_some() || params.bound_object.is_some() {
        let passes = verdicts.verdict(o_type, o_key, || {
            let decoded = store
                .decode_value_v3(o_type, o_key, p_id, ctx.binary_g_id)
                .map_err(|e| {
                    QueryError::Internal(format!(
                        "decode_value_v3 (batched subject probe filter): {e}"
                    ))
                })?;
            Ok(params
                .object_bounds
                .is_none_or(|bounds| bounds.matches_encoded(&decoded, OType::from_u16(o_type)))
                && params
                    .bound_object
                    .is_none_or(|term| term_matches_probe_value(store, term, &decoded)))
        })?;
        if !passes {
            return Ok(None);
        }
    }
    if !params.emit_object {
        return Ok(Some(None));
    }
    Ok(Some(Some(build_probe_object_binding(
        ctx,
        store,
        params.dict_overlay,
        p_id,
        o_type,
        o_key,
        batch.o_i.get_or(row, LIST_INDEX_NONE),
        batch.t.get_or(row, 0) as i64,
    )?)))
}

/// [`batched_subject_probe_binary`] for a pooled graph: the graph's rows are
/// one run of the pooled GSPO, ordered by subject, so each leaflet narrows to
/// the graph and the probed subject span, and the predicate is checked per
/// row. Matches come out ordered by subject, then object, as PSOT's do.
/// Persisted rows only: the lane admits a pooled graph only overlay-free at
/// the index's `t`.
fn pooled_subject_probe(
    ctx: &ExecutionContext<'_>,
    store: &Arc<BinaryIndexStore>,
    params: &SubjectProbeParams<'_>,
    p_id: u32,
) -> Result<Vec<BatchedSubjectProbeMatch>> {
    use fluree_db_binary_index::format::run_record_v2::{
        cmp_v2_g_spot, read_ordered_key_v2, RunRecordV2,
    };
    use fluree_db_binary_index::{ColumnProjection, RunSortOrder};

    let g_id = ctx.binary_g_id;
    let Some(branch) = store.pool_branch(RunSortOrder::Gspo) else {
        return Ok(Vec::new());
    };
    let mut unique_s_ids = params.subject_ids.to_vec();
    unique_s_ids.sort_unstable();
    unique_s_ids.dedup();
    let (Some(&s_min), Some(&s_max)) = (unique_s_ids.first(), unique_s_ids.last()) else {
        return Ok(Vec::new());
    };
    let key = |s_id: u64, low: bool| RunRecordV2 {
        s_id: SubjectId::from_u64(s_id),
        o_key: if low { 0 } else { u64::MAX },
        p_id: if low { 0 } else { u32::MAX },
        t: if low { 0 } else { u32::MAX },
        o_i: if low { 0 } else { u64::MAX },
        o_type: if low { 0 } else { u16::MAX },
        g_id,
    };
    let leaf_range =
        branch.find_leaves_in_range(&key(s_min, true), &key(s_max, false), cmp_v2_g_spot);
    let proj = ColumnProjection::all();
    let mut out = Vec::new();
    let mut verdicts = ObjectVerdicts::default();
    for leaf_idx in leaf_range {
        ctx.check_cancelled()?;
        let leaf = prepare_leaf_for_scan(store, &branch.leaves[leaf_idx], false)?;
        for (leaflet_idx, entry) in leaf.dir().entries.iter().enumerate() {
            if entry.row_count == 0 {
                continue;
            }
            let first = read_ordered_key_v2(RunSortOrder::Gspo, &entry.first_key);
            let last = read_ordered_key_v2(RunSortOrder::Gspo, &entry.last_key);
            if (first.g_id, first.s_id.as_u64()) > (g_id, s_max)
                || (last.g_id, last.s_id.as_u64()) < (g_id, s_min)
            {
                continue;
            }
            ctx.check_cancelled()?;
            let batch = leaf.load_leaflet(store, leaflet_idx, &proj, None, &ctx.tracker)?;
            let at = |i: usize| (batch.g_id.get_or(i, 0), batch.s_id.get(i));
            let mut row = partition_rows(batch.row_count, |i| at(i) < (g_id, s_min));
            let end = partition_rows(batch.row_count, |i| at(i) <= (g_id, s_max));
            let mut next_subject = 0usize;
            while row < end {
                let s_id = batch.s_id.get(row);
                next_subject += unique_s_ids[next_subject..].partition_point(|&s| s < s_id);
                if unique_s_ids.get(next_subject) != Some(&s_id) {
                    row += 1;
                    continue;
                }
                if batch.p_id.get_or(row, 0) == p_id {
                    let o_type = entry
                        .o_type_const
                        .unwrap_or_else(|| batch.o_type.get_or(row, 0));
                    if let Some(object) = subject_probe_row_object(
                        ctx,
                        store,
                        params,
                        p_id,
                        &batch,
                        row,
                        o_type,
                        &mut verdicts,
                    )? {
                        out.push(BatchedSubjectProbeMatch {
                            subject_id: s_id,
                            object,
                            o_i: batch.o_i.get_or(row, LIST_INDEX_NONE),
                        });
                    }
                }
                row += 1;
            }
        }
    }
    Ok(out)
}

/// First row index in `0..rows` where `before` turns false (`before` must be
/// monotone: true then false).
fn partition_rows(rows: usize, before: impl Fn(usize) -> bool) -> usize {
    let (mut lo, mut hi) = (0usize, rows);
    while lo < hi {
        let mid = lo.midpoint(hi);
        if before(mid) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

/// The union probe's walk over objects of `o_type`: OPST, handing over each
/// match's list place,
/// which a union's fact identity keys on ([`union_keep`]). The one-graph
/// lanes walk POST ([`for_each_object_probe_match`]), which hands over a run's
/// subjects alone.
///
/// Walk OPST for the `IRI_REF` rows of predicate `p_id` whose object is one of
/// `objs` (sorted, deduplicated), calling `visit(obj_idx, s_id)` — `obj_idx`
/// indexes `objs` — for each live row: base rows the overlay does not retract,
/// then each novelty-only assert when `probe_ops` merges one.
///
/// Each OPST leaf holding any of the objects is read at most once, and inside a
/// leaflet the `o_key` column is binary-searched per object, so the work tracks
/// the matches rather than the leaflet or predicate size. Shared by the
/// nested-loop join's bound-object lane and OPTIONAL's.
#[allow(clippy::too_many_arguments)]
fn for_each_object_probe_match_by_fact(
    ctx: &ExecutionContext<'_>,
    store: &BinaryIndexStore,
    branch: &fluree_db_binary_index::BranchManifest,
    p_id: u32,
    o_type: u16,
    objs: &[u64],
    mut probe_ops: Option<&mut ObjectProbeOps>,
    with_list_index: bool,
    mut visit: impl FnMut(usize, u64, u64) -> Result<()>,
) -> Result<()> {
    use fluree_db_binary_index::format::run_record_v2::{
        cmp_v2_for_order, read_ordered_key_v2, RunRecordV2,
    };
    use fluree_db_binary_index::read::column_types::{ColumnProjection, ColumnSet};
    use fluree_db_binary_index::RunSortOrder;

    if objs.is_empty() {
        return Ok(());
    }
    let cmp = cmp_v2_for_order(RunSortOrder::Opst);

    // Collect leaf indices for all object keys.
    let mut leaf_indices: Vec<usize> = Vec::new();
    for &o_s_id in objs {
        let min_key = RunRecordV2 {
            s_id: SubjectId(0),
            o_key: o_s_id,
            p_id,
            t: 0,
            o_i: 0,
            o_type,
            g_id: ctx.binary_g_id,
        };
        let max_key = RunRecordV2 {
            s_id: SubjectId(u64::MAX),
            o_key: o_s_id,
            p_id,
            t: u32::MAX,
            o_i: LIST_INDEX_NONE,
            o_type,
            g_id: ctx.binary_g_id,
        };
        let r = branch.find_leaves_in_range(&min_key, &max_key, cmp);
        leaf_indices.extend(r);
    }
    leaf_indices.sort_unstable();
    leaf_indices.dedup();

    let need_replay = ctx.to_t < store.max_t();
    let replay_to = need_replay.then_some(ctx.to_t);
    for leaf_idx in leaf_indices {
        ctx.check_cancelled()?;
        let leaf_entry = &branch.leaves[leaf_idx];
        let leaf = prepare_leaf_for_scan(store, leaf_entry, need_replay)?;

        for (leaflet_idx, entry) in leaf.dir().entries.iter().enumerate() {
            ctx.check_cancelled()?;
            let needs_history_replay = entry.replays_history(replay_to);
            if entry.row_count == 0 && !needs_history_replay {
                continue;
            }
            if entry.p_const.is_some() && entry.p_const != Some(p_id) {
                continue;
            }
            // `o_type_const` describes the leaflet's live rows; a replay can
            // restore rows of another type.
            if entry
                .o_type_const_for(needs_history_replay)
                .is_some_and(|ot| ot != o_type)
            {
                continue;
            }

            // Quick reject based on leaflet key range.
            let first = read_ordered_key_v2(RunSortOrder::Opst, &entry.first_key);
            let last = read_ordered_key_v2(RunSortOrder::Opst, &entry.last_key);
            let first_o = first.o_key;
            let last_o = last.o_key;
            if last_o < objs[0] || first_o > *objs.last().unwrap() {
                continue;
            }
            // If no object keys fall within [first_o, last_o], skip.
            let start = objs.partition_point(|&x| x < first_o);
            let end = objs.partition_point(|&x| x <= last_o);
            if start >= end {
                continue;
            }

            // We only need core identity columns for this join, but for
            // historical snapshots we also need `T` so `replay_leaflet_at_t`
            // can detect base rows that postdate `to_t`. The overlay merge
            // additionally needs `OI`: CORE lacks it, and a fate check
            // reading `o_i` as a default would mis-reconcile retracts on
            // multi-entry (`@list`) refs in BOTH cache configurations.
            let proj = if need_replay {
                ColumnProjection::all()
            } else if probe_ops.is_some() || with_list_index {
                ColumnProjection {
                    output: ColumnSet::CORE.union(ColumnSet::single(
                        fluree_db_binary_index::format::column_block::ColumnId::OI,
                    )),
                    internal: ColumnSet::EMPTY,
                }
            } else {
                ColumnProjection {
                    output: ColumnSet::CORE,
                    internal: ColumnSet::EMPTY,
                }
            };
            // The cache widens an entry that lacks a requested column, so
            // this narrow read and a wider one share one entry.
            let batch = leaf.load_leaflet(store, leaflet_idx, &proj, replay_to, &ctx.tracker)?;
            ctx.check_cancelled()?;

            // OPST leaflets are ordered by (o_type, o_key, p_id, s_id, t...).
            // Instead of scanning every row in the leaflet, binary-search the
            // `o_key` column for just the object IDs we care about and only
            // visit those row ranges. This keeps work proportional to matches
            // rather than leaflet size.
            let fluree_db_binary_index::read::column_types::ColumnData::Block(o_keys) =
                &batch.o_key
            else {
                // o_key is required; AbsentDefault cannot occur here.
                // Const(o_key) would mean the entire leaflet shares one object key,
                // which is extremely rare for OPST; fall back to row-scan in that case.
                for row in 0..batch.row_count {
                    let ot = batch.o_type.get_or(row, 0);
                    if ot != o_type {
                        continue;
                    }
                    let pid = batch.p_id.get_or(row, 0);
                    if pid != p_id {
                        continue;
                    }
                    let o_key = batch.o_key.get_or(row, 0);
                    let Ok(obj_idx) = objs.binary_search(&o_key) else {
                        continue;
                    };
                    let s_id = batch.s_id.get_or(row, 0);
                    let o_i_val = batch.o_i.get_or(row, LIST_INDEX_NONE);
                    if let Some(probe) = probe_ops.as_mut() {
                        let win = probe.object_window(o_key);
                        if probe.base_row_fate(&win, s_id, o_i_val) == RowFate::Drop {
                            continue;
                        }
                    }
                    visit(obj_idx, s_id, o_i_val)?;
                }
                continue;
            };

            // Only consider the subset of objects that intersect this leaflet's object range.
            let mut obj_idx = start;
            let o_keys_slice: &[u64] = o_keys.as_ref();

            // Fast path: if o_type/p_id are const and already filtered by leaflet
            // metadata, we can skip per-row checks.
            let ot_const_ok = batch.o_type.is_const() && batch.o_type.get_or(0, 0) == o_type;
            let pid_const_ok = batch.p_id.is_const() && batch.p_id.get_or(0, 0) == p_id;

            // Start scanning at the first possible match within this leaflet.
            let mut row = 0usize;
            while row < batch.row_count && obj_idx < end {
                let target = objs[obj_idx];

                // Seek row to the first o_key >= target.
                if o_keys_slice[row] < target {
                    let next = o_keys_slice[row..].partition_point(|&x| x < target);
                    row = row.saturating_add(next);
                    if row >= batch.row_count {
                        break;
                    }
                }

                let cur = o_keys_slice[row];
                if cur > target {
                    obj_idx += 1;
                    continue;
                }
                // cur == target: process run [row, run_end).
                let run_end = row + o_keys_slice[row..].partition_point(|&x| x == target);

                let probe_window = probe_ops
                    .as_ref()
                    .map(|p| p.object_window(target))
                    .filter(|w| !w.is_empty());

                for r in row..run_end {
                    if !ot_const_ok {
                        let ot = batch.o_type.get_or(r, 0);
                        if ot != o_type {
                            continue;
                        }
                    }
                    if !pid_const_ok {
                        let pid = batch.p_id.get_or(r, 0);
                        if pid != p_id {
                            continue;
                        }
                    }

                    let s_id = batch.s_id.get_or(r, 0);
                    // Read only where it is needed: the overlay merge, and a
                    // union's fact identity.
                    let o_i_val = if probe_window.is_some() || with_list_index {
                        batch.o_i.get_or(r, LIST_INDEX_NONE)
                    } else {
                        LIST_INDEX_NONE
                    };
                    if let (Some(probe), Some(win)) = (probe_ops.as_mut(), &probe_window) {
                        if probe.base_row_fate(win, s_id, o_i_val) == RowFate::Drop {
                            continue;
                        }
                    }
                    visit(obj_idx, s_id, o_i_val)?;
                }

                row = run_end;
                obj_idx += 1;
            }
        }
    }

    // Inject novelty-only matches: unconsumed asserts per probed object.
    // Novelty-asserting subjects are visited by id, the same representation
    // overlay-merged cursor rows use.
    if let Some(probe) = probe_ops {
        for (obj_idx, &o_key) in objs.iter().enumerate() {
            let mut injected: Vec<u64> = Vec::new();
            probe.drain_asserts_for_object(o_key, |s_id| {
                injected.push(s_id);
                Ok(())
            })?;
            for s_id in injected {
                // The union probe merges no novelty yet (`plan_union_probe`
                // declines it), so no caller reads a novelty fact's position.
                visit(obj_idx, s_id, LIST_INDEX_NONE)?;
            }
        }
    }
    Ok(())
}

/// Bundled parameters for [`batched_subject_probe_binary`].
pub(crate) struct SubjectProbeParams<'a> {
    pub pred_sid: &'a Sid,
    pub subject_ids: &'a [u64],
    pub object_bounds: Option<&'a ObjectBounds>,
    pub bound_object: Option<&'a Term>,
    pub emit_object: bool,
    pub dict_overlay: Option<&'a crate::dict_overlay::DictOverlay>,
}

/// Probe a batch of subjects for one predicate, charging the rows it
/// returns.
///
/// The charge lives here rather than at the call sites because both
/// `PropertyJoinOperator` and `NestedLoopJoinOperator` reach the index
/// through this primitive. Pricing it per call site meant the same read
/// was billed in one operator and free in the other, so a query's cost
/// depended on which lane the planner picked. One charge per call, using
/// the match count — never per row inside the leaflet loops (hot-loop
/// purity, see [`charge_probe_rows`]).
pub(crate) fn batched_subject_probe_binary(
    ctx: &ExecutionContext<'_>,
    store: &Arc<BinaryIndexStore>,
    params: &SubjectProbeParams<'_>,
    probe_ops: Option<&mut ProbeOps>,
) -> Result<Vec<BatchedSubjectProbeMatch>> {
    let resolved = resolved_bounds(params.object_bounds, ctx, store);
    let resolved_params;
    let params = match &resolved {
        Some(bounds) => {
            resolved_params = SubjectProbeParams {
                object_bounds: Some(bounds),
                ..*params
            };
            &resolved_params
        }
        None => params,
    };
    let matches = batched_subject_probe_binary_uncharged(ctx, store, params, probe_ops)?;
    charge_probe_rows(ctx, matches.len())?;
    Ok(matches)
}

/// `bounds` resolved for `store`'s index when they hold a typed string bound
/// ([`crate::binary_scan::resolve_bound_datatype`]); `None` when there is
/// nothing to resolve.
fn resolved_bounds(
    bounds: Option<&ObjectBounds>,
    ctx: &ExecutionContext<'_>,
    store: &BinaryIndexStore,
) -> Option<ObjectBounds> {
    let mut bounds = bounds.filter(|b| b.string_datatype.is_some())?.clone();
    crate::binary_scan::resolve_bound_datatype(&mut bounds, ctx, Some(store));
    Some(bounds)
}

/// Charge a batch of index-probe rows at [`PER_ROW_MICRO_FUEL`].
///
/// One `fetch_add` for the whole batch, at the boundary where the matches
/// are handed back — never per iteration inside the leaflet merge loops.
/// A never-taken branch in those loops measured +5-15% end-to-end (see
/// CLAUDE.md's hot-loop purity rule), and `consume_fuel` short-circuits
/// on an untracked query before touching the atomic at all.
///
/// [`PER_ROW_MICRO_FUEL`]: fluree_db_core::tracking::schedule::PER_ROW_MICRO_FUEL
pub(crate) fn charge_probe_rows(ctx: &ExecutionContext<'_>, rows: usize) -> Result<()> {
    ctx.tracker
        .consume_fuel(rows as u64 * fluree_db_core::tracking::schedule::PER_ROW_MICRO_FUEL)?;
    Ok(())
}

fn batched_subject_probe_binary_uncharged(
    ctx: &ExecutionContext<'_>,
    store: &Arc<BinaryIndexStore>,
    params: &SubjectProbeParams<'_>,
    mut probe_ops: Option<&mut ProbeOps>,
) -> Result<Vec<BatchedSubjectProbeMatch>> {
    use fluree_db_binary_index::format::run_record_v2::{cmp_v2_for_order, RunRecordV2};
    use fluree_db_binary_index::{ColumnProjection, RunSortOrder};

    if params.subject_ids.is_empty() {
        return Ok(Vec::new());
    }

    // The probe's ops are this predicate's, so a merge holds some of them.
    let merging = probe_ops.is_some();
    let Some(p_id) = p_id_or_none(store, params.pred_sid, || Ok(merging))? else {
        return Ok(Vec::new());
    };
    if store.is_pooled(ctx.binary_g_id) {
        debug_assert!(probe_ops.is_none(), "pooled subject lane runs overlay-free");
        return pooled_subject_probe(ctx, store, params, p_id);
    }
    let Some(branch) = branch_or_none(
        store,
        ctx.binary_g_id,
        RunSortOrder::Psot,
        probe_ops.is_some(),
    )?
    else {
        return Ok(Vec::new());
    };

    let mut unique_s_ids = params.subject_ids.to_vec();
    unique_s_ids.sort_unstable();
    unique_s_ids.dedup();
    if unique_s_ids.is_empty() {
        return Ok(Vec::new());
    }

    let cmp = cmp_v2_for_order(RunSortOrder::Psot);
    let min_key = RunRecordV2 {
        s_id: SubjectId::from_u64(unique_s_ids[0]),
        o_key: 0,
        p_id,
        t: 0,
        o_i: 0,
        o_type: 0,
        g_id: ctx.binary_g_id,
    };
    let max_key = RunRecordV2 {
        s_id: SubjectId::from_u64(*unique_s_ids.last().unwrap()),
        o_key: u64::MAX,
        p_id,
        t: u32::MAX,
        o_i: LIST_INDEX_NONE,
        o_type: u16::MAX,
        g_id: ctx.binary_g_id,
    };
    let leaf_range = branch.find_leaves_in_range(&min_key, &max_key, cmp);
    let need_replay = ctx.to_t < store.max_t();
    let replay_to = need_replay.then_some(ctx.to_t);
    let proj = ColumnProjection::all();
    let mut out = Vec::new();
    let mut leaves_opened = 0u64;
    let mut verdicts = ObjectVerdicts::default();

    for leaf_idx in leaf_range {
        ctx.check_cancelled()?;
        let leaf_entry = &branch.leaves[leaf_idx];
        if !psot_leaf_may_hold_subjects(leaf_entry, p_id, &unique_s_ids, need_replay) {
            continue;
        }
        leaves_opened += 1;
        let leaf = prepare_leaf_for_scan(store, leaf_entry, need_replay)?;

        for (leaflet_idx, entry) in leaf.dir().entries.iter().enumerate() {
            ctx.check_cancelled()?;
            let needs_history_replay = entry.replays_history(replay_to);
            if entry.row_count == 0 && !needs_history_replay {
                continue;
            }
            if entry.p_const.is_some() && entry.p_const != Some(p_id) {
                continue;
            }

            if !needs_history_replay
                && !entry.may_hold_keys(RunSortOrder::Psot, Some(p_id), &unique_s_ids)
            {
                continue;
            }

            let batch = leaf.load_leaflet(store, leaflet_idx, &proj, replay_to, &ctx.tracker)?;
            let o_type_const = entry.o_type_const_for(needs_history_replay);
            ctx.check_cancelled()?;

            let (p_start, p_end) = psot_predicate_run(&batch, entry, p_id, needs_history_replay);
            if p_start == p_end {
                continue;
            }

            let leaflet_s_min = batch.s_id.get(p_start);
            let leaflet_s_max = batch.s_id.get(p_end - 1);
            let subj_start = unique_s_ids.partition_point(|&x| x < leaflet_s_min);
            let subj_end = unique_s_ids.partition_point(|&x| x <= leaflet_s_max);
            if subj_start >= subj_end {
                continue;
            }

            let mut runs = SubjectRuns::new(&batch, p_start, p_end);
            for &s_id in &unique_s_ids[subj_start..subj_end] {
                let rows = runs.next_run(s_id);
                if rows.is_empty() {
                    continue;
                }
                let probe_window = probe_ops
                    .as_mut()
                    .map(|p| p.subject_window(s_id))
                    .filter(|w| !w.is_empty());

                for row in rows {
                    let o_type_val = o_type_const.unwrap_or_else(|| batch.o_type.get_or(row, 0));
                    let o_key_val = batch.o_key.get(row);
                    if let (Some(probe), Some(win)) = (probe_ops.as_mut(), &probe_window) {
                        let o_i_val = batch.o_i.get_or(row, LIST_INDEX_NONE);
                        if probe.base_row_fate(win, p_id, o_type_val, o_key_val, o_i_val)
                            == RowFate::Drop
                        {
                            continue;
                        }
                    }

                    if let Some(object) = subject_probe_row_object(
                        ctx,
                        store,
                        params,
                        p_id,
                        &batch,
                        row,
                        o_type_val,
                        &mut verdicts,
                    )? {
                        out.push(BatchedSubjectProbeMatch {
                            subject_id: s_id,
                            object,
                            o_i: batch.o_i.get_or(row, LIST_INDEX_NONE),
                        });
                    }
                }
            }
        }
    }

    // Inject novelty-only matches: unconsumed asserts for probed subjects,
    // through the same filters as base rows.
    if let Some(probe) = probe_ops {
        for &s_id in &unique_s_ids {
            probe.drain_asserts_for_subject(s_id, |op| {
                if params.object_bounds.is_some() || params.bound_object.is_some() {
                    let decoded = decode_overlay_object(
                        ctx,
                        store,
                        params.dict_overlay,
                        p_id,
                        op.o_type,
                        op.o_key,
                    )?;
                    if let Some(bounds) = params.object_bounds {
                        if !bounds.matches_encoded(&decoded, OType::from_u16(op.o_type)) {
                            return Ok(());
                        }
                    }
                    if let Some(term) = params.bound_object {
                        if !term_matches_probe_value(store, term, &decoded) {
                            return Ok(());
                        }
                    }
                }
                let object = if params.emit_object {
                    Some(build_probe_object_binding(
                        ctx,
                        store,
                        params.dict_overlay,
                        p_id,
                        op.o_type,
                        op.o_key,
                        op.o_i,
                        op.t,
                    )?)
                } else {
                    None
                };
                out.push(BatchedSubjectProbeMatch {
                    subject_id: s_id,
                    object,
                    o_i: op.o_i,
                });
                Ok(())
            })?;
        }
    }

    tracing::debug!(
        subjects = unique_s_ids.len(),
        leaves_opened,
        matches = out.len(),
        "batched subject probe complete"
    );
    Ok(out)
}

/// What [`batched_pair_probe_binary`] found and read.
struct PairProbe {
    /// Live rows holding each requested pair, in `pairs` order.
    counts: Vec<u32>,
    leaves_opened: usize,
    leaflets_loaded: usize,
}

/// For each `(subject, reference object)` pair of `pairs` (sorted,
/// deduplicated), the number of live rows of `pred_sid` holding it: base
/// PSOT rows the overlay does not retract, then novelty-only asserts when
/// `probe_ops` merges some. Above one only for list positions.
///
/// Reads none of a subject's other objects: it opens only the leaves a
/// lookup of each pair selects (as the per-row scan's cursor does), loads a
/// leaflet only when its key range holds a wanted pair, and finds each
/// pair's rows by binary search within its subject's run, so a high-degree
/// subject costs a seek, not its neighbourhood, and distant pairs do not
/// open the leaves between them.
fn batched_pair_probe_binary(
    ctx: &ExecutionContext<'_>,
    store: &Arc<BinaryIndexStore>,
    pred_sid: &Sid,
    pairs: &[(u64, u64)],
    mut probe_ops: Option<&mut ProbeOps>,
) -> Result<PairProbe> {
    use fluree_db_binary_index::format::run_record_v2::{
        cmp_v2_for_order, read_ordered_key_v2, RunRecordV2,
    };
    use fluree_db_binary_index::{ColumnProjection, RunSortOrder};

    let mut probe = PairProbe {
        counts: vec![0u32; pairs.len()],
        leaves_opened: 0,
        leaflets_loaded: 0,
    };
    if pairs.is_empty() {
        return Ok(probe);
    }
    if store.is_pooled(ctx.binary_g_id) {
        return Err(QueryError::Internal(
            "batched pair join reached a pooled graph, which its admission declines".into(),
        ));
    }
    let merging = probe_ops.is_some();
    let Some(p_id) = p_id_or_none(store, pred_sid, || Ok(merging))? else {
        return Ok(probe);
    };
    let counts = &mut probe.counts;
    let iri_ref = OType::IRI_REF.as_u16();
    // Pairs share `p_id` and `o_type`, so this orders them as `(s, o)` does.
    let wanted = |&(s_id, o_id): &(u64, u64)| (p_id, s_id, iri_ref, o_id);
    let prefix = |r: &RunRecordV2| (r.p_id, r.s_id.as_u64(), r.o_type, r.o_key);

    if let Some(branch) = branch_or_none(store, ctx.binary_g_id, RunSortOrder::Psot, merging)? {
        let bound = |&(s_id, o_id): &(u64, u64), o_i: u64, t: u32| RunRecordV2 {
            s_id: SubjectId::from_u64(s_id),
            o_key: o_id,
            p_id,
            t,
            o_i,
            o_type: iri_ref,
            g_id: ctx.binary_g_id,
        };
        let cmp = cmp_v2_for_order(RunSortOrder::Psot);
        // Sorted pairs select ascending leaf ranges.
        let mut leaves: Vec<usize> = Vec::new();
        for pair in pairs {
            let range = branch.find_leaves_in_range(
                &bound(pair, 0, 0),
                &bound(pair, LIST_INDEX_NONE, u32::MAX),
                cmp,
            );
            let after = leaves.last().map_or(0, |&l| l + 1);
            leaves.extend(range.start.max(after)..range.end);
        }
        let need_replay = ctx.to_t < store.max_t();
        let replay_to = need_replay.then_some(ctx.to_t);
        let to_t_u32 = u32::try_from(ctx.to_t).unwrap_or(u32::MAX);
        let proj = ColumnProjection::all();

        for leaf_idx in leaves {
            ctx.check_cancelled()?;
            let leaf = prepare_leaf_for_scan(store, &branch.leaves[leaf_idx], need_replay)?;
            probe.leaves_opened += 1;
            for (leaflet_idx, entry) in leaf.dir().entries.iter().enumerate() {
                ctx.check_cancelled()?;
                let needs_history_replay =
                    need_replay && entry.history_len > 0 && entry.history_max_t > to_t_u32;
                if entry.row_count == 0 && !needs_history_replay {
                    continue;
                }
                if entry.p_const.is_some() && entry.p_const != Some(p_id) {
                    continue;
                }
                // Rows a history replay restores can lie outside the keys.
                let (lo, hi) = if needs_history_replay {
                    (0, pairs.len())
                } else {
                    let first = prefix(&read_ordered_key_v2(RunSortOrder::Psot, &entry.first_key));
                    let last = prefix(&read_ordered_key_v2(RunSortOrder::Psot, &entry.last_key));
                    (
                        pairs.partition_point(|pair| wanted(pair) < first),
                        pairs.partition_point(|pair| wanted(pair) <= last),
                    )
                };
                if lo >= hi {
                    continue;
                }

                let batch =
                    leaf.load_leaflet(store, leaflet_idx, &proj, replay_to, &ctx.tracker)?;
                probe.leaflets_loaded += 1;
                ctx.check_cancelled()?;
                let (p_start, p_end) =
                    psot_predicate_run(&batch, entry, p_id, needs_history_replay);
                if p_start == p_end {
                    continue;
                }
                // The batch's own column: a replayed leaflet can hold rows of
                // a type its current `o_type_const` does not name.
                let object_at = |row: usize| (batch.o_type.get_or(row, 0), batch.o_key.get(row));
                let mut runs = SubjectRuns::new(&batch, p_start, p_end);
                let mut i = lo;
                while i < hi {
                    let s_id = pairs[i].0;
                    let next = i + pairs[i..hi].partition_point(|pair| pair.0 == s_id);
                    let rows = runs.next_run(s_id);
                    let window = probe_ops
                        .as_mut()
                        .map(|p| p.subject_window(s_id))
                        .filter(|w| !w.is_empty());
                    // A subject's rows order by `(o_type, o_key, o_i)`.
                    let mut from = rows.start;
                    for (k, &(_, o_id)) in pairs.iter().enumerate().take(next).skip(i) {
                        let target = (iri_ref, o_id);
                        let start = from
                            + partition_rows(rows.end - from, |r| object_at(from + r) < target);
                        let end = start
                            + partition_rows(rows.end - start, |r| object_at(start + r) <= target);
                        for row in start..end {
                            if let (Some(probe), Some(win)) = (probe_ops.as_mut(), &window) {
                                let o_i = batch.o_i.get_or(row, LIST_INDEX_NONE);
                                if probe.base_row_fate(win, p_id, iri_ref, o_id, o_i)
                                    == RowFate::Drop
                                {
                                    continue;
                                }
                            }
                            counts[k] += 1;
                        }
                        from = end;
                    }
                    i = next;
                }
            }
        }
    }

    // Novelty-only asserts of the probed pairs. A requested pair's base rows
    // were all visited above, so its re-asserts are already consumed.
    if let Some(probe) = probe_ops {
        let mut i = 0;
        while i < pairs.len() {
            let s_id = pairs[i].0;
            let next = i + pairs[i..].partition_point(|pair| pair.0 == s_id);
            let objects = &pairs[i..next];
            probe.drain_asserts_for_subject(s_id, |op| {
                if op.o_type == iri_ref {
                    if let Ok(k) = objects.binary_search_by_key(&op.o_key, |&(_, o_id)| o_id) {
                        counts[i + k] += 1;
                    }
                }
                Ok(())
            })?;
            i = next;
        }
    }

    charge_probe_rows(ctx, counts.iter().map(|&n| n as usize).sum())?;
    Ok(probe)
}

/// Walk a batch of subjects across several predicates in SPOT order,
/// charging the rows it returns. See [`batched_subject_probe_binary`] for
/// why the charge lives in the primitive rather than at the call sites.
pub(crate) fn batched_subject_star_spot(
    ctx: &ExecutionContext<'_>,
    store: &Arc<BinaryIndexStore>,
    subject_ids: &[u64],
    predicates: &[SpotStarPredicateParams<'_>],
    dict_overlay: Option<&crate::dict_overlay::DictOverlay>,
    probe_ops: Option<&mut ProbeOps>,
) -> Result<Vec<BatchedSpotStarMatch>> {
    let resolved: Vec<Option<ObjectBounds>> = predicates
        .iter()
        .map(|p| resolved_bounds(p.object_bounds, ctx, store))
        .collect();
    let resolved_predicates: Vec<SpotStarPredicateParams<'_>>;
    let predicates = if resolved.iter().any(Option::is_some) {
        resolved_predicates = predicates
            .iter()
            .zip(&resolved)
            .map(|(p, bounds)| SpotStarPredicateParams {
                predicate_idx: p.predicate_idx,
                pred_sid: p.pred_sid.clone(),
                object_bounds: bounds.as_ref().or(p.object_bounds),
                bound_object: p.bound_object,
                emit_object: p.emit_object,
            })
            .collect();
        resolved_predicates.as_slice()
    } else {
        predicates
    };
    let matches = batched_subject_star_spot_uncharged(
        ctx,
        store,
        subject_ids,
        predicates,
        dict_overlay,
        probe_ops,
    )?;
    charge_probe_rows(ctx, matches.len())?;
    Ok(matches)
}

fn batched_subject_star_spot_uncharged(
    ctx: &ExecutionContext<'_>,
    store: &Arc<BinaryIndexStore>,
    subject_ids: &[u64],
    predicates: &[SpotStarPredicateParams<'_>],
    dict_overlay: Option<&crate::dict_overlay::DictOverlay>,
    mut probe_ops: Option<&mut ProbeOps>,
) -> Result<Vec<BatchedSpotStarMatch>> {
    use fluree_db_binary_index::format::run_record_v2::{cmp_v2_for_order, RunRecordV2};
    use fluree_db_binary_index::{ColumnProjection, RunSortOrder};

    if subject_ids.is_empty() || predicates.is_empty() {
        return Ok(Vec::new());
    }

    // The probe's ops merge every predicate's, so whether one the index
    // doesn't hold has any is asked of that predicate alone: without ops it
    // simply reads nothing.
    let merging = probe_ops.is_some();
    let mut predicates_by_id: FxHashMap<u32, &SpotStarPredicateParams<'_>> =
        FxHashMap::with_capacity_and_hasher(predicates.len(), FxBuildHasher);
    for predicate in predicates {
        let Some(p_id) = p_id_or_none(store, &predicate.pred_sid, || {
            Ok(merging && overlay_holds_ops(ctx, store, &predicate.pred_sid)?)
        })?
        else {
            continue;
        };
        predicates_by_id.insert(p_id, predicate);
    }
    if predicates_by_id.is_empty() {
        return Ok(Vec::new());
    }

    let Some(branch) = branch_or_none(
        store,
        ctx.binary_g_id,
        RunSortOrder::Spot,
        probe_ops.is_some(),
    )?
    else {
        return Ok(Vec::new());
    };

    let mut unique_s_ids = subject_ids.to_vec();
    unique_s_ids.sort_unstable();
    unique_s_ids.dedup();
    if unique_s_ids.is_empty() {
        return Ok(Vec::new());
    }

    let cmp = cmp_v2_for_order(RunSortOrder::Spot);
    let min_key = RunRecordV2 {
        s_id: SubjectId::from_u64(unique_s_ids[0]),
        p_id: 0,
        o_key: 0,
        t: 0,
        o_i: 0,
        o_type: 0,
        g_id: ctx.binary_g_id,
    };
    let max_key = RunRecordV2 {
        s_id: SubjectId::from_u64(*unique_s_ids.last().unwrap()),
        p_id: u32::MAX,
        o_key: u64::MAX,
        t: u32::MAX,
        o_i: LIST_INDEX_NONE,
        o_type: u16::MAX,
        g_id: ctx.binary_g_id,
    };
    let leaf_range = branch.find_leaves_in_range(&min_key, &max_key, cmp);
    let need_replay = ctx.to_t < store.max_t();
    let replay_to = need_replay.then_some(ctx.to_t);
    let proj = ColumnProjection::all();
    let mut out = Vec::new();
    let (mut leaflets_read, mut leaflets_replayed, mut leaflets_skipped) = (0u64, 0u64, 0u64);
    let mut leaves_opened = 0u64;

    for leaf_idx in leaf_range {
        ctx.check_cancelled()?;
        let leaf_entry = &branch.leaves[leaf_idx];
        if !spot_leaf_may_hold_subjects(leaf_entry, &unique_s_ids, need_replay) {
            continue;
        }
        leaves_opened += 1;
        let leaf = prepare_leaf_for_scan(store, leaf_entry, need_replay)?;

        for (leaflet_idx, entry) in leaf.dir().entries.iter().enumerate() {
            let needs_history_replay = entry.replays_history(replay_to);
            if entry.row_count == 0 && !needs_history_replay {
                continue;
            }
            // Without replay the directory keys bound the leaflet's rows, so a
            // leaflet holding none of the probed subjects is skipped unread.
            if !needs_history_replay
                && !entry.may_hold_keys(RunSortOrder::Spot, None, &unique_s_ids)
            {
                leaflets_skipped += 1;
                continue;
            }
            leaflets_read += 1;
            leaflets_replayed += u64::from(needs_history_replay);

            let batch = leaf.load_leaflet(store, leaflet_idx, &proj, replay_to, &ctx.tracker)?;
            let o_type_const = entry.o_type_const_for(needs_history_replay);

            let row_count = batch.row_count;
            if row_count == 0 {
                continue;
            }

            let leaflet_s_min = batch.s_id.get(0);
            let leaflet_s_max = batch.s_id.get(row_count - 1);
            let subj_start = unique_s_ids.partition_point(|&x| x < leaflet_s_min);
            let subj_end = unique_s_ids.partition_point(|&x| x <= leaflet_s_max);
            if subj_start >= subj_end {
                continue;
            }

            let mut runs = SubjectRuns::new(&batch, 0, row_count);
            for &s_id in &unique_s_ids[subj_start..subj_end] {
                let rows = runs.next_run(s_id);
                if rows.is_empty() {
                    continue;
                }
                let probe_window = probe_ops
                    .as_mut()
                    .map(|p| p.subject_window(s_id))
                    .filter(|w| !w.is_empty());

                for row in rows {
                    let p_id = entry.p_const.unwrap_or_else(|| batch.p_id.get_or(row, 0));
                    let Some(predicate) = predicates_by_id.get(&p_id).copied() else {
                        continue;
                    };

                    let o_type_val = o_type_const.unwrap_or_else(|| batch.o_type.get_or(row, 0));
                    let o_key_val = batch.o_key.get(row);
                    if let (Some(probe), Some(win)) = (probe_ops.as_mut(), &probe_window) {
                        let o_i_val = batch.o_i.get_or(row, LIST_INDEX_NONE);
                        if probe.base_row_fate(win, p_id, o_type_val, o_key_val, o_i_val)
                            == RowFate::Drop
                        {
                            continue;
                        }
                    }

                    if predicate.object_bounds.is_some() || predicate.bound_object.is_some() {
                        let decoded = store
                            .decode_value_v3(o_type_val, o_key_val, p_id, ctx.binary_g_id)
                            .map_err(|e| {
                                QueryError::Internal(format!(
                                    "decode_value_v3 (batched spot star filter): {e}"
                                ))
                            })?;
                        if let Some(bounds) = predicate.object_bounds {
                            if !bounds.matches_encoded(&decoded, OType::from_u16(o_type_val)) {
                                continue;
                            }
                        }
                        if let Some(term) = predicate.bound_object {
                            if !term_matches_probe_value(store, term, &decoded) {
                                continue;
                            }
                        }
                    }

                    let object = if predicate.emit_object {
                        Some(build_probe_object_binding(
                            ctx,
                            store,
                            dict_overlay,
                            p_id,
                            o_type_val,
                            o_key_val,
                            batch.o_i.get_or(row, LIST_INDEX_NONE),
                            batch.t.get_or(row, 0) as i64,
                        )?)
                    } else {
                        None
                    };

                    out.push(BatchedSpotStarMatch {
                        subject_id: s_id,
                        predicate_idx: predicate.predicate_idx,
                        object,
                    });
                }
            }
        }
    }

    tracing::debug!(
        subjects = unique_s_ids.len(),
        leaves_opened,
        leaflets_read,
        leaflets_replayed,
        leaflets_skipped,
        "spot star walk"
    );

    // Inject novelty-only matches per probed subject, dispatching each assert
    // to its predicate's filters and emit shape.
    if let Some(probe) = probe_ops {
        for &s_id in &unique_s_ids {
            probe.drain_asserts_for_subject(s_id, |op| {
                let Some(predicate) = predicates_by_id.get(&op.p_id).copied() else {
                    return Ok(());
                };
                if predicate.object_bounds.is_some() || predicate.bound_object.is_some() {
                    let decoded = decode_overlay_object(
                        ctx,
                        store,
                        dict_overlay,
                        op.p_id,
                        op.o_type,
                        op.o_key,
                    )?;
                    if let Some(bounds) = predicate.object_bounds {
                        if !bounds.matches_encoded(&decoded, OType::from_u16(op.o_type)) {
                            return Ok(());
                        }
                    }
                    if let Some(term) = predicate.bound_object {
                        if !term_matches_probe_value(store, term, &decoded) {
                            return Ok(());
                        }
                    }
                }
                let object = if predicate.emit_object {
                    Some(build_probe_object_binding(
                        ctx,
                        store,
                        dict_overlay,
                        op.p_id,
                        op.o_type,
                        op.o_key,
                        op.o_i,
                        op.t,
                    )?)
                } else {
                    None
                };
                out.push(BatchedSpotStarMatch {
                    subject_id: s_id,
                    predicate_idx: predicate.predicate_idx,
                    object,
                });
                Ok(())
            })?;
        }
    }

    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use fluree_db_binary_index::format::leaf::LeafletDirEntryV3;
    use fluree_db_binary_index::{ColumnBatch, ColumnData};
    use fluree_db_core::Sid;

    fn subject_batch(s_ids: Vec<u64>) -> fluree_db_binary_index::ColumnBatch {
        let mut batch = fluree_db_binary_index::ColumnBatch::empty();
        batch.row_count = s_ids.len();
        batch.s_id = fluree_db_binary_index::read::column_types::ColumnData::Block(s_ids.into());
        batch
    }

    #[test]
    fn subject_runs_match_full_searches() {
        // Runs of 1..=5 rows with gaps of 1..=4 between subjects.
        let mut rows = Vec::new();
        let mut s = 10u64;
        let mut x = 7u64;
        for _ in 0..400 {
            x = x
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            rows.extend(std::iter::repeat_n(s, (x >> 61) as usize % 5 + 1));
            s += (x >> 33) % 4 + 1;
        }
        let max = s;
        let batch = subject_batch(rows.clone());
        // Slices off both ends so runs start mid-batch, as after a p-run cut.
        let (start, end) = (3, rows.len() - 2);
        for stride in [1u64, 2, 3, 7, 50, 400] {
            let wanted: Vec<u64> = (0..max + 5).step_by(stride as usize).collect();
            let mut runs = SubjectRuns::new(&batch, start, end);
            for &target in &wanted {
                let expect_lo = start + rows[start..end].partition_point(|&r| r < target);
                let expect_hi = start + rows[start..end].partition_point(|&r| r <= target);
                let got = runs.next_run(target);
                if expect_lo == expect_hi {
                    assert!(got.is_empty(), "stride {stride} target {target}: {got:?}");
                } else {
                    assert_eq!(got, expect_lo..expect_hi, "stride {stride} target {target}");
                }
            }
        }
    }

    fn leaf_spanning(
        first: (u32, u64),
        last: (u32, u64),
    ) -> fluree_db_binary_index::format::branch::LeafEntry {
        let key =
            |(p_id, s_id): (u32, u64)| fluree_db_binary_index::format::run_record_v2::RunRecordV2 {
                s_id: SubjectId::from_u64(s_id),
                o_key: 0,
                p_id,
                t: 0,
                o_i: 0,
                o_type: 0,
                g_id: 0,
            };
        fluree_db_binary_index::format::branch::LeafEntry {
            first_key: key(first),
            last_key: key(last),
            row_count: 1,
            leaf_cid: fluree_db_core::ContentId::new(
                fluree_db_core::ContentKind::IndexLeaf,
                b"leaf",
            ),
            sidecar_cid: None,
        }
    }

    #[test]
    fn leaf_keys_decline_only_leaves_without_a_probed_subject() {
        let probed = [10, 20, 30];
        let psot = |first, last| {
            psot_leaf_may_hold_subjects(&leaf_spanning(first, last), 7, &probed, false)
        };
        // Within the predicate, both endpoints are inclusive.
        assert!(psot((7, 11), (7, 20)));
        assert!(psot((7, 30), (7, 40)));
        assert!(!psot((7, 11), (7, 19)));
        // Open-ended where the leaf starts or ends inside another predicate.
        assert!(psot((6, 99), (7, 10)));
        assert!(!psot((6, 5), (7, 9)));
        assert!(psot((7, 30), (8, 0)));
        assert!(!psot((7, 31), (8, 0)));
        assert!(psot((6, 50), (8, 0)));
        // Wholly before or after the predicate.
        assert!(!psot((5, 0), (6, 50)));
        assert!(!psot((8, 0), (9, 0)));

        let spot =
            |first, last| spot_leaf_may_hold_subjects(&leaf_spanning(first, last), &probed, false);
        assert!(spot((99, 15), (0, 20)));
        assert!(!spot((0, 21), (99, 29)));
        assert!(!spot_leaf_may_hold_subjects(
            &leaf_spanning((0, 0), (0, u64::MAX)),
            &[],
            false
        ));

        // A history replay opens every leaf, whatever its keys.
        for (first, last) in [((7, 11), (7, 19)), ((8, 0), (9, 0)), ((0, 21), (99, 29))] {
            let leaf = leaf_spanning(first, last);
            assert!(psot_leaf_may_hold_subjects(&leaf, 7, &probed, true));
            assert!(spot_leaf_may_hold_subjects(&leaf, &probed, true));
        }
    }

    /// A PSOT leaflet directory entry keyed from `first` to `last`, each a
    /// `(p_id, s_id)`.
    fn psot_leaflet(
        p_const: Option<u32>,
        first: (u32, u64),
        last: (u32, u64),
    ) -> LeafletDirEntryV3 {
        use fluree_db_binary_index::format::run_record_v2::{
            write_ordered_key_v2, RunRecordV2, ORDERED_KEY_V2_SIZE,
        };
        use fluree_db_binary_index::RunSortOrder;

        let key = |(p_id, s_id): (u32, u64)| {
            let mut buf = [0u8; ORDERED_KEY_V2_SIZE];
            let rec = RunRecordV2 {
                s_id: SubjectId::from_u64(s_id),
                o_key: 0,
                p_id,
                t: 0,
                o_i: 0,
                o_type: 0,
                g_id: 0,
            };
            write_ordered_key_v2(RunSortOrder::Psot, &rec, &mut buf);
            buf
        };
        LeafletDirEntryV3 {
            row_count: 1,
            lead_group_count: 1,
            first_key: key(first),
            last_key: key(last),
            live_edges: fluree_db_binary_index::format::leaf::LiveEdges::Legacy,
            p_const,
            o_type_const: None,
            flags: 0,
            payload_offset: 0,
            payload_len: 0,
            column_refs: Vec::new(),
            history_offset: 0,
            history_len: 0,
            history_min_t: 0,
            history_max_t: 0,
        }
    }

    fn batch_of_predicates(p_ids: &[u32]) -> ColumnBatch {
        ColumnBatch {
            row_count: p_ids.len(),
            p_id: ColumnData::Block(Arc::from(p_ids)),
            ..ColumnBatch::empty()
        }
    }

    #[test]
    fn subject_runs_on_const_column() {
        let mut batch = fluree_db_binary_index::ColumnBatch::empty();
        batch.row_count = 6;
        batch.s_id = fluree_db_binary_index::read::column_types::ColumnData::Const(42);
        let mut runs = SubjectRuns::new(&batch, 0, 6);
        assert!(runs.next_run(41).is_empty());
        assert_eq!(runs.next_run(42), 0..6);
        assert!(runs.next_run(43).is_empty());
    }

    #[test]
    fn p_run_walks_mixed_and_replayed_leaflets() {
        let mixed = psot_leaflet(None, (5, 0), (9, 0));
        let rows = batch_of_predicates(&[5, 5, 7, 7, 7, 9]);
        assert_eq!(psot_predicate_run(&rows, &mixed, 7, false), (2, 5));
        assert_eq!(psot_predicate_run(&rows, &mixed, 9, false), (5, 6));
        assert_eq!(psot_predicate_run(&rows, &mixed, 6, false), (2, 2));

        let homogeneous = psot_leaflet(Some(7), (7, 0), (7, 9));
        let live = ColumnBatch {
            row_count: 4,
            p_id: ColumnData::Const(7),
            ..ColumnBatch::empty()
        };
        assert_eq!(psot_predicate_run(&live, &homogeneous, 7, false), (0, 4));

        // Replay restored rows of predicate 5 into the leaflet whose live rows
        // are all 7, so `p_const` no longer describes the batch.
        let replayed = batch_of_predicates(&[5, 5, 7, 7]);
        assert_eq!(psot_predicate_run(&replayed, &homogeneous, 7, true), (2, 4));
    }

    fn count_join(inline_ops: Vec<InlineOperator>, batches: Vec<Batch>) -> NestedLoopJoinOperator {
        let schema: Arc<[VarId]> = Arc::from(vec![VarId(0)].into_boxed_slice());
        NestedLoopJoinOperator::new(
            Box::new(crate::seed::BatchReplayOperator::new(
                schema.clone(),
                batches,
            )),
            schema,
            TriplePattern::new(
                Ref::Var(VarId(0)),
                Ref::Sid(Sid::new(100, "edge")),
                Term::Var(VarId(1)),
            ),
            None,
            inline_ops,
            EmitMask::ALL,
            crate::temporal_mode::TemporalMode::Current,
        )
    }

    fn buffered_count_rows(join: &NestedLoopJoinOperator, rows: usize) -> Batch {
        Batch::new(
            join.combined_schema.clone(),
            vec![vec![Binding::Unbound; rows]; join.combined_schema.len()],
        )
        .unwrap()
    }

    #[tokio::test]
    async fn count_drain_counts_only_remaining_rows_and_exhausts() {
        let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
        let vars = crate::var_registry::VarRegistry::new();
        let ctx = ExecutionContext::new(&snapshot, &vars);
        let mut join = count_join(vec![], vec![]).with_out_schema(Some(&[]));
        assert_eq!(join.drain_count(&ctx).await.unwrap(), None);
        join.open(&ctx).await.unwrap();
        join.batched_output.push_back(buffered_count_rows(&join, 2));
        join.batched_output.push_back(buffered_count_rows(&join, 3));
        // COUNT must preserve the row count even after projection to no columns.
        assert_eq!(join.next_batch(&ctx).await.unwrap().unwrap().len(), 2);
        assert_eq!(join.drain_count(&ctx).await.unwrap(), Some(3));
        assert!(join.count_only.is_none());
        assert!(join.next_batch(&ctx).await.unwrap().is_none());
        assert_eq!(join.drain_count(&ctx).await.unwrap(), None);
        assert_eq!(join.state, OperatorState::Exhausted);
        join.close();
    }

    #[tokio::test]
    async fn count_drain_declines_bind_without_consuming_input() {
        let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
        let vars = crate::var_registry::VarRegistry::new();
        let ctx = ExecutionContext::new(&snapshot, &vars);
        let mut join = count_join(
            vec![InlineOperator::Bind {
                var: VarId(2),
                expr: crate::ir::Expression::Var(VarId(1)),
            }],
            vec![],
        );
        join.open(&ctx).await.unwrap();
        join.batched_output.push_back(buffered_count_rows(&join, 3));
        assert_eq!(join.drain_count(&ctx).await.unwrap(), None);
        assert!(join
            .drain_grouped_count(&ctx, &[VarId(0)], &[])
            .await
            .unwrap()
            .is_none());
        assert!(join.grouped_count.is_none());
        assert!(join.count_only.is_none());
        assert_eq!(join.next_batch(&ctx).await.unwrap().unwrap().len(), 3);
        join.close();
    }

    #[tokio::test]
    async fn count_drain_skips_poisoned_and_invalid_subjects() {
        let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
        let vars = crate::var_registry::VarRegistry::new();
        let ctx = ExecutionContext::new(&snapshot, &vars);
        let batch = Batch::new(
            Arc::from(vec![VarId(0)].into_boxed_slice()),
            vec![vec![
                Binding::Poisoned,
                Binding::lit(fluree_db_core::FlakeValue::Long(1), Sid::xsd_integer()),
            ]],
        )
        .unwrap();
        let mut join = count_join(vec![], vec![batch]);
        join.open(&ctx).await.unwrap();
        assert_eq!(join.drain_count(&ctx).await.unwrap(), Some(0));
        assert!(join.count_only.is_none());
        join.close();
    }

    #[tokio::test]
    async fn count_drain_checks_budgets_and_clears_mode_on_error() {
        use fluree_db_core::{QueryCancellation, QueryCancellationReason};
        let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
        let vars = crate::var_registry::VarRegistry::new();
        for cancelled in [false, true] {
            let cancellation = QueryCancellation::new();
            if cancelled {
                cancellation.cancel_with(QueryCancellationReason::Timeout);
            } else {
                cancellation.set_memory_limit(1);
                cancellation.record_alloc(2);
            }
            let ctx = ExecutionContext::new(&snapshot, &vars).with_cancellation(cancellation);
            let mut join = count_join(vec![], vec![]);
            join.open(&ctx).await.unwrap();
            let err = join.drain_count(&ctx).await.unwrap_err();
            if cancelled {
                assert!(matches!(err, QueryError::Cancelled { .. }), "{err:?}");
            } else {
                assert!(
                    matches!(err, QueryError::MemoryBudgetExceeded { .. }),
                    "{err:?}"
                );
            }
            assert!(join.count_only.is_none());
            join.close();
        }
        assert_eq!(checked_join_count(u64::MAX - 1, 1).unwrap(), u64::MAX);
        assert!(checked_join_count(u64::MAX, 1).is_err());
    }

    #[tokio::test]
    async fn grouped_drain_counts_remaining_rows_and_preserves_declined_input() {
        let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
        let vars = crate::var_registry::VarRegistry::new();
        let ctx = ExecutionContext::new(&snapshot, &vars);
        let mut join = count_join(vec![], vec![]).with_out_schema(Some(&[VarId(0)]));
        assert!(join
            .drain_grouped_count(&ctx, &[VarId(0)], &[])
            .await
            .unwrap()
            .is_none());
        join.open(&ctx).await.unwrap();
        join.batched_output.push_back(buffered_count_rows(&join, 2));
        let key = Binding::lit(fluree_db_core::FlakeValue::Long(1), Sid::xsd_integer());
        join.batched_output.push_back(
            Batch::new(
                join.combined_schema.clone(),
                vec![
                    vec![key.clone(), Binding::Unbound, key.clone()],
                    vec![Binding::Unbound; 3],
                ],
            )
            .unwrap(),
        );
        // A key introduced on the right or absent after projection must decline
        // without consuming even already-buffered output.
        assert!(join
            .drain_grouped_count(&ctx, &[VarId(1)], &[])
            .await
            .unwrap()
            .is_none());
        assert_eq!(join.next_batch(&ctx).await.unwrap().unwrap().len(), 2);
        let groups = join
            .drain_grouped_count(&ctx, &[VarId(0)], &[])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(groups.len(), 2);
        assert_eq!(
            groups
                .iter()
                .find(|g| g.keys == [key.clone()])
                .unwrap()
                .count,
            2
        );
        assert_eq!(
            groups
                .iter()
                .find(|g| g.keys == [Binding::Unbound])
                .unwrap()
                .count,
            1
        );
        assert!(join.grouped_count.is_none());
        assert!(join.next_batch(&ctx).await.unwrap().is_none());
        join.close();
        let mut join = count_join(vec![], vec![]);
        join.open(&ctx).await.unwrap();
        assert!(join
            .drain_grouped_count(&ctx, &[VarId(0)], &[])
            .await
            .unwrap()
            .unwrap()
            .is_empty());
        join.close();
    }

    #[tokio::test]
    async fn grouped_drain_checks_group_growth_and_cancellation() {
        use fluree_db_core::{QueryCancellation, QueryCancellationReason};
        let snapshot = fluree_db_core::LedgerSnapshot::genesis("test:main");
        let vars = crate::var_registry::VarRegistry::new();
        for cancelled in [false, true] {
            let cancellation = QueryCancellation::new();
            if cancelled {
                cancellation.cancel_with(QueryCancellationReason::Timeout);
            } else {
                cancellation.set_memory_limit(1);
            }
            let ctx = ExecutionContext::new(&snapshot, &vars).with_cancellation(cancellation);
            let mut join = count_join(vec![], vec![]);
            join.open(&ctx).await.unwrap();
            join.batched_output.push_back(buffered_count_rows(&join, 1));
            let err = join
                .drain_grouped_count(&ctx, &[VarId(0)], &[])
                .await
                .unwrap_err();
            if cancelled {
                assert!(matches!(err, QueryError::Cancelled { .. }), "{err:?}");
            } else {
                assert!(
                    matches!(err, QueryError::MemoryBudgetExceeded { .. }),
                    "{err:?}"
                );
                assert!(ctx.mem_used() >= crate::context::GROUP_EST_BYTES);
            }
            assert!(join.grouped_count.is_none());
            join.close();
        }
    }

    #[test]
    fn test_bind_instruction_creation() {
        // Left schema: [?s, ?name]
        let left_schema: Arc<[VarId]> = Arc::from(vec![VarId(0), VarId(1)].into_boxed_slice());

        // Right pattern: ?s :age ?age (shares ?s with left)
        let _right_pattern = TriplePattern::new(
            Ref::Var(VarId(0)), // ?s - shared
            Ref::Sid(Sid::new(100, "age")),
            Term::Var(VarId(2)), // ?age - new
        );

        // Create a mock left operator - we'll use this pattern to test bind instructions
        // For now, just verify the bind_instructions are built correctly
        let left_var_positions: std::collections::HashMap<VarId, usize> = left_schema
            .iter()
            .enumerate()
            .map(|(i, v)| (*v, i))
            .collect();

        // Check that ?s would be bound
        assert!(left_var_positions.contains_key(&VarId(0)));
        assert!(!left_var_positions.contains_key(&VarId(2))); // ?age not in left
    }

    #[test]
    fn test_combined_schema() {
        // Left: [?s]
        // Right: ?s :name ?name
        // Combined should be: [?s, ?name]

        let left_schema: Arc<[VarId]> = Arc::from(vec![VarId(0)].into_boxed_slice());
        let right_pattern = TriplePattern::new(
            Ref::Var(VarId(0)), // ?s - shared
            Ref::Sid(Sid::new(100, "name")),
            Term::Var(VarId(1)), // ?name - new
        );

        let left_var_positions: std::collections::HashMap<VarId, usize> = left_schema
            .iter()
            .enumerate()
            .map(|(i, v)| (*v, i))
            .collect();

        // Right pattern vars
        let right_vars = right_pattern.produced_vars();
        assert_eq!(right_vars, vec![VarId(0), VarId(1)]);

        // New vars (not in left)
        let new_vars: Vec<VarId> = right_vars
            .into_iter()
            .filter(|v| !left_var_positions.contains_key(v))
            .collect();
        assert_eq!(new_vars, vec![VarId(1)]);

        // Combined schema
        let mut combined = left_schema.to_vec();
        combined.extend(new_vars);
        assert_eq!(combined, vec![VarId(0), VarId(1)]);
    }

    #[test]
    fn test_batched_subject_join_remains_eligible_with_object_bounds() {
        let left_schema: Arc<[VarId]> = Arc::from(vec![VarId(0)].into_boxed_slice());
        let right_pattern = TriplePattern::new(
            Ref::Var(VarId(0)),
            Ref::Sid(Sid::new(100, "date")),
            Term::Var(VarId(1)),
        );

        let left_var_positions: std::collections::HashMap<VarId, usize> = left_schema
            .iter()
            .enumerate()
            .map(|(i, v)| (*v, i))
            .collect();
        let bind_instructions = vec![BindInstruction {
            position: PatternPosition::Subject,
            left_col: *left_var_positions.get(&VarId(0)).unwrap(),
        }];

        assert!(is_batched_eligible(&bind_instructions, &right_pattern,));
    }

    #[test]
    fn test_unify_instructions() {
        // Left: [?s, ?name]
        // Right: ?s :age ?age (only ?s is shared)
        // Unify should check: ?s in left col 0 matches ?s in right col 0

        let left_schema: Arc<[VarId]> = Arc::from(vec![VarId(0), VarId(1)].into_boxed_slice());
        let right_pattern = TriplePattern::new(
            Ref::Var(VarId(0)), // ?s at right position 0
            Ref::Sid(Sid::new(100, "age")),
            Term::Var(VarId(2)), // ?age at right position 1
        );

        let left_var_positions: std::collections::HashMap<VarId, usize> = left_schema
            .iter()
            .enumerate()
            .map(|(i, v)| (*v, i))
            .collect();

        // Build unify instructions
        let mut unify_instructions = Vec::new();
        for var in right_pattern.produced_vars() {
            if let Some(&left_col) = left_var_positions.get(&var) {
                let right_vars = right_pattern.produced_vars();
                if let Some(right_idx) = right_vars.iter().position(|v| *v == var) {
                    unify_instructions.push(UnifyInstruction {
                        left_col,
                        right_col: right_idx,
                    });
                }
            }
        }

        // Should have one unify instruction for ?s
        assert_eq!(unify_instructions.len(), 1);
        assert_eq!(unify_instructions[0].left_col, 0); // ?s is col 0 in left
        assert_eq!(unify_instructions[0].right_col, 0); // ?s is col 0 in right pattern output
    }

    #[test]
    fn test_has_poisoned_binding() {
        use fluree_db_core::FlakeValue;

        // Create a simple operator setup
        let left_schema: Arc<[VarId]> = Arc::from(vec![VarId(0), VarId(1)].into_boxed_slice());
        let right_pattern = TriplePattern::new(
            Ref::Var(VarId(0)),
            Ref::Sid(Sid::new(100, "age")),
            Term::Var(VarId(2)),
        );

        // Create a mock operator
        struct MockOp;
        #[async_trait]
        impl Operator for MockOp {
            fn schema(&self) -> &[VarId] {
                &[]
            }
            async fn open(&mut self, _: &ExecutionContext<'_>) -> Result<()> {
                Ok(())
            }
            async fn next_batch(&mut self, _: &ExecutionContext<'_>) -> Result<Option<Batch>> {
                Ok(None)
            }
            fn close(&mut self) {}
        }

        let join = NestedLoopJoinOperator::new(
            Box::new(MockOp),
            left_schema.clone(),
            right_pattern,
            None, // No object bounds
            Vec::new(),
            EmitMask::ALL,
            crate::temporal_mode::TemporalMode::Current,
        );

        // Create a batch with one row that has Poisoned in position 0 (used for binding)
        let columns_poisoned = vec![
            vec![Binding::Poisoned],
            vec![Binding::lit(
                FlakeValue::String("Alice".to_string()),
                Sid::new(2, "string"),
            )],
        ];
        let batch_poisoned = Batch::new(left_schema.clone(), columns_poisoned).unwrap();

        // Row 0 has Poisoned in position 0, which is used for subject binding
        assert!(join.has_poisoned_binding(&batch_poisoned, 0));

        // Create a batch with one row that has NO Poisoned bindings
        let columns_normal = vec![
            vec![Binding::sid(Sid::new(1, "alice"))],
            vec![Binding::lit(
                FlakeValue::String("Alice".to_string()),
                Sid::new(2, "string"),
            )],
        ];
        let batch_normal = Batch::new(left_schema.clone(), columns_normal).unwrap();

        // Row 0 has no Poisoned bindings
        assert!(!join.has_poisoned_binding(&batch_normal, 0));

        // Create a batch where Poisoned is in position 1 (NOT used for binding)
        let columns_poisoned_unused = vec![
            vec![Binding::sid(Sid::new(1, "alice"))],
            vec![Binding::Poisoned], // This is in position 1, not used for binding ?s
        ];
        let batch_poisoned_unused = Batch::new(left_schema, columns_poisoned_unused).unwrap();

        // Row 0 has Poisoned in position 1, but position 1 is not used for binding
        // (only position 0 is used for ?s)
        assert!(!join.has_poisoned_binding(&batch_poisoned_unused, 0));
    }

    /// Verify that shared vars at Object position with Lit bindings are substituted,
    /// not unified. This tests that the join correctly handles the case where a
    /// shared var is substituted into the pattern rather than requiring unification.
    ///
    /// When ?v is at Object position and has a Lit binding, it gets substituted
    /// into the pattern as a constant. The right scan then only outputs the
    /// remaining variables (?x in this case), and no unification check is needed.
    #[tokio::test]
    async fn test_join_substituted_var_no_unification() {
        use crate::context::ExecutionContext;
        use crate::var_registry::VarRegistry;
        use fluree_db_core::{FlakeValue, LedgerSnapshot};

        // Minimal context (db is unused here; only batch_size matters).
        let snapshot = LedgerSnapshot::genesis("test:main");
        let mut vars = VarRegistry::new();
        let x = vars.get_or_insert("?x"); // VarId(0)
        let v = vars.get_or_insert("?v"); // VarId(1)
        let ctx = ExecutionContext::new(&snapshot, &vars);

        // Left schema: [?v]
        let left_schema: Arc<[VarId]> = Arc::from(vec![v].into_boxed_slice());
        // Right pattern: ?x p ?v (shared ?v at Object position)
        let right_pattern =
            TriplePattern::new(Ref::Var(x), Ref::Sid(Sid::new(100, "p")), Term::Var(v));

        // Mock left operator (unused; we inject batches directly into join state).
        struct MockOp;
        #[async_trait]
        impl Operator for MockOp {
            fn schema(&self) -> &[VarId] {
                &[]
            }
            async fn open(&mut self, _: &ExecutionContext<'_>) -> Result<()> {
                Ok(())
            }
            async fn next_batch(&mut self, _: &ExecutionContext<'_>) -> Result<Option<Batch>> {
                Ok(None)
            }
            fn close(&mut self) {}
        }

        let mut join = NestedLoopJoinOperator::new(
            Box::new(MockOp),
            left_schema.clone(),
            right_pattern,
            None, // No object bounds
            Vec::new(),
            EmitMask::ALL,
            crate::temporal_mode::TemporalMode::Current,
        );

        // Left batch: ?v = 1
        let left_batch = Batch::new(
            left_schema,
            vec![vec![Binding::lit(FlakeValue::Long(1), Sid::new(2, "long"))]],
        )
        .unwrap();

        // Right batch from scan would only have ?x (since ?v was substituted)
        // The scan would have pattern: ?x p 1 (the literal value)
        let right_schema: Arc<[VarId]> = Arc::from(vec![x].into_boxed_slice());
        let right_batch = Batch::new(
            right_schema,
            vec![vec![Binding::lit(
                FlakeValue::Long(10),
                Sid::new(2, "long"),
            )]],
        )
        .unwrap();

        join.stored_left_batches.push(Arc::new(left_batch));
        join.pending_output
            .push_back((BatchRef::Stored(0), 0, right_batch));

        // Should produce output since no unification check is needed
        let out = join.build_output_batch(&ctx).await.unwrap();
        assert!(
            out.is_some(),
            "Expected output when var is substituted (no unification)"
        );
        let batch = out.unwrap();
        assert_eq!(batch.len(), 1);
        // Output schema is [?v, ?x] (left vars + new right vars)
        assert_eq!(batch.schema(), &[v, x]);
    }

    /// A filter that rejects every match of a bound-object flush builds no
    /// row to return at, so the row builder checks for cancellation itself.
    #[test]
    fn object_probe_row_builder_checks_cancellation_between_rejected_matches() {
        use fluree_db_core::{
            FlakeValue, LedgerSnapshot, QueryCancellation, QueryCancellationReason,
        };

        let snapshot = LedgerSnapshot::genesis("test:main");
        let mut vars = crate::var_registry::VarRegistry::new();
        let x = vars.get_or_insert("?x");
        let v = vars.get_or_insert("?v");
        let left_schema: Arc<[VarId]> = Arc::from(vec![v].into_boxed_slice());
        let left_batch =
            Batch::new(left_schema.clone(), vec![vec![Binding::encoded_sid(1)]]).unwrap();

        // One left row whose object matched two strides of subjects.
        let pending_join = || {
            let mut join = NestedLoopJoinOperator::new(
                Box::new(crate::seed::BatchReplayOperator::new(
                    left_schema.clone(),
                    vec![],
                )),
                left_schema.clone(),
                TriplePattern::new(Ref::Var(x), Ref::Sid(Sid::new(100, "p")), Term::Var(v)),
                None,
                vec![InlineOperator::Filter(
                    crate::eval::PreparedBoolExpression::new(crate::ir::Expression::Const(
                        FlakeValue::Boolean(false),
                    )),
                )],
                EmitMask::ALL,
                crate::temporal_mode::TemporalMode::Current,
            );
            join.stored_left_batches.push(Arc::new(left_batch.clone()));
            join.batched_accumulator.push((0, 0, (0, 1)));
            join.pending_object_emit = Some(PendingObjectEmit {
                matches: ObjectMatches::Encoded(vec![vec![7; 2 * OBJECT_PROBE_CANCEL_STRIDE]]),
                streamed: LazyFlags::default(),
                entry_list: vec![0],
                next_entry: 0,
                next_match: 0,
            });
            join
        };

        // The filter rejects them all: nothing is built and the flush ends.
        let ctx = ExecutionContext::new(&snapshot, &vars);
        let mut join = pending_join();
        assert!(matches!(
            join.next_object_probe_step(&ctx),
            Ok(ObjectProbeStep::Idle)
        ));
        assert!(join.pending_object_emit.is_none());

        let cancellation = QueryCancellation::new();
        cancellation.cancel_with(QueryCancellationReason::Timeout);
        let ctx = ExecutionContext::new(&snapshot, &vars).with_cancellation(cancellation);
        let mut join = pending_join();
        assert!(matches!(
            join.next_object_probe_step(&ctx),
            Err(QueryError::Cancelled { .. })
        ));
    }

    /// `compute_batched_overlay_mode` must decline under a non-root view policy,
    /// even on an overlay-free single graph where it otherwise returns `Clean`
    /// and lets the batched lane read raw leaflets (which never run per-leaf
    /// `filter_flakes` policy filtering). Pins the policy-before-overlay-free
    /// ordering directly: the integration tripwire
    /// (`policy_batched_join_lane_declines_index_only`) can't reach this line
    /// because current routing keeps such shapes off the join's batched lane.
    #[test]
    fn compute_batched_overlay_mode_declines_under_nonroot_policy() {
        use crate::context::ExecutionContext;
        use crate::policy::QueryPolicyEnforcer;
        use crate::var_registry::VarRegistry;
        use fluree_db_core::LedgerSnapshot;
        use fluree_db_policy::{PolicyContext, PolicySet, PolicyWrapper};
        use std::collections::HashMap;

        struct MockOp;
        #[async_trait]
        impl Operator for MockOp {
            fn schema(&self) -> &[VarId] {
                &[]
            }
            async fn open(&mut self, _: &ExecutionContext<'_>) -> Result<()> {
                Ok(())
            }
            async fn next_batch(&mut self, _: &ExecutionContext<'_>) -> Result<Option<Batch>> {
                Ok(None)
            }
            fn close(&mut self) {}
        }

        // Batched-eligible subject-probe shape: ?s :age ?age (shared ?s).
        let left_schema: Arc<[VarId]> = Arc::from(vec![VarId(0)].into_boxed_slice());
        let make_join = || {
            NestedLoopJoinOperator::new(
                Box::new(MockOp),
                left_schema.clone(),
                TriplePattern::new(
                    Ref::Var(VarId(0)),
                    Ref::Sid(Sid::new(100, "age")),
                    Term::Var(VarId(1)),
                ),
                None,
                Vec::new(),
                EmitMask::ALL,
                crate::temporal_mode::TemporalMode::Current,
            )
        };

        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();

        // Root / no policy on an overlay-free single graph => Clean (the batched
        // lane is permitted), establishing that policy is what flips the verdict.
        let join_root = make_join();
        let ctx_root = ExecutionContext::new(&snapshot, &vars);
        assert!(
            matches!(
                join_root.compute_batched_overlay_mode(&ctx_root).unwrap(),
                ProbeLanePlan::Clean
            ),
            "overlay-free single graph with no policy should permit the batched Clean lane"
        );

        // Non-root view policy that can touch the probed predicate => Decline
        // regardless of overlay-free state, so the join falls back to the
        // per-row scan path that applies filter_flakes. An empty view set under
        // a deny default hides every flake of the predicate, which the lanes
        // cannot short-circuit, so it declines too.
        let policed = |default_allow: bool| {
            let wrapper = PolicyWrapper::new(
                PolicySet::default(),
                PolicySet::default(),
                false, // root
                default_allow,
                HashMap::new(),
            );
            Arc::new(QueryPolicyEnforcer::new(Arc::new(PolicyContext::new(
                wrapper, None,
            ))))
        };
        let ctx_policy =
            ExecutionContext::new(&snapshot, &vars).with_policy_enforcer(policed(false));
        let join_policy = make_join();
        assert!(
            matches!(
                join_policy
                    .compute_batched_overlay_mode(&ctx_policy)
                    .unwrap(),
                ProbeLanePlan::Decline
            ),
            "a view policy that hides the probed predicate must decline the batched lane"
        );

        // Non-root view policy that provably cannot touch the probed predicate
        // (no rule covers it, default allows) => the lane stays on.
        let ctx_untouched =
            ExecutionContext::new(&snapshot, &vars).with_policy_enforcer(policed(true));
        let join_untouched = make_join();
        assert!(
            matches!(
                join_untouched
                    .compute_batched_overlay_mode(&ctx_untouched)
                    .unwrap(),
                ProbeLanePlan::Clean
            ),
            "a view policy that cannot touch the probed predicate must keep the batched lane"
        );
    }

    #[test]
    fn test_join_prefers_opst_for_prefix_filtered_right_scan() {
        let left_schema: Arc<[VarId]> = Arc::from(vec![VarId(0)].into_boxed_slice());
        let right_pattern = TriplePattern::new(
            Ref::Var(VarId(0)),
            Ref::Sid(Sid::new(100, "name")),
            Term::Var(VarId(1)),
        );

        struct MockOp;
        #[async_trait]
        impl Operator for MockOp {
            fn schema(&self) -> &[VarId] {
                &[]
            }
            async fn open(&mut self, _: &ExecutionContext<'_>) -> Result<()> {
                Ok(())
            }
            async fn next_batch(&mut self, _: &ExecutionContext<'_>) -> Result<Option<Batch>> {
                Ok(None)
            }
            fn close(&mut self) {}
        }

        let join = NestedLoopJoinOperator::new(
            Box::new(MockOp),
            left_schema,
            right_pattern,
            None,
            vec![InlineOperator::Filter(
                crate::eval::PreparedBoolExpression::new(crate::ir::Expression::call(
                    crate::ir::Function::StrStarts,
                    vec![
                        crate::ir::Expression::Var(VarId(1)),
                        crate::ir::Expression::Const(crate::ir::FlakeValue::String(
                            "Ali".to_string(),
                        )),
                    ],
                )),
            )],
            EmitMask::ALL,
            crate::temporal_mode::TemporalMode::Current,
        );

        assert_eq!(join.right_index_hint, Some(IndexType::Opst));
        assert_eq!(join.right_scan_inline_ops.len(), 1);
        assert!(join.inline_ops.is_empty());
    }

    #[test]
    fn batched_existence_admits_id_typed_ref_constants_only() {
        use fluree_db_core::{DatatypeConstraint, FlakeValue};
        let bound_subject = vec![BindInstruction {
            position: PatternPosition::Subject,
            left_col: 0,
        }];
        let id_dt = fluree_db_core::edge::id_datatype_sid();
        let mut reifies_pred = TriplePattern::new(
            Ref::Var(VarId(0)),
            Ref::Sid(Sid::new(7, "reifiesPredicate")),
            Term::Sid(Sid::new(100, "TREATS")),
        );
        // The `@id` tag an f:reifies* chain puts on a ref constant is
        // already what the ref-only probe comparison enforces.
        reifies_pred.dtc = Some(DatatypeConstraint::Explicit(id_dt.clone()));
        assert!(is_batched_subject_exists_eligible(
            &bound_subject,
            &reifies_pred
        ));

        // Any other explicit datatype still needs the per-row scan's filter.
        let mut typed_literal = reifies_pred.clone();
        typed_literal.o = Term::Value(FlakeValue::Long(1));
        typed_literal.dtc = Some(DatatypeConstraint::Explicit(Sid::new(
            fluree_vocab::namespaces::XSD,
            "integer",
        )));
        assert!(!is_batched_subject_exists_eligible(
            &bound_subject,
            &typed_literal
        ));

        // An `@id` tag on a literal constant is not a ref comparison.
        let mut id_tagged_literal = reifies_pred.clone();
        id_tagged_literal.o = Term::Value(FlakeValue::Long(1));
        assert!(!is_batched_subject_exists_eligible(
            &bound_subject,
            &id_tagged_literal
        ));
    }

    #[test]
    fn test_join_enables_batched_subject_existence_for_fixed_object() {
        let left_schema: Arc<[VarId]> = Arc::from(vec![VarId(0)].into_boxed_slice());
        let right_pattern = TriplePattern::new(
            Ref::Var(VarId(0)),
            Ref::Sid(Sid::new(100, "type")),
            Term::Sid(Sid::new(101, "Person")),
        );

        struct MockOp;
        #[async_trait]
        impl Operator for MockOp {
            fn schema(&self) -> &[VarId] {
                &[]
            }
            async fn open(&mut self, _: &ExecutionContext<'_>) -> Result<()> {
                Ok(())
            }
            async fn next_batch(&mut self, _: &ExecutionContext<'_>) -> Result<Option<Batch>> {
                Ok(None)
            }
            fn close(&mut self) {}
        }

        let join = NestedLoopJoinOperator::new(
            Box::new(MockOp),
            left_schema,
            right_pattern,
            None,
            Vec::new(),
            EmitMask {
                s: false,
                p: false,
                o: false,
            },
            crate::temporal_mode::TemporalMode::Current,
        );

        assert!(!join.batched_eligible);
        assert!(!join.batched_object_eligible);
        assert!(join.batched_exists_eligible);
        assert!(!join.batched_pair_eligible);
        assert_eq!(join.subject_left_col, Some(0));
        assert!(join.object_left_col.is_none());
        assert!(join.right_new_vars.is_empty());
    }

    #[test]
    fn test_join_enables_batched_pair_only_with_both_ends_bound() {
        struct MockOp;
        #[async_trait]
        impl Operator for MockOp {
            fn schema(&self) -> &[VarId] {
                &[]
            }
            async fn open(&mut self, _: &ExecutionContext<'_>) -> Result<()> {
                Ok(())
            }
            async fn next_batch(&mut self, _: &ExecutionContext<'_>) -> Result<Option<Batch>> {
                Ok(None)
            }
            fn close(&mut self) {}
        }
        let join = |left: Vec<VarId>, s: VarId, o: VarId, bounds: Option<ObjectBounds>| {
            NestedLoopJoinOperator::new(
                Box::new(MockOp),
                Arc::from(left.into_boxed_slice()),
                TriplePattern::new(
                    Ref::Var(s),
                    Ref::Sid(Sid::new(100, "takesCourse")),
                    Term::Var(o),
                ),
                bounds,
                Vec::new(),
                EmitMask::ALL,
                crate::temporal_mode::TemporalMode::Current,
            )
        };

        let closing = join(vec![VarId(0), VarId(1), VarId(2)], VarId(0), VarId(2), None);
        assert!(closing.batched_pair_eligible);
        assert!(!closing.batched_eligible);
        assert!(!closing.batched_object_eligible);
        assert!(!closing.batched_exists_eligible);
        assert_eq!(closing.subject_left_col, Some(0));
        assert_eq!(closing.object_left_col, Some(2));
        assert!(closing.right_new_vars.is_empty());

        let self_loop = join(vec![VarId(0)], VarId(0), VarId(0), None);
        assert!(self_loop.batched_pair_eligible);
        assert_eq!(self_loop.subject_left_col, Some(0));
        assert_eq!(self_loop.object_left_col, Some(0));

        let object_free = join(vec![VarId(0)], VarId(0), VarId(1), None);
        assert!(!object_free.batched_pair_eligible);
        assert!(object_free.batched_eligible);

        let bounded = join(
            vec![VarId(0), VarId(1)],
            VarId(0),
            VarId(1),
            Some(ObjectBounds::new()),
        );
        assert!(!bounded.batched_pair_eligible);

        let listed = join(vec![VarId(0), VarId(1)], VarId(0), VarId(1), None).hiding_list_members();
        assert!(!listed.batched_pair_eligible);
    }

    #[test]
    fn test_join_keeps_mixed_left_right_filter_post_join() {
        let left_schema: Arc<[VarId]> = Arc::from(vec![VarId(0)].into_boxed_slice());
        let right_pattern = TriplePattern::new(
            Ref::Var(VarId(0)),
            Ref::Sid(Sid::new(100, "name")),
            Term::Var(VarId(1)),
        );

        struct MockOp;
        #[async_trait]
        impl Operator for MockOp {
            fn schema(&self) -> &[VarId] {
                &[]
            }
            async fn open(&mut self, _: &ExecutionContext<'_>) -> Result<()> {
                Ok(())
            }
            async fn next_batch(&mut self, _: &ExecutionContext<'_>) -> Result<Option<Batch>> {
                Ok(None)
            }
            fn close(&mut self) {}
        }

        let join = NestedLoopJoinOperator::new(
            Box::new(MockOp),
            left_schema,
            right_pattern,
            None,
            vec![InlineOperator::Filter(
                crate::eval::PreparedBoolExpression::new(crate::ir::Expression::eq(
                    crate::ir::Expression::Var(VarId(0)),
                    crate::ir::Expression::Var(VarId(1)),
                )),
            )],
            EmitMask::ALL,
            crate::temporal_mode::TemporalMode::Current,
        );

        assert!(join.right_scan_inline_ops.is_empty());
        assert_eq!(join.inline_ops.len(), 1);
    }

    /// Verify join produces correct output when unification IS needed.
    ///
    /// This tests a scenario where a shared variable is NOT substituted:
    /// - ?v appears in left schema
    /// - ?v appears at Subject position in right pattern
    /// - But left binding is Lit (not Sid), so substitution doesn't happen
    /// - Variable remains in right pattern, right scan outputs it
    /// - Unification check is needed
    ///
    /// However, since Subject position only substitutes Sid bindings, if the
    /// left binding is Lit, the scan will look for subject=?v (unbound) which
    /// returns ALL subjects. The unification then filters to matching values.
    ///
    /// Actually, the current implementation skips unify_instructions for ALL
    /// vars with bind_instructions, even if substitution might not happen.
    /// This test verifies the behavior when a shared var is at Subject position
    /// but has a Lit binding - currently this scenario isn't expected in practice
    /// because we typically have Sid bindings for Subject/Predicate joins.
    #[tokio::test]
    async fn test_join_multiple_new_vars() {
        use crate::context::ExecutionContext;
        use crate::var_registry::VarRegistry;
        use fluree_db_core::{FlakeValue, LedgerSnapshot};

        let snapshot = LedgerSnapshot::genesis("test:main");
        let mut vars = VarRegistry::new();
        let s = vars.get_or_insert("?s"); // VarId(0)
        let x = vars.get_or_insert("?x"); // VarId(1)
        let y = vars.get_or_insert("?y"); // VarId(2)
        let ctx = ExecutionContext::new(&snapshot, &vars);

        // Left schema: [?s] - a Sid (e.g., from VALUES or prior scan)
        let left_schema: Arc<[VarId]> = Arc::from(vec![s].into_boxed_slice());
        // Right pattern: ?s p ?x with separate object ?y
        // Actually let's test: ?x p ?y where neither is in left schema
        let right_pattern =
            TriplePattern::new(Ref::Var(x), Ref::Sid(Sid::new(100, "p")), Term::Var(y));

        struct MockOp;
        #[async_trait]
        impl Operator for MockOp {
            fn schema(&self) -> &[VarId] {
                &[]
            }
            async fn open(&mut self, _: &ExecutionContext<'_>) -> Result<()> {
                Ok(())
            }
            async fn next_batch(&mut self, _: &ExecutionContext<'_>) -> Result<Option<Batch>> {
                Ok(None)
            }
            fn close(&mut self) {}
        }

        let mut join = NestedLoopJoinOperator::new(
            Box::new(MockOp),
            left_schema.clone(),
            right_pattern,
            None, // No object bounds
            Vec::new(),
            EmitMask::ALL,
            crate::temporal_mode::TemporalMode::Current,
        );

        // Left batch: ?s = some:subject (a Sid)
        let left_batch = Batch::new(
            left_schema,
            vec![vec![Binding::sid(Sid::new(1, "some:subject"))]],
        )
        .unwrap();

        // Right batch: ?x = some:other, ?y = 42
        let right_schema: Arc<[VarId]> = Arc::from(vec![x, y].into_boxed_slice());
        let right_batch = Batch::new(
            right_schema,
            vec![
                vec![Binding::sid(Sid::new(1, "some:other"))],
                vec![Binding::lit(FlakeValue::Long(42), Sid::new(2, "long"))],
            ],
        )
        .unwrap();

        join.stored_left_batches.push(Arc::new(left_batch));
        join.pending_output
            .push_back((BatchRef::Stored(0), 0, right_batch));

        let out = join
            .build_output_batch(&ctx)
            .await
            .unwrap()
            .expect("Expected output batch");

        assert_eq!(out.len(), 1);
        // Combined schema: left [?s] + new right vars [?x, ?y]
        assert_eq!(out.schema(), &[s, x, y]);
    }
}
