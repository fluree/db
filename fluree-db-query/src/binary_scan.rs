//! Binary scan operator — turns `ColumnBatch` rows into `Binding` values.
//!
//! - Uses `BinaryCursor` (leaflet-at-a-time columnar batches)
//! - Uses `o_type` for value dispatch
//! - Emits encoded bindings (`EncodedSid`/`EncodedPid`/`EncodedLit`) when the
//!   persisted index is authoritative. Under a novelty overlay subjects and
//!   IRI objects stay encoded (`EncodedSid`) and predicates and literals
//!   decode. Decodes everything for `eager_materialization` contexts, and
//!   when one variable fills two positions (`?x ?x ?o`, `?s ?x ?x`).

use fluree_db_binary_index::format::run_record::LIST_INDEX_NONE;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use async_trait::async_trait;
use fluree_db_binary_index::format::column_block::ColumnId;
use fluree_db_binary_index::read::column_types::ColumnSet;
use fluree_db_binary_index::{
    resolve_overlay_ops, sort_overlay_ops, sort_overlay_ops_stable, BinaryCursor, BinaryFilter,
    BinaryGraphView, BinaryIndexStore, CachedOverlaySegment, ColumnBatch, ColumnProjection,
    LeafletCache, OverlayOp,
};
use fluree_db_core::o_type::{DecodeKind, OType};
use fluree_db_core::range::range_with_overlay_tracked;
use fluree_db_core::range::resolve_current_flakes;
use fluree_db_core::subject_id::SubjectId;
use fluree_db_core::value_id::ObjKey;
use fluree_db_core::DatatypeConstraint;
use fluree_db_core::{
    Flake, FlakeMeta, FlakeValue, GraphId, IndexType, LedgerSnapshot, NoOverlay, ObjectBounds,
    OverlayProvider, RangeMatch, RangeOptions, RangeTest, RuntimePredicateId, RuntimeSmallDicts,
    Sid,
};

use crate::binding::{Batch, Binding};
use crate::context::ExecutionContext;
use crate::error::{QueryError, Result};
use crate::fast_path_common::{contiguous_id_range, subject_ref_to_s_id};
use crate::ir::triple::{Ref, Term, TriplePattern};
use crate::ir::{Expression, Function};
use crate::object_binding::{late_materialized_object_binding, materialized_object_binding};
use crate::operator::inline::{apply_inline, extend_schema, InlineOperator};
use crate::operator::{Operator, OperatorState, RowFact};
use crate::policy::QueryPolicyEnforcer;
use crate::sid_iri;
use crate::stats_cache::cached_stats_view_for_db;
use crate::var_registry::VarId;
use fluree_vocab::{namespaces, rdf_names, xsd_names};

// ============================================================================
// Shared types and utilities
// ============================================================================

use fluree_db_binary_index::format::run_record::RunSortOrder;
use fluree_db_binary_index::format::run_record_v2::RunRecordV2;

/// Fast-path site a correlated scan stamps when it has [`ResolvedIds`]:
/// `proceed` when it takes them, `gate_declined` when they are another
/// store's.
pub const CORRELATED_STORE_IDS_SITE: &str = "correlated store ids";

/// Store ids a correlated scan's bound subject and object already have.
///
/// A join or OPTIONAL binds a left row's store id into its pattern as the IRI
/// it decodes to, which the scan would otherwise look up again. These are
/// ids in the dictionary of the store `store_id` names, all of them
/// persisted (a novelty id takes the lookup), so a scan of any other store
/// ignores them. The pattern stays bound, so a path that reads the pattern
/// instead (range and policy fallbacks, history) is constrained as before.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ResolvedIds {
    pub(crate) store_id: u64,
    pub(crate) subject: Option<u64>,
    pub(crate) object: Option<u64>,
}

/// Mask indicating which triple components should be emitted as columns.
///
/// Used by plan-time optimizations to prune unused output columns.
#[derive(Debug, Clone, Copy)]
pub struct EmitMask {
    pub s: bool,
    pub p: bool,
    pub o: bool,
}

impl EmitMask {
    pub const ALL: EmitMask = EmitMask {
        s: true,
        p: true,
        o: true,
    };
}

/// Convert `IndexType` (query-layer) to `RunSortOrder` (binary-index-layer).
pub fn index_type_to_sort_order(index: IndexType) -> RunSortOrder {
    match index {
        IndexType::Spot => RunSortOrder::Spot,
        IndexType::Psot => RunSortOrder::Psot,
        IndexType::Post => RunSortOrder::Post,
        IndexType::Opst => RunSortOrder::Opst,
    }
}

/// Convert `RunSortOrder` (binary-index-layer) to `IndexType` (query-layer).
///
/// Inverse of [`index_type_to_sort_order`]. Used when building a per-predicate
/// overlay cursor in a given order to select the matching novelty overlay index
/// for `OverlayProvider::for_each_overlay_flake`.
pub fn sort_order_to_index_type(order: RunSortOrder) -> IndexType {
    match order.base() {
        RunSortOrder::Psot => IndexType::Psot,
        RunSortOrder::Post => IndexType::Post,
        RunSortOrder::Opst => IndexType::Opst,
        _ => IndexType::Spot,
    }
}

/// Build a schema vector from a triple pattern, respecting `EmitMask` pruning.
///
/// Returns `(schema, s_var_pos, p_var_pos, o_var_pos)` where positions are
/// indices into the schema if the corresponding variable is emitted.
pub fn schema_from_pattern_with_emit(
    pattern: &TriplePattern,
    emit: EmitMask,
) -> (Vec<VarId>, Option<usize>, Option<usize>, Option<usize>) {
    let mut schema = Vec::new();
    let mut s_pos = None;
    let mut p_pos = None;
    let mut o_pos = None;

    let mut find_or_push = |v: VarId| -> usize {
        if let Some(idx) = schema.iter().position(|x| *x == v) {
            idx
        } else {
            let idx = schema.len();
            schema.push(v);
            idx
        }
    };

    if emit.s {
        if let Ref::Var(v) = &pattern.s {
            s_pos = Some(find_or_push(*v));
        }
    }
    if emit.p {
        if let Ref::Var(v) = &pattern.p {
            p_pos = Some(find_or_push(*v));
        }
    }
    if emit.o {
        if let Term::Var(v) = &pattern.o {
            o_pos = Some(find_or_push(*v));
        }
    }

    (schema, s_pos, p_pos, o_pos)
}

#[inline]
fn expr_needs_t(expr: &Expression) -> bool {
    match expr {
        Expression::Var(_) | Expression::Const(_) => false,
        Expression::Call { func, args } => {
            matches!(func, Function::T) || args.iter().any(expr_needs_t)
        }
        Expression::Map(entries) => entries.iter().any(|(_, v)| expr_needs_t(v)),
        Expression::ListComprehension {
            list, filter, map, ..
        } => {
            expr_needs_t(list)
                || filter.as_deref().is_some_and(expr_needs_t)
                || map.as_deref().is_some_and(expr_needs_t)
        }
        Expression::Reduce {
            init, list, body, ..
        } => expr_needs_t(init) || expr_needs_t(list) || expr_needs_t(body),
        Expression::ListPredicate {
            list, predicate, ..
        } => expr_needs_t(list) || expr_needs_t(predicate),
        Expression::Member { target, .. } => expr_needs_t(target),
        Expression::PatternComprehension { projection, .. } => expr_needs_t(projection),
        Expression::Exists { .. } | Expression::Resolved(_) => false,
    }
}

#[inline]
fn inline_ops_need_t(ops: &[InlineOperator]) -> bool {
    ops.iter().any(|op| match op {
        InlineOperator::Filter(e) => expr_needs_t(e.expr()),
        InlineOperator::Bind { expr, .. } => expr_needs_t(expr),
    })
}

// ============================================================================
// BinaryScanOperator
// ============================================================================

/// The graphs a quad scan reads (see [`BinaryScanOperator::into_quad`]), with
/// the IRI each binds the graph variable to.
pub(crate) struct QuadGraphs {
    iris: rustc_hash::FxHashMap<GraphId, Arc<str>>,
}

impl QuadGraphs {
    pub(crate) fn new(iris: impl IntoIterator<Item = (GraphId, Arc<str>)>) -> Self {
        Self {
            iris: iris.into_iter().collect(),
        }
    }

    pub(crate) fn iri(&self, g_id: GraphId) -> Option<&Arc<str>> {
        self.iris.get(&g_id)
    }

    pub(crate) fn len(&self) -> usize {
        self.iris.len()
    }

    pub(crate) fn contains(&self, g_id: GraphId) -> bool {
        self.iris.contains_key(&g_id)
    }
}

struct QuadScan {
    graphs: Arc<QuadGraphs>,
}

/// Encoded form of the inner-subject and inner-object bounds on a term
/// variable (see `ObjectBounds::term_subject` / `term_object`).
#[derive(Debug, Clone, Copy)]
struct TermKeyFilter {
    s_id: Option<u64>,
    o: Option<(u16, u64)>,
}

/// Scan operator: streams leaflets from `BinaryCursor`, eagerly decoding
/// `ColumnBatch` rows into `Binding::Sid` / `Binding::Lit` values.
pub struct BinaryScanOperator {
    pattern: TriplePattern,
    /// The index this open scans; reset from `planned_index` on every open,
    /// then adjusted for the graph being read (see `open`).
    index: IndexType,
    /// The planner's index choice.
    planned_index: IndexType,
    /// Read the pooled tree across all its graphs, for
    /// [`Self::drain_probe_graphs`] (see [`Self::into_pool_probe`]).
    pool_probe: bool,
    /// Read the pooled tree across the graphs of a [`QuadGraphs`] and bind
    /// each row's graph (see [`Self::into_quad`]).
    quad: Option<QuadScan>,
    schema: Arc<[VarId]>,
    s_var_pos: Option<usize>,
    p_var_pos: Option<usize>,
    o_var_pos: Option<usize>,
    state: OperatorState,
    /// Set in `open()` from `ExecutionContext`.
    store: Option<Arc<BinaryIndexStore>>,
    g_id: GraphId,
    cursor: Option<BinaryCursor>,
    /// Cursors for the remaining object slices of a bare numeric bound
    /// object, drained in order after `cursor`.
    pending_cursors: VecDeque<BinaryCursor>,
    /// Persisted p_id → Sid table, shared from the store's per-instance cache.
    p_sids: Arc<[Sid]>,
    /// Novelty-only predicate overrides keyed by ephemeral p_id, populated
    /// during overlay translation (ephemeral ids sit above the persisted range).
    p_sids_ephemeral: HashMap<u32, Sid>,
    /// p_ids a variable-predicate scan hides (see `is_internal_predicate`).
    /// Empty for a bound predicate, under `include_system_facts`, and on
    /// ledgers without legacy annotation bundles.
    hidden_p_ids: Vec<u32>,
    /// Whether predicate is a variable (for internal predicate filtering).
    p_is_var: bool,
    /// Snapshot of `ExecutionContext::include_system_facts` taken at
    /// `open()` time. When `true`, both filter sites
    /// (`is_internal_predicate` on the binary cursor path and the
    /// `f:reifies*` skip in `flakes_to_bindings`) become no-ops so
    /// debug/inspection callers can see Fluree-system facts directly.
    include_system_facts: bool,
    /// Skip rows that are members of a compactly stored RDF list — rows with
    /// a list position. In SPARQL's view of lists (see
    /// [`crate::list_view`]) a member is not a value of its predicate; the
    /// list's owner edge and cells come from [`crate::list_view`] instead.
    hide_list_members: bool,
    inline_ops: Vec<InlineOperator>,
    /// Encoded pre-filters compiled from inline filter expressions.
    ///
    /// Evaluated on `(s_id, o_type, o_key)` before any value decoding.
    encoded_pre_filters: Vec<EncodedPreFilter>,
    /// The filters `encoded_pre_filters` were compiled from, for novelty rows
    /// the store cannot encode: those leave the scan decoded and never meet a
    /// check on the encoded object. Filled only when such rows exist.
    decoded_lane_filters: Vec<InlineOperator>,
    // Kept for: plan-time emit pruning and index override during query optimization.
    // Use when: planner emits BinaryScanOperator with pruned columns or forced index.
    #[expect(dead_code)]
    emit: EmitMask,
    #[expect(dead_code)]
    index_hint: Option<IndexType>,
    object_bounds: Option<ObjectBounds>,
    /// Set at open when a term-predicate bound became the POST seek range:
    /// the inclusive `o_key` interval every emitted row must fall in. The
    /// seek keys only narrow the leaflets read, so rows are checked against
    /// it in encoded form, without a decode.
    term_o_key_range: Option<(u64, u64)>,
    /// Set at open when a value bound became the POST seek range: the
    /// `o_type` it was encoded for and the inclusive `o_key` interval a row
    /// of that type must fall in. The seek keys only narrow the leaflets
    /// read, so the rows of a boundary leaflet are checked against it before
    /// any is decoded.
    value_o_key_range: Option<(u16, u64, u64)>,
    /// Set at open when the bounds constrain a term's inner subject or
    /// object and the store encodes them: every emitted term handle's
    /// dictionary key must match, checked without decoding the term.
    term_key_filter: Option<TermKeyFilter>,
    /// An `rdf:reifies` scan with a variable object yields only triple-term
    /// rows: the predicate is the link, and the write path admits no other
    /// object, so this only ever drops rows written before that rule.
    /// Checked on the encoded object type; it also narrows a POST seek to
    /// the term segment.
    term_only: bool,
    /// Bound object value, if the triple pattern's object is a constant.
    bound_o: Option<FlakeValue>,
    /// `bound_o` as its persisted `(o_type, o_key)` when it is an IRI the
    /// store resolves. Cursor rows are then matched by id, with no decode.
    bound_o_encoded: Option<(u16, u64)>,
    /// Pre-computed repeated-variable flags from the triple pattern.
    check_s_eq_o: bool,
    check_s_eq_p: bool,
    check_p_eq_o: bool,
    /// Range-scan fallback iterator (used when no binary store is attached).
    range_iter: Option<std::vec::IntoIter<Flake>>,
    /// The pattern's datatype in the scanned snapshot's namespace space, set by
    /// the range fallback: the flakes it reads carry that snapshot's codes,
    /// which a dataset member of another ledger may assign differently.
    range_dt: Option<Sid>,
    /// When a bound subject IRI cannot be translated to a persisted `s_id`,
    /// keep a widened base scan correct by checking the resolved subject IRI row-by-row.
    unresolved_bound_subject_iri: Option<Arc<str>>,
    /// Store ids the bound subject and object already have, from a
    /// correlated row; see [`ResolvedIds`].
    resolved: Option<ResolvedIds>,
    /// Temporal mode captured at planner-time. Drives the `op` field on
    /// emitted bindings, the `t` column projection, and the
    /// `RangeOptions::history_mode` pass-through to `range_with_overlay` in
    /// the genesis fallback path.
    ///
    /// Single-purpose: when `mode == History`, this operator is constructed
    /// only as the private inner of `BinaryHistoryScanOperator`. When
    /// `mode == Current`, it is constructed by `ScanDatasetBuilder` directly
    /// and emits current-state bindings without the `op` channel.
    mode: crate::temporal_mode::TemporalMode,
    /// The fact each row of the batch being built matched, when a union of
    /// graphs that deduplicates on fact identity armed recording
    /// ([`Operator::record_row_facts`]).
    row_facts: Option<Vec<RowFact>>,
}

/// The tag of `FILTER(LANG(?o) = "tag")`, either side order, for the object
/// variable `o_var`: the one shape that is a test of the object's language tag.
///
/// The tag must be non-empty. `LANG(?o) = ""` holds for every literal without
/// a tag (and, in JSON-LD, for an IRI), so no tag stands for it. `!=`, `<`,
/// `langMatches`, `STRSTARTS` or any other function of `LANG(?o)` and a
/// string is not a tag equality either. Every place that turns this filter
/// into a check on the encoded object goes through here.
pub(crate) fn lang_tag_equality(expr: &Expression, o_var: VarId) -> Option<&str> {
    let Expression::Call {
        func: Function::Eq,
        args,
    } = expr
    else {
        return None;
    };
    let [a, b] = args.as_slice() else {
        return None;
    };
    let is_lang_o = |e: &Expression| match e {
        Expression::Call {
            func: Function::Lang { .. },
            args,
        } => matches!(args.as_slice(), [Expression::Var(v)] if *v == o_var),
        _ => false,
    };
    let tag = match (a, b) {
        (lang, Expression::Const(FlakeValue::String(tag))) if is_lang_o(lang) => tag,
        (Expression::Const(FlakeValue::String(tag)), lang) if is_lang_o(lang) => tag,
        _ => return None,
    };
    (!tag.is_empty()).then_some(tag.as_str())
}

/// A filter that can be evaluated on encoded index columns (no term decoding).
#[derive(Clone, Debug)]
pub(crate) enum EncodedPreFilter {
    /// `FILTER(LANG(?o) = "<tag>")` for the object var `?o` in this scan.
    LangEqualsOType { required_otype: u16 },
    /// `FILTER(ISBLANK(?o))` for the object var `?o` in this scan.
    ///
    /// Blank nodes are currently encoded as `OType::IRI_REF` with a `sid64` whose
    /// `SubjectId.ns_code == namespaces::BLANK_NODE` (not as `OType::BLANK_NODE`).
    ObjectIsBlankNode,
    /// `FILTER(?s = ?o)` where `?o` is a REF (IRI or bnode) and equals the subject id.
    SubjectEqObjectRef,
    /// `FILTER(?s != ?o)` under two-valued logic: false only when both sides are comparable+equal.
    SubjectNeObjectRef,
    /// `FILTER(STRSTARTS(?o, "..."))` or anchored literal `REGEX(?o, "^...")`
    /// on dictionary-backed string objects.
    ObjectStringPrefix { id_ranges: Arc<[(u32, u32)]> },
}

impl EncodedPreFilter {
    #[inline]
    pub(crate) fn eval_row(&self, s_id: u64, o_type: u16, o_key: u64) -> bool {
        match self {
            EncodedPreFilter::LangEqualsOType { required_otype } => o_type == *required_otype,
            EncodedPreFilter::ObjectIsBlankNode => {
                if o_type != fluree_db_core::o_type::OType::IRI_REF.as_u16() {
                    return false;
                }
                fluree_db_core::subject_id::SubjectId::from_u64(o_key).ns_code()
                    == fluree_vocab::namespaces::BLANK_NODE
            }
            EncodedPreFilter::SubjectEqObjectRef => {
                let is_ref = o_type == fluree_db_core::o_type::OType::IRI_REF.as_u16()
                    || o_type == fluree_db_core::o_type::OType::BLANK_NODE.as_u16();
                is_ref && s_id == o_key
            }
            EncodedPreFilter::SubjectNeObjectRef => {
                let is_ref = o_type == fluree_db_core::o_type::OType::IRI_REF.as_u16()
                    || o_type == fluree_db_core::o_type::OType::BLANK_NODE.as_u16();
                !(is_ref && s_id == o_key)
            }
            EncodedPreFilter::ObjectStringPrefix { id_ranges } => {
                // Other string-keyed types (`xsd:anyURI`, `xsd:token`, ...)
                // share the dictionary but `STRSTARTS` does not read them.
                if !OType::from_u16(o_type).is_string_dict_text() {
                    return false;
                }
                let Ok(str_id) = u32::try_from(o_key) else {
                    return false;
                };
                range_contains(id_ranges, str_id)
            }
        }
    }
}

/// Whether every row of `p_id` in graph `g_id` — persisted and overlay —
/// provably carries object type `ot16`.
///
/// Base side: every non-empty leaflet in the predicate's POST range must be
/// `o_type_const == ot16` (directory-only reads). Below the index's `t` a
/// leaflet's history can hold a type its rows no longer do, so a leaflet the
/// read replays has no constant to prove by and declines. Overlay side: when
/// live novelty exists, every translated overlay op for the predicate must
/// carry `ot16`; an untranslatable overlay declines. Used to prove that an
/// equality value seek cannot miss a differently-typed representation of the
/// same number.
fn predicate_otype_uniform(
    ctx: &ExecutionContext<'_>,
    store: &BinaryIndexStore,
    g_id: GraphId,
    p_id: u32,
    ot16: u16,
) -> Result<bool> {
    let replay_to = (ctx.to_t < store.max_t()).then_some(ctx.to_t);
    for leaf_entry in crate::fast_path_common::leaf_entries_for_predicate(
        store,
        g_id,
        fluree_db_binary_index::format::run_record::RunSortOrder::Post,
        p_id,
    ) {
        let dir = store
            .open_leaf_dir(&leaf_entry.leaf_cid)
            .map_err(|e| QueryError::Internal(format!("leaf dir open: {e}")))?;
        for entry in &dir.entries {
            let replays = entry.replays_history(replay_to);
            if (entry.row_count == 0 && !replays) || entry.p_const != Some(p_id) {
                continue;
            }
            if entry.o_type_const_for(replays) != Some(ot16) {
                return Ok(false);
            }
        }
    }
    predicate_novelty_all_of_type(ctx, store, g_id, p_id, ot16)
}

/// Whether every novelty op of `p_id` in `g_id` carries `ot16`: true with
/// none, false when they can't be read.
fn predicate_novelty_all_of_type(
    ctx: &ExecutionContext<'_>,
    store: &BinaryIndexStore,
    g_id: GraphId,
    p_id: u32,
    ot16: u16,
) -> Result<bool> {
    if !crate::fast_path_common::graph_has_novelty(ctx, g_id) {
        return Ok(true);
    }
    // The shared ops cache keys on the context's own store.
    let (Some(pred_sid), Some(store_arc)) = (store.predicate_sid(p_id), ctx.binary_store.as_ref())
    else {
        return Ok(false);
    };
    let Some(ops) = crate::fast_path_common::cached_overlay_ops(
        ctx,
        store_arc,
        g_id,
        fluree_db_binary_index::format::run_record::RunSortOrder::Post,
        &pred_sid,
    )?
    else {
        return Ok(false);
    };
    // One predicate's ops in POST order lead with the type.
    let uniform = [ops.first(), ops.last()]
        .into_iter()
        .flatten()
        .all(|op| op.o_type == ot16);
    Ok(uniform)
}

pub(crate) fn compile_encoded_pre_filters_and_prune_inline_ops(
    inline_ops: &[InlineOperator],
    pattern: &TriplePattern,
    store: &BinaryIndexStore,
    allow_string_prefix_pushdown: bool,
) -> (Vec<EncodedPreFilter>, Vec<InlineOperator>, Vec<usize>) {
    use crate::ir::{Expression, Function};

    let obj_var = match &pattern.o {
        Term::Var(v) => Some(*v),
        _ => None,
    };
    let subj_var = match &pattern.s {
        Ref::Var(v) => Some(*v),
        _ => None,
    };

    let mut out = Vec::new();
    let mut pruned = Vec::with_capacity(inline_ops.len());
    // Positions in `inline_ops` of the filters compiled into `out`.
    let mut compiled = Vec::new();
    for (position, op) in inline_ops.iter().enumerate() {
        let InlineOperator::Filter(expr) = op else {
            pruned.push(op.clone());
            continue;
        };
        let Expression::Call { func, args } = expr.expr() else {
            pruned.push(op.clone());
            continue;
        };
        if allow_string_prefix_pushdown {
            if let Some(prefix) =
                extract_object_string_prefix(expr.expr(), obj_var, pattern.dtc.as_ref())
            {
                match build_prefix_id_ranges(store, prefix.as_ref()) {
                    Ok(id_ranges) => {
                        out.push(EncodedPreFilter::ObjectStringPrefix { id_ranges });
                        compiled.push(position);
                        continue;
                    }
                    Err(_) => {
                        pruned.push(op.clone());
                        continue;
                    }
                }
            }
        }
        if args.len() == 1 {
            // FILTER(ISBLANK(?o))
            if *func == Function::IsBlank {
                if let (Some(ov), Expression::Var(v)) = (obj_var, &args[0]) {
                    if *v == ov {
                        out.push(EncodedPreFilter::ObjectIsBlankNode);
                        compiled.push(position);
                        continue;
                    }
                }
            }
            pruned.push(op.clone());
            continue;
        }
        if args.len() != 2 {
            pruned.push(op.clone());
            continue;
        }

        // FILTER(LANG(?o) = "en")  (either side order).
        if let Some(tag) = obj_var.and_then(|ov| lang_tag_equality(expr.expr(), ov)) {
            if let Some(lang_id) = store.resolve_lang_id(tag) {
                let required_otype = fluree_db_core::o_type::OType::lang_string(lang_id).as_u16();
                out.push(EncodedPreFilter::LangEqualsOType { required_otype });
                compiled.push(position);
                continue;
            }
            pruned.push(op.clone());
            continue;
        }

        // FILTER(?s = ?o) / FILTER(?s != ?o) (either side order)
        let (Some(sv), Some(ov)) = (subj_var, obj_var) else {
            pruned.push(op.clone());
            continue;
        };
        let is_s = |e: &Expression| matches!(e, Expression::Var(v) if *v == sv);
        let is_o = |e: &Expression| matches!(e, Expression::Var(v) if *v == ov);
        if !(is_s(&args[0]) && is_o(&args[1]) || is_o(&args[0]) && is_s(&args[1])) {
            pruned.push(op.clone());
            continue;
        }
        match func {
            Function::Eq => out.push(EncodedPreFilter::SubjectEqObjectRef),
            Function::Ne => out.push(EncodedPreFilter::SubjectNeObjectRef),
            _ => {
                pruned.push(op.clone());
                continue;
            }
        }
        compiled.push(position);
    }
    (out, pruned, compiled)
}

fn string_literal_str_wrapper_safe(dtc: Option<&DatatypeConstraint>) -> bool {
    match dtc {
        Some(DatatypeConstraint::LangTag(_)) => true,
        Some(DatatypeConstraint::Explicit(dt)) => {
            (dt.namespace_code == namespaces::XSD && dt.name_str() == xsd_names::STRING)
                || (dt.namespace_code == namespaces::RDF && dt.name_str() == rdf_names::LANG_STRING)
        }
        None => false,
    }
}

fn object_prefix_input_matches(expr: &Expression, obj_var: VarId, allow_str_wrapper: bool) -> bool {
    match expr {
        Expression::Var(v) => *v == obj_var,
        Expression::Call { func, args }
            if allow_str_wrapper
                && *func == Function::Str
                && args.len() == 1
                && matches!(&args[0], Expression::Var(v) if *v == obj_var) =>
        {
            true
        }
        _ => false,
    }
}

fn extract_object_string_prefix(
    expr: &Expression,
    obj_var: Option<VarId>,
    pattern_dtc: Option<&DatatypeConstraint>,
) -> Option<Arc<str>> {
    use crate::ir::{FlakeValue, Function};

    let ov = obj_var?;
    let allow_str_wrapper = string_literal_str_wrapper_safe(pattern_dtc);
    let is_object_input = |e: &Expression| object_prefix_input_matches(e, ov, allow_str_wrapper);

    match expr {
        Expression::Call { func, args } if *func == Function::StrStarts && args.len() == 2 => {
            if !is_object_input(&args[0]) {
                return None;
            }
            let Expression::Const(FlakeValue::String(prefix)) = &args[1] else {
                return None;
            };
            (!prefix.is_empty()).then(|| Arc::from(prefix.as_str()))
        }
        Expression::Call { func, args } if *func == Function::Regex => {
            if args.len() != 2 && args.len() != 3 {
                return None;
            }
            if !is_object_input(&args[0]) {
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
        _ => None,
    }
}

pub(crate) fn preferred_index_hint_for_prefix_filters(
    pattern: &TriplePattern,
    inline_ops: &[InlineOperator],
) -> Option<IndexType> {
    if !pattern.p_bound() || pattern.s_bound() {
        return None;
    }
    let Term::Var(ov) = &pattern.o else {
        return None;
    };
    let obj_var = Some(*ov);

    inline_ops
        .iter()
        .any(|op| match op {
            InlineOperator::Filter(expr) => {
                extract_object_string_prefix(expr.expr(), obj_var, pattern.dtc.as_ref()).is_some()
            }
            InlineOperator::Bind { .. } => false,
        })
        .then_some(IndexType::Opst)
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

fn build_prefix_id_ranges(
    store: &BinaryIndexStore,
    prefix: &str,
) -> std::io::Result<Arc<[(u32, u32)]>> {
    let ids = store.find_strings_by_prefix(prefix)?;
    if ids.is_empty() {
        return Ok(Arc::from(Vec::<(u32, u32)>::new()));
    }
    let ranges = contiguous_id_range(&ids).map_err(|e| std::io::Error::other(e.to_string()))?;
    Ok(Arc::from(ranges.into_boxed_slice()))
}

fn range_contains(ranges: &[(u32, u32)], value: u32) -> bool {
    ranges
        .binary_search_by(|(start, end)| {
            if value < *start {
                std::cmp::Ordering::Greater
            } else if value > *end {
                std::cmp::Ordering::Less
            } else {
                std::cmp::Ordering::Equal
            }
        })
        .is_ok()
}

impl BinaryScanOperator {
    /// Create a new scan operator for current-state queries.
    ///
    /// Equivalent to [`new_with_emit_and_index`](Self::new_with_emit_and_index)
    /// with default emit/index_hint and [`TemporalMode::Current`](crate::TemporalMode::Current).
    pub fn new(
        pattern: TriplePattern,
        object_bounds: Option<ObjectBounds>,
        inline_ops: Vec<InlineOperator>,
    ) -> Self {
        Self::new_with_emit_and_index(pattern, object_bounds, inline_ops, EmitMask::ALL, None)
    }

    /// Create a scan operator with explicit emit mask and index hint, for
    /// current-state queries.
    ///
    /// History-range scans go through [`BinaryHistoryScanOperator`](crate::BinaryHistoryScanOperator),
    /// which constructs its inner `BinaryScanOperator` via
    /// [`for_history_inner`](Self::for_history_inner).
    pub fn new_with_emit_and_index(
        pattern: TriplePattern,
        object_bounds: Option<ObjectBounds>,
        inline_ops: Vec<InlineOperator>,
        emit: EmitMask,
        index_hint: Option<IndexType>,
    ) -> Self {
        Self::with_mode(
            pattern,
            object_bounds,
            inline_ops,
            emit,
            index_hint,
            crate::temporal_mode::TemporalMode::Current,
        )
    }

    /// Construct the inner scan that backs a [`BinaryHistoryScanOperator`].
    ///
    /// Public-but-restricted: only `BinaryHistoryScanOperator` should call
    /// this; every other current-state scan goes through the public
    /// constructors above.
    pub(crate) fn for_history_inner(
        pattern: TriplePattern,
        object_bounds: Option<ObjectBounds>,
        inline_ops: Vec<InlineOperator>,
        emit: EmitMask,
        index_hint: Option<IndexType>,
    ) -> Self {
        Self::with_mode(
            pattern,
            object_bounds,
            inline_ops,
            emit,
            index_hint,
            crate::temporal_mode::TemporalMode::History,
        )
    }

    /// A probe over the pooled tree: `open` reads the pattern's pooled order
    /// across every pooled graph, and [`Self::drain_probe_graphs`] reports the
    /// graphs whose persisted rows match the pattern's bound terms. Overlay and
    /// decoded-value filters are not applied, so the set may over-include.
    pub(crate) fn into_pool_probe(mut self) -> Self {
        self.pool_probe = true;
        self
    }

    /// After `open` on a [`Self::into_pool_probe`] scan: the graphs of the
    /// persisted rows the cursors yield, or `None` when the scan did not take
    /// the cursor path (the caller then cannot rule any graph out).
    pub(crate) fn drain_probe_graphs(&mut self) -> Result<Option<rustc_hash::FxHashSet<GraphId>>> {
        let Some(first) = self.cursor.take() else {
            return Ok(None);
        };
        let mut graphs = rustc_hash::FxHashSet::default();
        for mut cursor in std::iter::once(first).chain(self.pending_cursors.drain(..)) {
            while let Some(batch) = cursor
                .next_batch()
                .map_err(|e| QueryError::Internal(format!("pool probe: {e}")))?
            {
                for i in 0..batch.row_count {
                    graphs.insert(batch.g_id.get_or(i, 0));
                }
            }
        }
        Ok(Some(graphs))
    }

    /// A quad scan: `open` reads the pattern's pooled order across the
    /// graphs of `graphs` at once, and every row binds `graph_var` to its
    /// graph's IRI, appended to the schema. The overlay is not merged — the
    /// caller hands only graphs without novelty — and each row's values decode
    /// through its own graph.
    pub(crate) fn into_quad(mut self, graph_var: VarId, graphs: Arc<QuadGraphs>) -> Self {
        debug_assert!(self.inline_ops.is_empty() && !self.schema.contains(&graph_var));
        let mut schema = self.schema.to_vec();
        schema.push(graph_var);
        self.schema = schema.into();
        self.quad = Some(QuadScan { graphs });
        self
    }

    /// Whether this scan reads the pooled tree across graphs (a probe or a
    /// quad scan) rather than one graph's rows.
    fn spans_pool(&self) -> bool {
        self.pool_probe || self.quad.is_some()
    }

    fn with_mode(
        pattern: TriplePattern,
        object_bounds: Option<ObjectBounds>,
        inline_ops: Vec<InlineOperator>,
        emit: EmitMask,
        index_hint: Option<IndexType>,
        mode: crate::temporal_mode::TemporalMode,
    ) -> Self {
        let s_bound = pattern.s_bound();
        let p_bound = pattern.p_bound();
        let o_bound = pattern.o_bound();
        let o_is_ref = pattern.o_is_ref();

        let mut index = IndexType::for_query(s_bound, p_bound, o_bound, o_is_ref);
        if object_bounds.is_some() && index == IndexType::Psot {
            index = IndexType::Post;
        }
        // A fixed predicate + object already selects POST above. Keep that
        // predicate-leading range, including when the object cannot be encoded
        // (e.g. a decimal without a unique arena handle). Overriding it with
        // OPST would lose the only usable leading bound and walk unrelated
        // predicates. OPST is useful when only the object is bound.
        //
        // IMPORTANT: plain strings without a datatype constraint are ambiguous (xsd:string
        // vs rdf:langString). In that case we don't force OPST because we may be unable to
        // encode (o_type, o_key) during open(), and OPST would devolve into a wide scan.
        if index_hint.is_none()
            && object_bounds.is_none()
            && !s_bound
            && !p_bound
            && o_bound
            && (pattern.dtc.is_some() || !matches!(&pattern.o, Term::Value(FlakeValue::String(_))))
        {
            index = IndexType::Opst;
        }
        if let Some(hint) = index_hint {
            index = hint;
        }

        let (base_schema, s_var_pos, p_var_pos, o_var_pos) =
            schema_from_pattern_with_emit(&pattern, emit);
        let p_is_var = pattern.p.is_var();
        let schema: Arc<[VarId]> = extend_schema(&base_schema, &inline_ops).into();
        let (check_s_eq_o, check_s_eq_p, check_p_eq_o) = repeated_var_flags(&pattern);

        Self {
            pattern,
            index,
            planned_index: index,
            pool_probe: false,
            quad: None,
            schema,
            s_var_pos,
            p_var_pos,
            o_var_pos,
            state: OperatorState::Created,
            store: None,
            g_id: 0,
            cursor: None,
            pending_cursors: VecDeque::new(),
            p_sids: Vec::new().into(),
            p_sids_ephemeral: HashMap::new(),
            hidden_p_ids: Vec::new(),
            p_is_var,
            include_system_facts: false,
            hide_list_members: false,
            inline_ops,
            encoded_pre_filters: Vec::new(),
            decoded_lane_filters: Vec::new(),
            emit,
            index_hint,
            object_bounds,
            term_o_key_range: None,
            value_o_key_range: None,
            term_key_filter: None,
            term_only: false,
            bound_o: None,
            bound_o_encoded: None,
            check_s_eq_o,
            check_s_eq_p,
            check_p_eq_o,
            range_iter: None,
            range_dt: None,
            unresolved_bound_subject_iri: None,
            resolved: None,
            mode,
            row_facts: None,
        }
    }

    /// Skip list members (see [`Self::hide_list_members`]).
    pub fn hiding_list_members(mut self) -> Self {
        self.hide_list_members = true;
        self
    }

    /// Take the store ids a correlated row already has for the bound subject
    /// and object (see [`ResolvedIds`]).
    pub(crate) fn with_resolved_ids(mut self, resolved: Option<ResolvedIds>) -> Self {
        self.resolved = resolved;
        self
    }

    /// The resolved ids, when they are ids of `store`. Stamped whenever the
    /// scan has some, so a test can see whether it took them.
    fn resolved_in(&self, store: &BinaryIndexStore) -> Option<ResolvedIds> {
        let ids = self.resolved?;
        let same_store = ids.store_id == store.store_id();
        crate::fast_path_outcome::stamp_fast_path(
            CORRELATED_STORE_IDS_SITE,
            if same_store {
                crate::fast_path_outcome::FastPathOutcome::Proceed
            } else {
                crate::fast_path_outcome::FastPathOutcome::Fallback(
                    crate::fast_path_outcome::FastPathFallback::GateDeclined,
                )
            },
        );
        same_store.then_some(ids)
    }

    /// Whether the pattern's object is a constant literal, the one position
    /// a constant can match several terms at.
    fn object_is_constant_literal(&self) -> bool {
        matches!(&self.pattern.o, Term::Value(v) if !matches!(v, FlakeValue::Ref(_)))
    }

    /// Helper to get the store ref, panics if not yet set (before open).
    fn store(&self) -> &Arc<BinaryIndexStore> {
        self.store.as_ref().expect("store set in open()")
    }

    /// Base schema length (max var position + 1).
    fn base_schema_len(&self) -> usize {
        [self.s_var_pos, self.p_var_pos, self.o_var_pos]
            .into_iter()
            .flatten()
            .max()
            .map_or(0, |m| m + 1)
    }

    /// Convert collected columns into a Batch, handling empty-schema and exhaustion.
    fn finalize_columns(
        &mut self,
        columns: Vec<Vec<Binding>>,
        produced: usize,
    ) -> Result<Option<Batch>> {
        if produced == 0 {
            self.state = OperatorState::Exhausted;
            return Ok(None);
        }
        if self.schema.is_empty() {
            return Ok(Some(Batch::empty_schema_with_len(produced)));
        }
        Ok(Some(Batch::new(self.schema.clone(), columns)?))
    }

    /// The binding a decoded flake's object takes in this scan's rows.
    fn decoded_object_binding(&self, flake: &Flake) -> Binding {
        match &flake.o {
            // Object bindings carry the assertion time for both
            // ref- and literal-valued flakes — `T(?v)` resolves
            // uniformly. The `op` channel is only populated in
            // history mode, where the scan emits both asserts
            // and retracts; current-state scans only ever see
            // asserts so the distinction would be misleading.
            FlakeValue::Ref(r) if self.mode.is_history() => {
                Binding::sid_with_t_op(r.clone(), flake.t, flake.op)
            }
            FlakeValue::Ref(r) => Binding::sid_with_t(r.clone(), flake.t),
            v => {
                let dtc = match flake
                    .m
                    .as_ref()
                    .and_then(|m| m.lang.as_ref())
                    .map(|s| Arc::<str>::from(s.as_str()))
                {
                    Some(lang) => DatatypeConstraint::LangTag(lang),
                    None => DatatypeConstraint::Explicit(flake.dt.clone()),
                };
                Binding::Lit {
                    val: v.clone(),
                    dtc,
                    t: Some(flake.t),
                    op: if self.mode.is_history() {
                        Some(flake.op)
                    } else {
                        None
                    },
                    // `fulltext()` finds a value's arena by its predicate.
                    p_id: self
                        .store
                        .as_ref()
                        .and_then(|store| store.predicate_id_for_sid(&flake.p)),
                }
            }
        }
    }

    /// Whether a decoded flake passes the filters the scan compiled into
    /// checks on the encoded object. They name only the pattern's subject and
    /// object, which are bound here whether or not the scan emits them.
    fn decoded_row_passes_compiled_filters(
        &self,
        flake: &Flake,
        ctx: &ExecutionContext<'_>,
    ) -> Result<bool> {
        let mut schema = Vec::with_capacity(2);
        let mut bindings = Vec::with_capacity(2);
        if let Ref::Var(s) = &self.pattern.s {
            schema.push(*s);
            bindings.push(Binding::sid(flake.s.clone()));
        }
        if let Term::Var(o) = &self.pattern.o {
            schema.push(*o);
            bindings.push(self.decoded_object_binding(flake));
        }
        let row = crate::binding::BindingRow::new(&schema, &bindings);
        for op in &self.decoded_lane_filters {
            if let InlineOperator::Filter(expr) = op {
                if !expr.eval_to_bool_non_strict(&row, Some(ctx))? {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    /// Convert Flakes from the range_iter fallback into bindings, mirroring
    /// `batch_to_bindings` but for pre-decoded Flake values.
    fn flakes_to_bindings(
        &mut self,
        columns: &mut [Vec<Binding>],
        ctx: &ExecutionContext<'_>,
        batch_size: usize,
    ) -> Result<usize> {
        let base_len = self.base_schema_len();
        let num_vars = columns.len();
        let mut produced = 0;
        // Read once: see `batch_to_bindings`.
        let record_facts = self.row_facts.is_some();
        let record_object = record_facts && self.object_is_constant_literal();

        while produced < batch_size {
            let Some(flake) = self.range_iter.as_mut().and_then(std::iter::Iterator::next) else {
                break;
            };

            // Hide `f:reifies*` system predicates from
            // variable-predicate scans on the overlay/novelty
            // side. Without this, a scan like `?s ?p ?o` against
            // an annotated subject leaks `f:reifiesSubject` /
            // `f:reifiesPredicate` / `f:reifiesObject` from the
            // overlay. Applied in every graph context (default
            // and named) — annotation bundles are emitted in
            // their reified edge's graph, so a `GRAPH ?g` /
            // per-graph variable-predicate scan would otherwise
            // leak the bundle in that graph.
            //
            // `include_system_facts` (set from
            // `opts.includeSystemFacts: true`) bypasses the filter
            // for debug / inspection workflows.
            if self.p_is_var
                && !self.include_system_facts
                && fluree_db_core::is_scan_hidden_predicate(&flake.p)
            {
                continue;
            }
            if self.hide_list_members && flake.m.as_ref().is_some_and(|m| m.i.is_some()) {
                continue;
            }

            if let Some(target_iri) = self.unresolved_bound_subject_iri.as_ref() {
                let subject_iri = ctx
                    .active_snapshot
                    .decode_sid(&flake.s)
                    .unwrap_or_else(|| flake.s.to_string());
                if subject_iri != target_iri.as_ref() {
                    continue;
                }
            }

            // Repeated-variable checks.
            if self.check_s_eq_p && flake.s != flake.p {
                continue;
            }
            if self.check_s_eq_o {
                match &flake.o {
                    FlakeValue::Ref(o) if *o == flake.s => {}
                    _ => continue,
                }
            }
            if self.check_p_eq_o {
                match &flake.o {
                    FlakeValue::Ref(o) if *o == flake.p => {}
                    _ => continue,
                }
            }

            if self.term_only && !matches!(flake.o, FlakeValue::TripleTerm(_)) {
                continue;
            }

            // Datatype / language constraint checks (range fallback path).
            if let Some(dtc) = &self.pattern.dtc {
                if self.range_dt.as_ref().unwrap_or_else(|| dtc.datatype()) != &flake.dt {
                    continue;
                }
                if let Some(tag) = dtc.lang_tag() {
                    // Case-insensitive like the overlay filters: a flake
                    // replayed from a commit written before tag normalization
                    // carries the tag as authored (`FlakeMeta.lang` is a plain
                    // deserialized field), while `tag` is always normalized.
                    let flake_lang = flake.m.as_ref().and_then(|m| m.lang.as_ref());
                    if !flake_lang.is_some_and(|l| l.eq_ignore_ascii_case(tag)) {
                        continue;
                    }
                }
            }

            if !self.decoded_lane_filters.is_empty()
                && !self.decoded_row_passes_compiled_filters(&flake, ctx)?
            {
                continue;
            }

            let mut bindings: Vec<Binding> = vec![Binding::Unbound; base_len];

            if let Some(pos) = self.s_var_pos.filter(|p| *p < base_len) {
                bindings[pos] = Binding::sid(flake.s.clone());
            }
            if let Some(pos) = self.p_var_pos.filter(|p| *p < base_len) {
                bindings[pos] = Binding::sid(flake.p.clone());
            }
            if let Some(pos) = self.o_var_pos.filter(|p| *p < base_len) {
                bindings[pos] = self.decoded_object_binding(&flake);
            }

            if !apply_inline(&self.inline_ops, &self.schema, &mut bindings, Some(ctx))? {
                continue;
            }
            if bindings.len() < num_vars {
                bindings.resize(num_vars, Binding::Unbound);
            }

            for (col, binding) in columns.iter_mut().zip(bindings) {
                col.push(binding);
            }
            if record_facts {
                self.record_flake_fact(record_object, &flake);
            }
            produced += 1;
        }

        Ok(produced)
    }

    async fn open_range_fallback(&mut self, ctx: &ExecutionContext<'_>) -> Result<()> {
        let no_overlay = NoOverlay;
        let mut out: Vec<Flake> = Vec::new();

        // Single-graph range fallback. Multi-graph fanout is handled by
        // DatasetOperator which wraps this operator at all scan sites.
        let overlay: &dyn OverlayProvider = ctx.overlay.unwrap_or(&no_overlay);
        let match_val = build_match_val_for_snapshot(ctx, ctx.active_snapshot, &self.pattern)?;
        self.range_dt = self
            .pattern
            .dtc
            .as_ref()
            .map(|dtc| datatype_in_snapshot(ctx, ctx.active_snapshot, dtc.datatype()));
        let opts = RangeOptions {
            to_t: Some(ctx.to_t),
            from_t: ctx.from_t,
            object_bounds: self.object_bounds.clone(),
            history_mode: self.mode.is_history(),
            ..Default::default()
        };
        let mut flakes = range_with_overlay_tracked(
            ctx.active_snapshot,
            self.g_id,
            overlay,
            self.index,
            RangeTest::Eq,
            match_val,
            opts,
            Some(&ctx.tracker),
        )
        .await
        .map_err(|e| QueryError::Internal(format!("range_with_overlay: {e}")))?;

        // Apply policy filtering (including f:query) when present.
        flakes = Self::filter_flakes_by_policy(
            ctx,
            ctx.active_snapshot,
            overlay,
            ctx.to_t,
            self.g_id,
            flakes,
        )
        .await?;
        out.extend(flakes);

        self.range_iter = Some(out.into_iter());
        self.cursor = None;
        self.pending_cursors.clear();
        self.state = OperatorState::Open;
        Ok(())
    }

    /// Prime the scan to drain a pre-collected set of flakes instead of
    /// running the binary cursor.
    ///
    /// Used by `BinaryHistoryScanOperator`, which collects history events
    /// (sidecar + in-range base + novelty) up front and then hands them to
    /// the existing `flakes_to_bindings` pipeline. The flakes must already
    /// carry their correct `op` field — history mode copies it onto the
    /// output binding at line ~704.
    pub(crate) fn prime_history_flakes(
        &mut self,
        ctx: &ExecutionContext<'_>,
        flakes: Vec<Flake>,
    ) -> Result<()> {
        if !self.state.can_open() {
            if self.state.is_closed() {
                return Err(QueryError::OperatorClosed);
            }
            return Err(QueryError::OperatorAlreadyOpened);
        }
        self.store = ctx.binary_store.clone();
        self.g_id = ctx.binary_g_id;
        // History-range queries unconditionally surface `f:reifies*`
        // events; mirrors the rule applied in `open()`. Without this,
        // a variable-predicate history scan would still drop `f:reifies*`
        // rows in `flakes_to_bindings` because `prime_history_flakes`
        // bypasses `open()`.
        self.include_system_facts = ctx.include_system_facts || self.mode.is_history();
        self.range_iter = Some(flakes.into_iter());
        self.cursor = None;
        self.pending_cursors.clear();
        self.state = OperatorState::Open;
        Ok(())
    }

    /// Apply policy filtering to a batch of flakes for a specific graph.
    ///
    /// When a policy enforcer is present on the execution context, we:
    /// 1) Populate the class cache for subjects in this batch (required for f:onClass)
    /// 2) Filter flakes (async, supports f:query) using the graph's snapshot/overlay/to_t.
    pub(crate) async fn filter_flakes_by_policy(
        ctx: &ExecutionContext<'_>,
        snapshot: &LedgerSnapshot,
        overlay: &dyn OverlayProvider,
        to_t: i64,
        g_id: GraphId,
        flakes: Vec<Flake>,
    ) -> Result<Vec<Flake>> {
        Self::filter_flakes_by_enforcer(
            ctx,
            ctx.policy_enforcer.as_ref(),
            snapshot,
            overlay,
            to_t,
            g_id,
            flakes,
        )
        .await
    }

    /// [`Self::filter_flakes_by_policy`] under `enforcer` rather than the
    /// context's own, for a reader that visits several graphs each carrying
    /// its own policy.
    pub(crate) async fn filter_flakes_by_enforcer(
        ctx: &ExecutionContext<'_>,
        enforcer: Option<&Arc<QueryPolicyEnforcer>>,
        snapshot: &LedgerSnapshot,
        overlay: &dyn OverlayProvider,
        to_t: i64,
        g_id: GraphId,
        flakes: Vec<Flake>,
    ) -> Result<Vec<Flake>> {
        let Some(enforcer) = enforcer else {
            return Ok(flakes);
        };
        if enforcer.is_root() || flakes.is_empty() {
            return Ok(flakes);
        }

        enforcer
            .filter_flakes_for_graph(snapshot, g_id, overlay, to_t, &ctx.tracker, flakes)
            .await
            .map_err(|e| QueryError::Policy(e.to_string()))
    }

    /// Extract bound terms from the pattern in the *snapshot* namespace space.
    ///
    /// Important invariants:
    /// - Novelty / overlay flakes carry `Sid`s in the snapshot's namespace-code space.
    /// - The binary index store carries its own namespace table and prefix trie (from the index root).
    ///
    /// Therefore, we keep the bound SIDs in snapshot space for overlay matching, and only
    /// translate into store space (via full IRI strings) when constructing persisted ID filters.
    pub(crate) fn extract_bound_terms_snapshot(
        snapshot: &LedgerSnapshot,
        pattern: &TriplePattern,
    ) -> (Option<Sid>, Option<Sid>, Option<FlakeValue>) {
        // Re-encode Sids through the snapshot so that uncompressed Sids
        // (e.g., Sid(0, "http://example.org/s")) are normalized to the
        // compressed form (Sid(ex_code, "s")) matching novelty flakes.
        let normalize = |sid: &Sid| -> Sid {
            // Fast path: already compressed in snapshot namespace space.
            // Avoid allocating a full IRI string just to feed it back into encode_iri().
            if sid.namespace_code != fluree_vocab::namespaces::EMPTY {
                return sid.clone();
            }

            // EMPTY namespace: treat name as a full IRI and try to compress.
            // If it doesn't match any known prefix, encode_iri will keep it in EMPTY.
            snapshot
                .encode_iri(sid.name.as_ref())
                .unwrap_or_else(|| sid.clone())
        };
        let s_sid = match &pattern.s {
            Ref::Sid(s) => Some(normalize(s)),
            Ref::Iri(iri) => snapshot.encode_iri(iri),
            _ => None,
        };
        let p_sid = match &pattern.p {
            Ref::Sid(p) => Some(normalize(p)),
            Ref::Iri(iri) => snapshot.encode_iri(iri),
            _ => None,
        };
        let o_val = match &pattern.o {
            Term::Sid(sid) => Some(FlakeValue::Ref(normalize(sid))),
            Term::Iri(iri) => snapshot.encode_iri(iri).map(FlakeValue::Ref),
            Term::Value(v) => Some(v.clone()),
            Term::Var(_) => None,
        };
        (s_sid, p_sid, o_val)
    }

    /// Build a `BinaryFilter` from bound pattern terms. `known_s_id` is the
    /// bound subject's id in `store`, when the caller already has it.
    pub(crate) fn build_filter_from_snapshot_sids(
        snapshot: &LedgerSnapshot,
        pattern: &TriplePattern,
        store: &BinaryIndexStore,
        s_sid: &Option<Sid>,
        p_sid: &Option<Sid>,
        known_s_id: Option<u64>,
    ) -> std::io::Result<BinaryFilter> {
        let s_id = match (&pattern.s, s_sid.as_ref()) {
            (Ref::Var(_), _) => None,
            _ if known_s_id.is_some() => known_s_id,
            (Ref::Iri(iri), _) => store.find_subject_id(iri)?,
            (Ref::Sid(query_sid), Some(sid)) => {
                if let Some(s_id) = store.find_subject_id_by_parts(sid.namespace_code, &sid.name)? {
                    Some(s_id)
                } else {
                    // The store's namespace table is a subset of the
                    // snapshot's, so the two decode `sid` alike; the
                    // snapshot's is for a code minted after the index.
                    match store
                        .sid_to_iri(sid)
                        .or_else(|| snapshot.decode_sid(query_sid))
                    {
                        Some(iri) => store.find_subject_id_after_parts_miss(
                            sid.namespace_code,
                            &sid.name,
                            &iri,
                        )?,
                        None => None,
                    }
                }
            }
            _ => None,
        };
        let p_id = match p_sid.as_ref() {
            Some(sid) => sid_iri::sid_to_store_p_id(store, sid),
            None => None,
        };

        Ok(BinaryFilter {
            s_id,
            p_id,
            o_type: None,
            o_key: None,
            o_i: None,
            g_id: None,
        })
    }

    fn novelty_subject_id(ctx: &ExecutionContext<'_>, sid: &Sid) -> Option<u64> {
        let dict_novelty = ctx.dict_novelty.as_ref()?;
        if !dict_novelty.is_initialized() {
            return None;
        }
        dict_novelty
            .subjects
            .find_subject(sid.namespace_code, sid.name.as_ref())
    }

    /// Resolve p_id → Sid (pre-computed, O(1)).
    #[inline]
    fn resolve_p_id(&self, p_id: u32) -> Sid {
        if let Some(sid) = self.p_sids_ephemeral.get(&p_id) {
            return sid.clone();
        }
        self.p_sids
            .get(p_id as usize)
            .cloned()
            .unwrap_or_else(|| Sid::new(0, ""))
    }

    /// Filter: skip the legacy `f:reifies*` bundle predicates when the
    /// predicate is a variable.
    ///
    /// They are the internal encoding of annotations written before
    /// `rdf:reifies` links, hidden in **every** graph context since a bundle
    /// lives in its reified edge's graph. User transactions cannot write
    /// them, so surfacing them would break export/re-import round-trips.
    ///
    /// Other Fluree-namespace predicates are NOT filtered: system
    /// metadata lives in its own graphs (txn-meta at `g_id == 1`,
    /// config at `g_id == 2`), and `f:`-vocabulary data users author in
    /// the default graph (e.g. `f:AccessPolicy` definitions) must stay
    /// visible to wildcard scans.
    #[inline]
    fn is_internal_predicate(&self, p_id: u32) -> bool {
        !self.hidden_p_ids.is_empty() && self.hidden_p_ids.contains(&p_id)
    }

    /// Enforce within-pattern repeated-variable constraints.
    ///
    /// SPARQL allows the same variable to appear in multiple positions of a triple pattern,
    /// e.g. `?x <p> ?x` or `?x ?x ?o`. These are equality constraints that must be applied
    /// even when emission pruning omits one of the positions.
    fn within_row_var_equality_ok(
        &self,
        view: &BinaryGraphView,
        s_id: u64,
        p_id: u32,
        o_type: u16,
        o_key: u64,
    ) -> Result<bool> {
        // Fast path: no repeated variables in this pattern (the common case).
        if !self.check_s_eq_o && !self.check_s_eq_p && !self.check_p_eq_o {
            return Ok(true);
        }

        if self.check_s_eq_o {
            // s==o only possible if o is a ref pointing at s_id.
            let ot = fluree_db_core::o_type::OType::from_u16(o_type);
            if !(ot.is_iri_ref() || ot.is_blank_node()) {
                return Ok(false);
            }
            if o_key != s_id {
                return Ok(false);
            }
        }

        // Comparisons involving predicate IDs require Sid materialization (different ID domains).
        if self.check_s_eq_p {
            let s = view
                .resolve_subject_sid(s_id)
                .map_err(|e| QueryError::from_io("resolve_subject_sid", e))?;
            let p = self.resolve_p_id(p_id);
            if s != p {
                return Ok(false);
            }
        }
        if self.check_p_eq_o {
            let ot = fluree_db_core::o_type::OType::from_u16(o_type);
            if !(ot.is_iri_ref() || ot.is_blank_node()) {
                return Ok(false);
            }
            let o_sid = view
                .resolve_subject_sid(o_key)
                .map_err(|e| QueryError::from_io("resolve_subject_sid", e))?;
            let p_sid = self.resolve_p_id(p_id);
            if o_sid != p_sid {
                return Ok(false);
            }
        }

        Ok(true)
    }

    #[inline]
    fn set_binding_at(slots: &mut [Binding], pos: usize, b: Binding) -> bool {
        match &slots[pos] {
            Binding::Unbound => {
                slots[pos] = b;
                true
            }
            existing => existing == &b,
        }
    }

    /// Check whether this row matches the triple pattern's datatype constraint (if any).
    ///
    /// Runs *before* object decode, so the datatype is resolved from `o_type`
    /// alone on the common path (zero decode cost). The by-value
    /// `NUM_BIG_OVERFLOW` of a `main` root names no single datatype — it holds
    /// both `xsd:integer` (BigInt) and `xsd:decimal` (BigDecimal) — so in that
    /// one ambiguous case decode the value to disambiguate. Without this, a value-object query like
    /// `{"@value":"?p","@type":"xsd:decimal"}` silently dropped indexed big
    /// numerics while novelty copies passed (issue #1329).
    #[inline]
    fn matches_datatype_constraint(
        &self,
        view: &BinaryGraphView,
        o_type: u16,
        o_key: u64,
        p_id: u32,
    ) -> bool {
        let Some(dtc) = &self.pattern.dtc else {
            return true;
        };

        let dt_sid = match self.store().resolve_datatype_sid(o_type) {
            Some(sid) => sid,
            None => match view.decode_value(o_type, o_key, p_id) {
                Ok(val) => match self.store().resolve_datatype_sid_for_value(o_type, &val) {
                    Some(sid) => sid,
                    None => return false,
                },
                Err(_) => return false,
            },
        };
        if dtc.datatype() != &dt_sid {
            return false;
        }

        if let Some(tag) = dtc.lang_tag() {
            self.store().resolve_lang_tag(o_type) == Some(tag)
        } else {
            true
        }
    }

    /// Whether `drain_count` can count rows straight off the cursor without
    /// materializing any bindings.
    ///
    /// This is sound only when **no** per-row predicate in `batch_to_bindings`
    /// can drop or transform a row after the cursor yields it, and there are no
    /// overlay-only fallback rows. Each clause below maps to exactly one
    /// `continue`/drop site in `batch_to_bindings`:
    /// - no hidden predicates (`hidden_p_ids`) → `is_internal_predicate` never skips
    /// - no encoded pre-filters, datatype constraint, repeated-var checks,
    ///   bound object, object bounds, or unresolved-bound-subject IRI check
    /// - no inline ops (which may carry FILTER/BIND that drop rows)
    /// - no `range_iter` (untranslatable overlay-only flakes counted separately)
    /// - `Current` mode only (history rows carry retract/op semantics).
    ///
    /// When all hold, `next_batch` emits exactly `Σ cursor.row_count` rows, so a
    /// cursor-only count equals the streamed count. Otherwise `drain_count`
    /// returns `Ok(None)` and the caller falls back to the streaming drain.
    fn count_only_eligible(&self) -> bool {
        matches!(self.mode, crate::temporal_mode::TemporalMode::Current)
            && self.hidden_p_ids.is_empty()
            && self.inline_ops.is_empty()
            && self.encoded_pre_filters.is_empty()
            && self.object_bounds.is_none()
            && self.bound_o.is_none()
            && self.unresolved_bound_subject_iri.is_none()
            && self.pattern.dtc.is_none()
            && !self.check_s_eq_o
            && !self.check_s_eq_p
            && !self.check_p_eq_o
            && self.range_iter.is_none()
    }

    /// Convert a ColumnBatch into columnar Bindings.
    fn batch_to_bindings(
        &mut self,
        batch: &ColumnBatch,
        columns: &mut [Vec<Binding>],
        ctx: Option<&ExecutionContext<'_>>,
    ) -> Result<usize> {
        let mut produced = 0;
        let ncols = self.schema.len();
        let base_len = self.base_schema_len();
        let mut bindings = Vec::with_capacity(ncols.max(base_len));
        let store_arc: Arc<BinaryIndexStore> = Arc::clone(self.store());
        let dict_novelty_arc = ctx.and_then(|c| c.dict_novelty.clone());
        let make_view = |g_id: GraphId| {
            let mut v = BinaryGraphView::with_novelty(
                Arc::clone(&store_arc),
                g_id,
                dict_novelty_arc.clone(),
            )
            .with_namespace_codes_fallback(ctx.and_then(|c| c.namespace_codes_fallback.clone()));
            if let Some(c) = ctx {
                v = v.with_tracker(c.tracker.clone());
            }
            v
        };
        let scan_view = make_view(self.g_id);
        // A quad scan's rows decode through their own graphs.
        let mut quad_views: HashMap<GraphId, BinaryGraphView> = HashMap::new();
        // DictOverlay is no longer needed here for decoding — BinaryGraphView
        // handles watermark routing internally. DictOverlay is still used for
        // overlay translation (translate_overlay_flakes) in BinaryScanOperator::open.

        // Subjects and IRI objects stay encoded unless the caller is owed
        // decoded bindings (`eager_materialization`, via `GraphDbRef::eager()`:
        // config and policy reads, rule heads). With novelty pending too: an
        // overlay row carries the ids the store's dictionaries and this
        // context's dictionary novelty give its terms, which is what every
        // reader of an encoded binding decodes through.
        //
        // If a repeated variable forces two components into the same output
        // slot, both must take one form: `?x ?x ?o` would otherwise compare
        // `EncodedSid` with `EncodedPid`.
        let encode_iris = ctx.is_some_and(|c| !c.eager_materialization)
            && !self.check_s_eq_p
            && !self.check_p_eq_o;
        // Predicates and literals stay encoded only where the store alone
        // decodes them: a novelty-only predicate has an id of this scan's own,
        // and a literal's form under novelty is the decoded one its readers
        // already take. A quad scan's graphs hold no novelty.
        //
        // An indexed cached ledger retains a nonzero overlay epoch even after
        // all novelty is drained. Test for live overlay rows, not past writes.
        let late_materialize = encode_iris
            && ctx.is_some_and(|c| {
                self.quad.is_some() || !crate::fast_path_common::graph_has_novelty(c, self.g_id)
            });
        // Whether a union's dedup armed fact recording, read once per batch:
        // a scan that is not a union member pays nothing per row.
        let record_facts = self.row_facts.is_some();
        let record_object = record_facts && self.object_is_constant_literal();
        // Prepared once per batch: a string bound ordered against temporal
        // rows is parsed once per temporal kind, not per row.
        let object_bounds = self.object_bounds.clone();
        let object_bounds = object_bounds.as_ref().map(ObjectBounds::prepare);
        // Decided per batch: a leaflet holding no list rows loads its
        // position column as the constant "none".
        let hide_members = self.hide_list_members
            && !matches!(
                batch.o_i,
                fluree_db_binary_index::ColumnData::Const(LIST_INDEX_NONE)
                    | fluree_db_binary_index::ColumnData::AbsentDefault
            );
        for row in 0..batch.row_count {
            let s_id = batch.s_id.get(row);
            let p_id = batch.p_id.get_or(row, 0);
            let o_type = batch.o_type.get_or(row, 0);
            let o_key = batch.o_key.get(row);
            let o_i = batch.o_i.get_or(row, LIST_INDEX_NONE);
            let t_opt = if batch.t.is_absent() {
                None
            } else {
                Some(batch.t.get(row) as i64)
            };
            let t_enc = t_opt.unwrap_or(0);

            let quad_graph = match &self.quad {
                Some(quad) => {
                    let g_id = batch.g_id.get_or(row, 0);
                    match quad.graphs.iri(g_id) {
                        Some(iri) => Some((g_id, Arc::clone(iri))),
                        None => continue,
                    }
                }
                None => None,
            };
            let view = match quad_graph {
                Some((g_id, _)) => &*quad_views.entry(g_id).or_insert_with(|| make_view(g_id)),
                None => &scan_view,
            };

            // Skip internal db: predicates on wildcard scans.
            if self.is_internal_predicate(p_id) {
                continue;
            }
            if hide_members && o_i != LIST_INDEX_NONE {
                continue;
            }

            // Encoded pre-filters: run before any decoding work.
            if !self
                .encoded_pre_filters
                .iter()
                .all(|f| f.eval_row(s_id, o_type, o_key))
            {
                continue;
            }

            if !self.within_row_var_equality_ok(view, s_id, p_id, o_type, o_key)? {
                continue;
            }

            // Enforce datatype constraints before decoding into bindings.
            if !self.matches_datatype_constraint(view, o_type, o_key, p_id) {
                continue;
            }

            if let Some(target_iri) = self.unresolved_bound_subject_iri.as_ref() {
                let subject_iri = view
                    .resolve_subject_iri(s_id)
                    .map_err(|e| QueryError::from_io("resolve_subject_iri", e))?;
                if subject_iri != target_iri.as_ref() {
                    continue;
                }
            }

            // Decode object when needed:
            // - object is bound (must filter)
            // - object bounds are present (must filter)
            // - object is emitted but late-materialization is disabled (e.g., overlay)
            if let Some(encoded) = self.bound_o_encoded {
                if (o_type, o_key) != encoded {
                    continue;
                }
            }
            if self.term_only && o_type != OType::TRIPLE_TERM.as_u16() {
                continue;
            }
            if let Some((lo, hi)) = self.term_o_key_range {
                if o_key < lo || o_key > hi {
                    continue;
                }
            }
            if let Some((ot, lo, hi)) = self.value_o_key_range {
                if o_type == ot && (o_key < lo || o_key > hi) {
                    continue;
                }
            }
            if let Some(f) = self.term_key_filter {
                // Only a term can satisfy a term-component bound.
                if o_type != OType::TRIPLE_TERM.as_u16() {
                    continue;
                }
                let Some(key) = term_key_for_handle(o_key, &store_arc, dict_novelty_arc.as_ref())
                    .map_err(|e| QueryError::from_io("resolve_term_key", e))?
                else {
                    continue;
                };
                if f.s_id.is_some_and(|s| s != key.s_id)
                    || f.o
                        .is_some_and(|(ot, ok)| ot != key.o_type.as_u16() || ok != key.o_key)
                {
                    continue;
                }
            }
            let bounds_need_value = self.object_bounds.as_ref().is_some_and(|b| {
                b.has_value_bounds()
                    || (b.term_predicate.is_some() && self.term_o_key_range.is_none())
                    || (b.has_term_component_bounds() && self.term_key_filter.is_none())
            });
            // An IRI object binds by its id wherever subjects do.
            let encode_o = late_materialize
                || (encode_iris && OType::from_u16(o_type).decode_kind() == DecodeKind::IriRef);
            let needs_o_decode = (self.bound_o.is_some() && self.bound_o_encoded.is_none())
                || bounds_need_value
                || (!encode_o && self.o_var_pos.is_some());
            // BinaryGraphView::decode_value is novelty-aware: dict-backed types
            // (IriRef, StringDict, JsonArena) automatically route through
            // watermark checks when dict_novelty is present.
            let decode_value = |o_type: u16, o_key: u64, p_id: u32| -> Result<FlakeValue> {
                view.decode_value(o_type, o_key, p_id)
                    .map_err(|e| QueryError::from_io("decode_value", e))
            };

            let decoded_o = if needs_o_decode {
                Some(decode_value(o_type, o_key, p_id)?)
            } else {
                None
            };

            if let Some(bound) = self
                .bound_o
                .as_ref()
                .filter(|_| self.bound_o_encoded.is_none())
            {
                let Some(val) = decoded_o.as_ref() else {
                    return Err(QueryError::Internal(
                        "bound object requires object decoding".to_string(),
                    ));
                };
                if val != bound {
                    continue;
                }
            }

            if let Some(bounds) = object_bounds.as_ref().filter(|_| bounds_need_value) {
                let Some(val) = decoded_o.as_ref() else {
                    return Err(QueryError::Internal(
                        "object bounds require object decoding".to_string(),
                    ));
                };
                if !bounds.matches_encoded(val, OType::from_u16(o_type)) {
                    continue;
                }
            }

            bindings.clear();
            bindings.resize(base_len, Binding::Unbound);

            // Subject binding.
            if let Some(pos) = self.s_var_pos {
                let binding = if encode_iris {
                    Binding::encoded_sid(s_id)
                } else {
                    // BinaryGraphView::resolve_subject_sid is novelty-aware:
                    // novel subjects return Sid directly without IRI round-trip.
                    let sid = view
                        .resolve_subject_sid(s_id)
                        .map_err(|e| QueryError::from_io("resolve_subject_sid", e))?;
                    Binding::sid(sid)
                };
                if !Self::set_binding_at(&mut bindings, pos, binding) {
                    continue;
                }
            }

            // Predicate binding.
            if let Some(pos) = self.p_var_pos {
                let binding = if late_materialize {
                    Binding::EncodedPid { p_id }
                } else {
                    Binding::sid(self.resolve_p_id(p_id))
                };
                if !Self::set_binding_at(&mut bindings, pos, binding) {
                    continue;
                }
            }

            // Object binding.
            //
            // The non-history binary-scan path emits `op = None` — object
            // ops only matter to history queries, which use the
            // `BinaryHistoryScanOperator` collector path (see
            // `flakes_to_bindings`). Threading `None` here keeps the
            // metadata channel uniform for ref- and literal-valued
            // objects without changing behaviour for current-state scans.
            if let Some(pos) = self.o_var_pos {
                let binding = if needs_o_decode {
                    let val = decoded_o.expect("decoded object required");
                    materialized_object_binding(self.store(), o_type, p_id, val, t_opt, None)
                } else if let Some(encoded) = late_materialized_object_binding(
                    o_type, o_key, p_id, t_enc, o_i, None, self.g_id,
                ) {
                    encoded
                } else {
                    // Fallback: decode if we don't have a safe encoded representation.
                    // This preserves correctness for uncommon/custom OTypes.
                    match decode_value(o_type, o_key, p_id) {
                        Ok(val) => materialized_object_binding(
                            self.store(),
                            o_type,
                            p_id,
                            val,
                            t_opt,
                            None,
                        ),
                        Err(e) => {
                            return Err(QueryError::dictionary_lookup(format!(
                                "binary scan object decode fallback failed: o_type={o_type}, o_key={o_key}, p_id={p_id}: {e}"
                            )));
                        }
                    }
                };
                // An arena handle names a value in one graph's arenas, which a
                // quad scan's consumers cannot tell apart: decode it here.
                let binding =
                    if quad_graph.is_some() && crate::object_binding::is_arena_encoded(&binding) {
                        crate::group_aggregate::materialize_encoded(&binding, Some(view.terms()))?
                    } else {
                        binding
                    };
                if !Self::set_binding_at(&mut bindings, pos, binding) {
                    continue;
                }
            }

            if let Some((_, iri)) = quad_graph {
                bindings.push(Binding::iri(iri));
            }

            // Apply inline operators.
            if !apply_inline(&self.inline_ops, &self.schema, &mut bindings, ctx)? {
                continue;
            }

            // Push to columns.
            for (i, binding) in bindings.drain(..).enumerate() {
                columns[i].push(binding);
            }
            if record_facts {
                self.record_index_row_fact(view, record_object, o_type, o_key, p_id, o_i)?;
            }
            produced += 1;
        }

        Ok(produced)
    }
}

impl BinaryScanOperator {
    /// Record the fact an index row matched: its list position, and the term
    /// it matched when the pattern's object is a constant literal (a constant
    /// can match terms of several datatypes). Out of line, so a scan that
    /// records nothing carries none of it in its row loop.
    #[inline(never)]
    fn record_index_row_fact(
        &mut self,
        view: &BinaryGraphView,
        record_object: bool,
        o_type: u16,
        o_key: u64,
        p_id: u32,
        o_i: u64,
    ) -> Result<()> {
        let object = if record_object {
            let val = view
                .decode_value(o_type, o_key, p_id)
                .map_err(|e| QueryError::from_io("decode_value", e))?;
            Some(materialized_object_binding(
                self.store(),
                o_type,
                p_id,
                val,
                None,
                None,
            ))
        } else {
            None
        };
        let list_index = (o_i != fluree_db_core::list_index::NONE).then_some(o_i);
        if let Some(facts) = self.row_facts.as_mut() {
            facts.push(RowFact { object, list_index });
        }
        Ok(())
    }

    /// [`Self::record_index_row_fact`] for a decoded flake.
    #[inline(never)]
    fn record_flake_fact(&mut self, record_object: bool, flake: &Flake) {
        let object = record_object.then(|| flake_object_binding(flake));
        let list_index = flake
            .m
            .as_ref()
            .map(FlakeMeta::packed_place)
            .filter(|&place| place != fluree_db_core::list_index::NONE);
        if let Some(facts) = self.row_facts.as_mut() {
            facts.push(RowFact { object, list_index });
        }
    }
}

/// A decoded flake's object as the scan binds it, without its `t`: the
/// matched object of a recorded fact ([`RowFact`]).
fn flake_object_binding(flake: &Flake) -> Binding {
    match &flake.o {
        FlakeValue::Ref(r) => Binding::sid(r.clone()),
        v => {
            let dtc = match flake.m.as_ref().and_then(|m| m.lang.as_ref()) {
                Some(lang) => DatatypeConstraint::LangTag(Arc::from(lang.as_str())),
                None => DatatypeConstraint::Explicit(flake.dt.clone()),
            };
            Binding::Lit {
                val: v.clone(),
                dtc,
                t: None,
                op: None,
                p_id: None,
            }
        }
    }
}

impl BinaryScanOperator {
    /// Key bounds that bracket every flake this fallback could match, in
    /// `index` order, or `None` when nothing constrains the order's leading
    /// component.
    ///
    /// `Segment::range` seeks with `partition_point` on both ends, so supplying
    /// bounds turns the overlay walk from O(novelty) into
    /// O(log novelty + matched) and lets `may_overlap` skip whole segments. With
    /// `first`/`rhs` left `None` the walk covers the entire graph's novelty on
    /// every probe — and this fallback is reached once per probe of a term
    /// absent from the persisted dictionaries, which correlated joins issue by
    /// the thousand.
    ///
    /// Bounds are an optimization only: the per-flake equality checks in the
    /// walk remain the correctness backstop, exactly as in
    /// `fast_path_common::collect_resolved_overlay_ops`. They must therefore
    /// never exclude a matching flake — each bound pins only components that
    /// lead `index`'s sort order and are pinned by an equality match, and lets
    /// every trailing component span its full range.
    ///
    /// `first` is left-*exclusive*, so it sets `t` to `i64::MIN` (with the
    /// minimal `op`/`m`) to sort strictly below any real flake; `rhs` is
    /// inclusive and maxes the same trailing components. This mirrors
    /// `predicate_walk_bounds`.
    fn overlay_walk_bounds(
        &self,
        s_sid: &Option<Sid>,
        p_sid: &Option<Sid>,
    ) -> Option<(Flake, Flake)> {
        use fluree_db_core::flake::FlakeMeta;

        // (value, datatype) pair bracketing the bound object, or the full range.
        let o_bounds = || match self.bound_o.as_ref() {
            Some(o) => ((o.clone(), Sid::min()), (o.clone(), Sid::max())),
            None => (
                (FlakeValue::min(), Sid::min()),
                (FlakeValue::max(), Sid::max()),
            ),
        };
        let s_bounds = || match s_sid.as_ref() {
            Some(s) => (s.clone(), s.clone()),
            None => (Sid::min(), Sid::max()),
        };
        let p_bounds = || match p_sid.as_ref() {
            Some(p) => (p.clone(), p.clone()),
            None => (Sid::min(), Sid::max()),
        };

        // Only worth bounding when the order's leading component is pinned;
        // otherwise the range spans everything anyway.
        match self.index {
            IndexType::Spot if s_sid.is_none() => return None,
            IndexType::Psot | IndexType::Post if p_sid.is_none() => return None,
            IndexType::Opst if self.bound_o.is_none() => return None,
            _ => {}
        }

        let ((o_min, dt_min), (o_max, dt_max)) = o_bounds();
        let (s_min, s_max) = s_bounds();
        let (p_min, p_max) = p_bounds();

        let first = Flake::new(s_min, p_min, o_min, dt_min, i64::MIN, false, None);
        let rhs = Flake::new(
            s_max,
            p_max,
            o_max,
            dt_max,
            i64::MAX,
            true,
            Some(FlakeMeta::max()),
        );
        Some((first, rhs))
    }

    /// A leading-term-bracketed novelty walk for the overlay translation, or
    /// `None` when nothing pins a whole-overlay walk down to a seek.
    ///
    /// This is the *translation-side* counterpart to
    /// [`Self::overlay_walk_bounds`], and it is deliberately narrower. The
    /// translated product is merged against base rows by the cursor, so it must
    /// contain **every** op for each fact key it contains — a window that split
    /// a fact's assertion from the retraction that cancels it would leak a stale
    /// row. Bracketing on the index's leading term is what guarantees that:
    ///
    /// - Every op sharing a `FactKeyV3` shares its subject, and `cmp_spot`
    ///   orders by subject first — so a subject-bracketed SPOT range holds
    ///   complete fact groups.
    /// - Likewise every such op shares its predicate, and `cmp_psot` orders by
    ///   predicate first.
    ///
    /// A subject window also pins the predicate when it is bound, and beneath
    /// a predicate a reference object: SPOT keeps each of those contiguous and
    /// every op of a fact shares them. Without the predicate the object is
    /// scattered across the subject's predicates and does not narrow. A window
    /// is always a superset of the pattern's matches; the cursor's own
    /// `overlay_window_for_range` and row filters remain the correctness
    /// backstop, exactly as they are for the whole-overlay product.
    ///
    /// Literal objects are deliberately NOT used to narrow, even on OPST — but
    /// not because of cross-type numeric identity: `FlakeValue`'s `Ord` (and
    /// `PartialEq`) route both-numeric comparisons through `numeric_cmp`
    /// ("a number is a number", value.rs), so `Long(5)` and `Double(5.0)`
    /// compare Equal and numerically-equal values form one contiguous run in
    /// the comparator order. The actual obstacles are one step further down:
    ///
    /// - `cmp_object` breaks ties WITHIN an equal-value run by `dt`, so a
    ///   sound bracket must pin the value while spanning the full `dt` range
    ///   (`(v, Sid::min())..(v, Sid::max())`) — constructible, and it would
    ///   capture every representation and datatype of the bound value.
    /// - The remaining proof burden is what keeps it out for now: window
    ///   completeness would rest on the scan filter's match set never
    ///   exceeding the comparator's equal-value run. (`FlakeValue::Ord` is
    ///   itself a total order across the numeric corners, NaN after `INF`
    ///   and every NaN equal, so run contiguity holds.) Subject/predicate brackets compare
    ///   `Sid`s only and need none of that reasoning. Reference objects use
    ///   that same exact Sid ordering in `bounded_object_walk` below.
    ///
    /// The walk order is a property of the bracketed term, NOT of `self.index`:
    /// the *set* of novelty flakes for a subject is the same however it is
    /// enumerated, and the caller sorts into the cursor's order afterwards
    /// (mirroring `translate_overlay_flakes_with_untranslated`, which always
    /// walks SPOT and sorts after).
    fn bounded_overlay_walk(
        s_sid: &Option<Sid>,
        p_sid: &Option<Sid>,
        object: Option<&FlakeValue>,
    ) -> Option<BoundedOverlayWalk> {
        use fluree_db_core::flake::FlakeMeta;

        // `first` is left-EXCLUSIVE: `t = i64::MIN` with the minimal `op`/`m`
        // sorts strictly below any real flake, so nothing is skipped. `rhs` is
        // inclusive and maxes every trailing component. Mirrors
        // `overlay_walk_bounds` / `predicate_walk_bounds`.
        let bracket = |index: IndexType,
                       (s_min, s_max): (Sid, Sid),
                       (p_min, p_max): (Sid, Sid),
                       (o_min, o_max): (FlakeValue, FlakeValue)| {
            BoundedOverlayWalk {
                index,
                first: Flake::new(s_min, p_min, o_min, Sid::min(), i64::MIN, false, None),
                rhs: Flake::new(
                    s_max,
                    p_max,
                    o_max,
                    Sid::max(),
                    i64::MAX,
                    true,
                    Some(FlakeMeta::max()),
                ),
            }
        };
        let any_object = || (FlakeValue::min(), FlakeValue::max());

        // Prefer the subject: it is the more selective term in practice, and it
        // is the one the bound-subject write/probe shapes pin.
        if let Some(s) = s_sid.as_ref() {
            let (p, o) = match p_sid.as_ref() {
                Some(p) => (
                    (p.clone(), p.clone()),
                    object
                        .and_then(Self::reference_object_bounds)
                        .unwrap_or_else(any_object),
                ),
                None => ((Sid::min(), Sid::max()), any_object()),
            };
            return Some(bracket(IndexType::Spot, (s.clone(), s.clone()), p, o));
        }
        if let Some(p) = p_sid.as_ref() {
            return Some(bracket(
                IndexType::Psot,
                (Sid::min(), Sid::max()),
                (p.clone(), p.clone()),
                any_object(),
            ));
        }
        None
    }

    /// Reference values form an exact, contiguous run in OPST order, or
    /// within one predicate in POST order. Keep every datatype, subject,
    /// timestamp and metadata value in that run so a base assertion never
    /// loses its cancelling overlay op. A triple term orders by its base
    /// subject and predicate first, so the terms sharing those form a run that
    /// holds every flake the scan's handle compare can match.
    /// Literal objects keep the existing whole-graph fallback: their scan
    /// match semantics can exceed a single comparator equality class.
    fn reference_object_bounds(object: &FlakeValue) -> Option<(FlakeValue, FlakeValue)> {
        match object {
            FlakeValue::Ref(sid) => {
                Some((FlakeValue::Ref(sid.clone()), FlakeValue::Ref(sid.clone())))
            }
            FlakeValue::TripleTerm(term) => {
                let bound = |o: FlakeValue, dt: Sid| {
                    FlakeValue::TripleTerm(Box::new(fluree_db_core::TripleTermValue {
                        s: term.s.clone(),
                        p: term.p.clone(),
                        o,
                        dt,
                        lang: None,
                    }))
                };
                Some((
                    bound(FlakeValue::min(), Sid::min()),
                    bound(FlakeValue::max(), Sid::max()),
                ))
            }
            _ => None,
        }
    }

    fn bounded_object_walk(
        object: Option<&FlakeValue>,
        predicate: Option<&Sid>,
    ) -> Option<BoundedOverlayWalk> {
        let (lo, hi) = Self::reference_object_bounds(object?)?;
        Some(BoundedOverlayWalk {
            // POST leads with predicate, then object value/datatype; OPST
            // leads with object value/datatype. Both brackets span all dt
            // values before subject/history, so neither splits a fact key.
            index: if predicate.is_some() {
                IndexType::Post
            } else {
                IndexType::Opst
            },
            first: Flake::new(
                Sid::min(),
                predicate.cloned().unwrap_or_else(Sid::min),
                lo,
                Sid::min(),
                i64::MIN,
                false,
                None,
            ),
            rhs: Flake::new(
                Sid::max(),
                predicate.cloned().unwrap_or_else(Sid::max),
                hi,
                Sid::max(),
                i64::MAX,
                true,
                Some(FlakeMeta::max()),
            ),
        })
    }

    async fn open_overlay_only_fallback(
        &mut self,
        ctx: &ExecutionContext<'_>,
        s_sid: &Option<Sid>,
        p_sid: &Option<Sid>,
    ) -> Result<()> {
        let Some(overlay) = ctx.overlay else {
            self.range_iter = Some(Vec::<Flake>::new().into_iter());
            self.cursor = None;
            self.pending_cursors.clear();
            self.state = OperatorState::Open;
            return Ok(());
        };

        let to_t = ctx.to_t;
        let from_t = ctx.from_t;

        // Collect overlay flakes for this graph+index, applying the bound-term
        // equality match INSIDE the walk.
        //
        // Filtering before the copy (rather than `retain`ing afterwards) is
        // what keeps this path cheap: this fallback is reached once per probe
        // of a subject/predicate/value that is absent from the persisted
        // dictionaries, and callers such as upsert's existing-value lookup
        // issue thousands of such probes per transaction. Cloning and sorting
        // the whole graph's novelty on each one is O(novelty log novelty) per
        // call; matching first makes it a comparison-only walk with no
        // allocation for the (overwhelmingly common) non-matching flakes.
        //
        // Equivalent to the previous filter-after-resolve order:
        // `resolve_current_flakes` decides each distinct fact
        // `(s, p, o, dt, m)` independently, and an (s, p, o) equality filter
        // either keeps or drops a fact's entries as a whole — so it can never
        // separate an assertion from the retraction that cancels it.
        // A tagged bound object matches only flakes carrying the same tag.
        let bound_lang = self.pattern.dtc.as_ref().and_then(|d| d.lang_tag());
        let bounds = self.overlay_walk_bounds(s_sid, p_sid);
        let (first, rhs) = match bounds.as_ref() {
            Some((f, r)) => (Some(f), Some(r)),
            None => (None, None),
        };
        // `leftmost` must be false whenever `first` is supplied, or the seek's
        // lower bound is ignored and the walk starts at index 0 again.
        let leftmost = first.is_none();

        let mut flakes: Vec<Flake> = Vec::new();
        overlay.for_each_overlay_flake(
            self.g_id,
            self.index,
            first,
            rhs,
            leftmost,
            to_t,
            &mut |f| {
                if f.t > to_t || from_t.is_some_and(|ft| f.t < ft) {
                    return;
                }
                if let Some(s) = s_sid.as_ref() {
                    if &f.s != s {
                        return;
                    }
                }
                if let Some(p) = p_sid.as_ref() {
                    if &f.p != p {
                        return;
                    }
                }
                if let Some(o) = self.bound_o.as_ref() {
                    if &f.o != o {
                        return;
                    }
                    if let Some(lang) = bound_lang {
                        if !f
                            .m
                            .as_ref()
                            .and_then(|m| m.lang.as_deref())
                            .is_some_and(|l| l.eq_ignore_ascii_case(lang))
                        {
                            return;
                        }
                    }
                }
                flakes.push(f.clone());
            },
        );

        flakes = resolve_current_flakes(flakes, self.index);

        // Apply object bounds (post-filter) when present.
        if let Some(bounds) = self.object_bounds.as_ref() {
            let bounds = bounds.prepare();
            flakes.retain(|f| bounds.matches(&f.o, &f.dt));
        }

        self.range_iter = Some(flakes.into_iter());
        self.cursor = None;
        self.pending_cursors.clear();
        self.state = OperatorState::Open;
        Ok(())
    }
}

fn build_match_val_for_snapshot(
    ctx: &ExecutionContext<'_>,
    snapshot: &fluree_db_core::LedgerSnapshot,
    pattern: &TriplePattern,
) -> Result<RangeMatch> {
    let mut match_val = RangeMatch::new();

    let reencode_iri_subject = |iri: &Arc<str>| -> Result<Option<Sid>> {
        if let Some(store) = ctx.binary_store.as_deref() {
            if let Some(sid) = store
                .find_subject_sid(iri.as_ref())
                .map_err(|e| QueryError::Internal(format!("find_subject_sid: {e}")))?
            {
                return Ok(Some(sid));
            }
        }
        Ok(snapshot.encode_iri(iri))
    };

    let reencode_sid = |sid: &Sid| -> Option<Sid> {
        // Pattern SIDs are encoded in the primary snapshot's namespace space;
        // re-encode into `snapshot` (a per-graph snapshot may code the same IRI
        // differently) via the shared `context::reencode_sid`. The binary
        // store's own persisted subject SID, when present, takes precedence.
        if let Some(store) = ctx.binary_store.as_deref() {
            if let Some(iri) = ctx.original_snapshot.decode_sid(sid) {
                if let Ok(Some(persisted_sid)) = store.find_subject_sid(&iri) {
                    return Some(persisted_sid);
                }
            }
        }
        // Fall back to the raw SID when it can't be decoded/re-encoded: a range
        // scan can still match by raw SID (e.g. a novelty-extended namespace the
        // snapshot's map cannot yet decode).
        crate::context::reencode_sid(ctx, snapshot, sid).or_else(|| Some(sid.clone()))
    };

    match &pattern.s {
        Ref::Sid(s) => match_val.s = reencode_sid(s),
        Ref::Var(_) => {}
        Ref::Iri(iri) => match_val.s = reencode_iri_subject(iri)?,
    }

    match &pattern.p {
        Ref::Sid(p) => match_val.p = reencode_sid(p),
        Ref::Var(_) => {}
        Ref::Iri(iri) => match_val.p = snapshot.encode_iri(iri),
    }

    match &pattern.o {
        Term::Sid(o) => match_val.o = reencode_sid(o).map(FlakeValue::Ref),
        Term::Value(v) => match_val.o = Some(v.clone()),
        Term::Var(_) => {}
        Term::Iri(iri) => match_val.o = reencode_iri_subject(iri)?.map(FlakeValue::Ref),
    }

    // A bound string's datatype is part of the term: `xsd:string`, a language
    // tag's `rdf:langString`, or a custom datatype. Carry it so the range
    // reads that datatype, not every bound string as `xsd:string`.
    if let (Term::Value(FlakeValue::String(_)), Some(dtc)) = (&pattern.o, pattern.dtc.as_ref()) {
        match_val.dt = Some(datatype_in_snapshot(ctx, snapshot, dtc.datatype()));
        match_val.lang = dtc.lang_tag().map(Arc::from);
    }

    Ok(match_val)
}

/// A pattern's datatype, coded in the primary snapshot's namespace space, in
/// `snapshot`'s. A built-in namespace codes it the same in every ledger, and a
/// snapshot of the primary's ledger codes it as the primary does, so only a
/// datatype read from another ledger outside the built-in namespaces is
/// re-coded. One `snapshot` cannot code stays as it is, as the pattern's terms
/// do.
fn datatype_in_snapshot(
    ctx: &ExecutionContext<'_>,
    snapshot: &fluree_db_core::LedgerSnapshot,
    dt: &Sid,
) -> Sid {
    if crate::context::namespace_code_is_shared(dt.namespace_code)
        || snapshot.ledger_id == ctx.original_snapshot.ledger_id
    {
        return dt.clone();
    }
    crate::context::reencode_sid(ctx, snapshot, dt).unwrap_or_else(|| dt.clone())
}

/// Pre-compute which repeated-variable equality checks are needed for a pattern.
///
/// Returns `(s==o, s==p, p==o)` flags.
fn repeated_var_flags(pattern: &TriplePattern) -> (bool, bool, bool) {
    let s_var = match &pattern.s {
        Ref::Var(v) => Some(*v),
        _ => None,
    };
    let p_var = match &pattern.p {
        Ref::Var(v) => Some(*v),
        _ => None,
    };
    let o_var = match &pattern.o {
        Term::Var(v) => Some(*v),
        _ => None,
    };
    (
        s_var.is_some_and(|v| o_var == Some(v)),
        s_var.is_some_and(|v| p_var == Some(v)),
        p_var.is_some_and(|v| o_var == Some(v)),
    )
}

#[async_trait]
impl Operator for BinaryScanOperator {
    fn schema(&self) -> &[VarId] {
        &self.schema
    }

    fn record_row_facts(&mut self) -> bool {
        self.row_facts = Some(Vec::new());
        true
    }

    fn take_row_facts(&mut self) -> Option<Vec<RowFact>> {
        self.row_facts.as_mut().map(std::mem::take)
    }

    async fn open(&mut self, ctx: &ExecutionContext<'_>) -> Result<()> {
        if !self.state.can_open() {
            if self.state.is_closed() {
                return Err(QueryError::OperatorClosed);
            }
            return Err(QueryError::OperatorAlreadyOpened);
        }

        if matches!(&self.pattern.p, Ref::Sid(p) if fluree_db_core::is_rdf_reifies(p)) {
            crate::term_components::require_indexed_links(ctx)?;
        }
        // Resolve store and g_id from context.
        self.store = ctx.binary_store.clone();
        self.g_id = ctx.binary_g_id;
        // The same operator reopens per graph (GRAPH ?g, per-row probes), and
        // a pooled graph remaps the index below.
        self.index = self.planned_index;
        if let Some(bounds) = self.object_bounds.as_mut() {
            resolve_bound_datatype(bounds, ctx, self.store.as_deref());
        }
        // Over a dataset spanning ledgers the list view is not applied, and a
        // member is a value of its predicate.
        self.hide_list_members &= !ctx.is_multi_ledger();
        // History-range queries unconditionally surface `f:reifies*`
        // events: attachment lifecycle is part of ledger history and
        // hiding it would defeat the point of inspecting a history
        // window. Otherwise honor the per-query opt-in.
        self.include_system_facts = ctx.include_system_facts || self.mode.is_history();

        // Multi-graph fanout is handled by DatasetOperator, which wraps
        // BinaryScanOperator at the scan construction sites (where_plan.rs,
        // join.rs, etc.). By the time open() is called here, the context is
        // always single-graph.

        if self.store.is_none() {
            return self.open_range_fallback(ctx).await;
        }
        // The cursor path applies no policy filtering (that needs the async
        // per-flake checks and class cache of the range fallback). Under a
        // policy it may still run when the scanned predicate is statically
        // known and the view set provably cannot touch it. A wildcard
        // predicate would have to clear every predicate, so it falls back.
        if !ctx.allow_unfiltered() {
            use crate::fast_path_common::{
                policy_lane_for_predicate, PredicateFastPath, POLICY_PREDICATE_SCAN_SITE,
            };
            let (_, p_sid, _) =
                Self::extract_bound_terms_snapshot(ctx.active_snapshot, &self.pattern);
            let verdict = match p_sid.as_ref() {
                Some(p) if !self.mode.is_history() => {
                    policy_lane_for_predicate(ctx, p, POLICY_PREDICATE_SCAN_SITE)
                }
                _ => {
                    crate::fast_path_outcome::stamp_fast_path(
                        POLICY_PREDICATE_SCAN_SITE,
                        crate::fast_path_outcome::FastPathOutcome::Fallback(
                            crate::fast_path_outcome::FastPathFallback::GateDeclined,
                        ),
                    );
                    PredicateFastPath::Decline
                }
            };
            match verdict {
                PredicateFastPath::Allow => {}
                // Every flake of this predicate is hidden, so there is nothing
                // to read: with neither cursor nor range iterator the first
                // `next_batch` finalizes empty.
                PredicateFastPath::Empty => {
                    self.state = OperatorState::Open;
                    return Ok(());
                }
                PredicateFastPath::Decline => return self.open_range_fallback(ctx).await,
            }
        }

        let store = self.store.as_ref().ok_or_else(|| {
            QueryError::Internal(
                "BinaryScanOperator::open: no binary_store on ExecutionContext".into(),
            )
        })?;
        let store_ref = store.as_ref();
        // Persisted p_id → Sid table, built once per store instance.
        self.p_sids = Arc::clone(store_ref.p_sid_table());
        self.hidden_p_ids.clear();
        if self.p_is_var && !self.include_system_facts {
            self.hidden_p_ids
                .extend_from_slice(store_ref.scan_hidden_p_ids());
        }

        // Extract bound terms in snapshot namespace space and build the persisted-ID filter
        // by translating through full IRIs into store namespace space.
        let (s_sid, p_sid, o_val) =
            Self::extract_bound_terms_snapshot(ctx.active_snapshot, &self.pattern);
        self.bound_o = o_val;
        self.bound_o_encoded = None;
        self.value_o_key_range = None;
        self.term_only =
            self.bound_o.is_none() && p_sid.as_ref().is_some_and(fluree_db_core::is_rdf_reifies);
        let resolved = self.resolved_in(store_ref);
        let mut filter = Self::build_filter_from_snapshot_sids(
            ctx.active_snapshot,
            &self.pattern,
            store_ref,
            &s_sid,
            &p_sid,
            resolved.and_then(|ids| ids.subject),
        )
        .map_err(|e| QueryError::Internal(format!("build_filter: {e}")))?;

        if filter.s_id.is_none() {
            if let Some(sid) = s_sid.as_ref() {
                filter.s_id = Self::novelty_subject_id(ctx, sid);
            }
        }

        tracing::debug!(
            ?self.pattern,
            s_bound = s_sid.is_some(),
            p_bound = p_sid.is_some(),
            ?filter.s_id,
            ?filter.p_id,
            "BinaryScanOperator::open"
        );

        self.unresolved_bound_subject_iri = if s_sid.is_some() && filter.s_id.is_none() {
            match &self.pattern.s {
                Ref::Iri(iri) => Some(Arc::clone(iri)),
                Ref::Sid(sid) => ctx.original_snapshot.decode_sid(sid).map(Arc::from),
                Ref::Var(_) => None,
            }
        } else {
            None
        };

        // Bound-object fast path: if the triple pattern has a constant object, encode it into
        // (o_type, o_key) so the cursor can seek directly to the relevant leaf range.
        //
        // This is safe for graph pattern matching (RDF term equality is type-aware), and avoids
        // pathological full-predicate scans like `?paper <publishedIn> "SIGIR"`.
        //
        // For overlay/novelty queries, we keep this conservative: if the value isn't present in
        // the persisted dictionaries, fall back to overlay-only to avoid a wide base scan.
        let mut object_slices: Vec<ObjectSlice> = Vec::new();
        if let Some(bound_o) = self.bound_o.as_ref() {
            let dtc = self.pattern.dtc.as_ref();
            let lang = dtc.and_then(|d| d.lang_tag());
            let dt_sid = dtc.map(fluree_db_core::DatatypeConstraint::datatype);
            let dict_novelty = ctx.dict_novelty.as_ref();
            let stats_view = cached_stats_view_for_db(
                fluree_db_core::GraphDbRef::new(
                    ctx.active_snapshot,
                    self.g_id,
                    ctx.overlay(),
                    ctx.to_t,
                )
                .with_runtime_small_dicts_opt(ctx.runtime_small_dicts),
                self.store.as_ref(),
                // Scan-time datatype narrowing only — never semantic elision.
                false,
            );
            // A pool probe or quad scan reads every pooled graph, so it
            // narrows only by encodings that mean the same in each: no
            // datatype inferred from this graph's stats, and no arena handle,
            // which is local to a (graph, predicate).
            let graph_local_ok = !self.spans_pool();
            let mut inferred_dt_sid = if dt_sid.is_none() && lang.is_none() && graph_local_ok {
                filter.p_id.and_then(|p_id| {
                    infer_exact_datatype_sid_from_stats(
                        stats_view.as_deref(),
                        self.g_id,
                        RuntimePredicateId::from_u32(p_id),
                        bound_o,
                    )
                })
            } else {
                None
            };

            // Statistics can't prove a property holds only arena decimals:
            // `DECIMAL` also counts inline decimals, and a `main` root's NumBig
            // statistics are UNKNOWN. Prove the row encoding (and, by value,
            // the arena contents) instead. Limit this additional proof to
            // current, indexed reads; novelty and historical reads retain the
            // general numeric matcher.
            if graph_local_ok
                && dt_sid.is_none()
                && inferred_dt_sid.is_none()
                && lang.is_none()
                && matches!(bound_o, FlakeValue::Decimal(_))
                && !self.pattern.s_bound()
                && !self.mode.is_history()
                && ctx.to_t >= store_ref.max_t()
                && !crate::fast_path_common::graph_has_novelty(ctx, self.g_id)
                && !decimal_seeks_disabled()
            {
                if let Some(p_id) = filter.p_id {
                    if predicate_is_decimal_only(store_ref, self.g_id, p_id) {
                        inferred_dt_sid = Some(Sid::new(namespaces::XSD, xsd_names::DECIMAL));
                    }
                }
            }

            // An untyped string that stats couldn't pin to a single datatype:
            // the predicate has langString and/or multiple string-compatible
            // datatypes, so we can't build one tight (o_type, o_key) seek.
            let untyped_string = dt_sid.is_none()
                && lang.is_none()
                && inferred_dt_sid.is_none()
                && matches!(bound_o, FlakeValue::String(_));

            // A bare integer or double matches every numeric datatype holding an
            // equal value, so seek each numeric datatype the predicate carries
            // (each one there is, with no predicate or no observed set).
            let untyped_number = dt_sid.is_none()
                && lang.is_none()
                && matches!(bound_o, FlakeValue::Long(_) | FlakeValue::Double(_));
            let numeric_slices = if untyped_number {
                let observed = filter
                    .p_id
                    .filter(|_| graph_local_ok)
                    .and_then(|p_id| observed_datatypes(stats_view.as_deref(), self.g_id, p_id));
                untyped_numeric_slices(
                    store_ref,
                    self.g_id,
                    filter.p_id,
                    observed,
                    bound_o,
                    graph_local_ok && !self.mode.is_history() && ctx.to_t >= store_ref.max_t(),
                )
            } else {
                None
            };

            if let FlakeValue::Ref(sid) = bound_o {
                // Refs carry no datatype/lang, so they bypass the literal-value
                // machinery and resolve snapshot-aware (decode_sid → store IRI
                // lookup) via `subject_ref_to_s_id` — mirroring the subject path
                // (`build_filter_from_snapshot_sids`) and the count path. A raw
                // `Term::Sid` whose namespace code the store can't decode is thus
                // not mistaken for absent. `Ok(None)` is a conclusive base miss.
                let s_id = match resolved.and_then(|ids| ids.object) {
                    Some(s_id) => Ok(Some(s_id)),
                    None => {
                        subject_ref_to_s_id(ctx.active_snapshot, store_ref, &Ref::Sid(sid.clone()))
                    }
                };
                match s_id {
                    Ok(Some(s_id)) => {
                        filter.o_type = Some(OType::IRI_REF.as_u16());
                        filter.o_key = Some(s_id);
                        self.bound_o_encoded = Some((OType::IRI_REF.as_u16(), s_id));
                    }
                    Ok(None) => return self.open_overlay_only_fallback(ctx, &s_sid, &p_sid).await,
                    // Genuine error — keep correctness by leaving the filter un-narrowed.
                    Err(_) => {}
                }
            } else if untyped_string {
                // All string datatypes/langs share one interned string id, so set it
                // as the `o_key` filter (o_type left wild). POST orders
                // (p_id, o_type, o_key), so o_key without o_type is NOT a tight key
                // range — the cursor still scans the predicate's broad leaf range and
                // loads candidate leaflets, but `filter_batch` drops rows whose o_key
                // differs *before* value decode. Leaflets emptied by that filter
                // return no batch, so they incur neither the per-leaflet fuel charge
                // nor a dict decode — cutting the dominant cost while the value
                // post-filter preserves lenient matching across string datatypes/langs
                // (overlay rows are filtered the same way, so novelty langStrings
                // aren't dropped). Mirrors the untyped-numeric o_key prefilter. An
                // absent string can't be in the base dict at all → overlay-only.
                if let FlakeValue::String(s) = bound_o {
                    match store_ref.find_string_id(s) {
                        Ok(Some(str_id)) => filter.o_key = Some(str_id as u64),
                        Ok(None) => {
                            return self.open_overlay_only_fallback(ctx, &s_sid, &p_sid).await
                        }
                        Err(_) => {}
                    }
                }
            } else if let Some(slices) = numeric_slices {
                match slices.as_slice() {
                    [] => {
                        stamp_bare_number_seek(true);
                        return self.open_overlay_only_fallback(ctx, &s_sid, &p_sid).await;
                    }
                    [(o_type, o_key)] => {
                        stamp_bare_number_seek(true);
                        filter.o_type = Some(o_type.as_u16());
                        filter.o_key = *o_key;
                    }
                    _ => object_slices = slices,
                }
            } else if untyped_number {
                // A non-finite value has no key; scan unnarrowed under the
                // decoded-value filter.
                stamp_bare_number_seek(false);
            } else {
                let encoded = match (dt_sid.or(inferred_dt_sid.as_ref()), lang) {
                    (Some(dt_sid), lang) => {
                        // Decimal arena handles are local to (graph, predicate).
                        // Only an explicit decimal constraint or the singleton
                        // datatype/encoding proof above licenses a point lookup:
                        // an untyped mixed numeric predicate can also match an
                        // integer/double representation of the same value.
                        // Distinguish an absent value from ambiguous legacy
                        // scale aliases. Only a conclusive miss may skip base
                        // rows; novelty still goes through the decoded fallback.
                        if let FlakeValue::Decimal(value) = bound_o {
                            if *dt_sid == Sid::new(namespaces::XSD, xsd_names::DECIMAL)
                                && graph_local_ok
                                && !self.mode.is_history()
                                // The arena reflects the index at max_t. It keeps
                                // retracted values today, but an absent handle only
                                // proves absence for reads at or after that point.
                                && ctx.to_t >= store_ref.max_t()
                                && !decimal_seeks_disabled()
                            {
                                decimal_object_key(store_ref, self.g_id, filter.p_id, value)
                            } else {
                                value_to_otype_okey(
                                    bound_o,
                                    dt_sid,
                                    lang,
                                    store_ref,
                                    dict_novelty,
                                    None,
                                )
                            }
                        } else {
                            value_to_otype_okey(
                                bound_o,
                                dt_sid,
                                lang,
                                store_ref,
                                dict_novelty,
                                None,
                            )
                        }
                    }
                    // Refs and untyped strings are handled above; this is reached
                    // for untyped non-string values (numeric/bool/date/…).
                    (None, None) => value_to_otype_okey_simple(bound_o, store_ref),
                    (None, Some(_lang)) => Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "lang tag requires datatype constraint",
                    )),
                };

                match encoded {
                    Ok((ot, key)) => {
                        filter.o_type = Some(ot.as_u16());
                        filter.o_key = Some(key);
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                        // Value absent from base dict; overlay-only still checks novelty.
                        return self.open_overlay_only_fallback(ctx, &s_sid, &p_sid).await;
                    }
                    Err(_) => {
                        // If encoding fails, keep correctness by leaving the filter un-narrowed.
                    }
                }
            }
        }

        // If a subject/predicate is bound but not present in the binary dictionaries
        // (common when querying freshly-inserted novelty before the next index build),
        // a binary scan would devolve into a full index scan because the filter can't
        // constrain by IDs.
        //
        // IMPORTANT: RangeProvider-based scans also require dictionary IDs to constrain
        // base index scans. If a SID isn't in the base dictionaries, a range scan can
        // still devolve into a wide base scan. In this case we want an **overlay-only**
        // fallback to return only novelty matches.
        if p_sid.is_some() && filter.p_id.is_none() {
            return self.open_overlay_only_fallback(ctx, &s_sid, &p_sid).await;
        }
        if s_sid.is_some() && filter.s_id.is_none() && self.unresolved_bound_subject_iri.is_none() {
            return self.open_overlay_only_fallback(ctx, &s_sid, &p_sid).await;
        }

        // Last chance to narrow before falling back to the widened walk below.
        //
        // `build_filter_from_snapshot_sids` resolves `Ref::Sid` through
        // `ctx.active_snapshot`, but a pattern SID is encoded against
        // `ctx.original_snapshot` (see `reencode_sid`). In a per-graph context the
        // two namespace tables differ, so the filter lookup either used the wrong
        // IRI or never ran — leaving a decoded IRI that was never actually probed
        // against the store's subject dictionary. Probe it here with the IRI the
        // pattern really means:
        //
        // - `Ok(Some)` — narrow to `s_id` and drop the per-row IRI comparison. The
        //   subject dictionary is a bijection over the namespaces `find_subject_id`
        //   consults, so filtering on `s_id` selects exactly the rows the row-by-row
        //   `resolve_subject_iri(..) == target_iri` check would have kept.
        // - `Ok(None)` — a conclusive base miss, so novelty is the only place the
        //   subject can be. Same standard the bound-object `Ref` arm above already
        //   applies, and the same one `generate_upsert_deletions` relies on.
        // - `Err(_)` — the dictionary could not answer; absence stays undecidable
        //   and the widened scan below remains the correct (if slow) answer.
        //
        // Skipping this made an absent bound subject cost a full predicate-partition
        // walk with a dictionary lookup per row — O(partition), not O(1). It is not
        // an upsert-only path: `join.rs` and `optional.rs` rebind a correlated
        // subject to `Ref::Iri` per driving row, so every non-batched probe for a
        // missing subject paid it.
        //
        // What the filter has looked up and missed is not looked up again: an
        // IRI it looked up whole, or the parts of `s_sid`.
        if let Some(target_iri) = self.unresolved_bound_subject_iri.clone() {
            let found = match (&self.pattern.s, s_sid.as_ref()) {
                (Ref::Iri(_), _) => Ok(None),
                (_, Some(sid)) => store_ref.find_subject_id_after_parts_miss(
                    sid.namespace_code,
                    &sid.name,
                    &target_iri,
                ),
                _ => store_ref.find_subject_id(&target_iri),
            };
            match found {
                Ok(Some(s_id)) => {
                    filter.s_id = Some(s_id);
                    self.unresolved_bound_subject_iri = None;
                }
                Ok(None) => return self.open_overlay_only_fallback(ctx, &s_sid, &p_sid).await,
                Err(_) => {}
            }
        }

        if self.unresolved_bound_subject_iri.is_some() && filter.p_id.is_some() {
            self.index = IndexType::Psot;
        }

        let mut order = index_type_to_sort_order(self.index);
        // Decode only columns needed for correctness:
        // - `o_i`, a row's list place, only for hiding list members, for
        //   history, and for a union member's recorded facts, where two list
        //   members of one value are two facts. A row's value never depends
        //   on it, so a scan of a property holding lists decodes no list
        //   places; the cursor adds them where it reads them, merging novelty
        //   and replaying history.
        // - `t` is only required for history mode
        let mut output = ColumnSet::CORE;
        if self.hide_list_members || self.mode.is_history() || self.row_facts.is_some() {
            output.insert(ColumnId::OI);
        }
        if self.mode.is_history() || inline_ops_need_t(&self.inline_ops) {
            output.insert(ColumnId::T);
        }
        let projection = ColumnProjection {
            output,
            internal: ColumnSet::EMPTY,
        };

        // Get branch manifest (clone into Arc for cursor ownership).
        let store_arc = Arc::clone(self.store.as_ref().expect("store set above"));
        let store_ref = store_arc.as_ref();
        let tree = if self.spans_pool() {
            let pooled = order.pooled();
            store_ref
                .pool_branch(pooled)
                .map(|branch| fluree_db_binary_index::GraphTree {
                    branch: Arc::clone(branch),
                    order: pooled,
                    g_filter: None,
                })
        } else if order == RunSortOrder::Post
            && store_ref.is_pooled(self.g_id)
            && filter.o_key.is_some()
            && object_slices.is_empty()
            && self.object_bounds.is_none()
        {
            // One exact object value: the graph's own GSPO rows, filtered to
            // (p, o), cost at most the graph's size, where the pooled POST range
            // for (p, o) spans every pooled graph. With p and o fixed both come
            // back ordered by subject.
            store_ref.pool_branch(RunSortOrder::Gspo).map(|branch| {
                fluree_db_binary_index::GraphTree {
                    branch: Arc::clone(branch),
                    order: RunSortOrder::Gspo,
                    g_filter: Some(self.g_id),
                }
            })
        } else {
            store_ref.graph_tree(self.g_id, order)
        };
        let Some(tree) = tree else {
            // The index root may omit graphs (or specific sort orders) that have
            // zero indexed rows. Queries over such graphs should return empty
            // results (or overlay-only results when novelty is present), not
            // fail with an internal error.
            return self.open_overlay_only_fallback(ctx, &s_sid, &p_sid).await;
        };
        // A pooled graph reads the pooled tree filtered to the graph. With the
        // graph fixed, the pooled order's rows arrive in its base order, so
        // that base is the index the overlay ops are sorted and cached by.
        if let Some(g_id) = tree.g_filter {
            filter.g_id = Some(g_id);
            self.index = sort_order_to_index_type(tree.order);
        }
        order = tree.order;
        let branch = tree.branch;

        // If this scan has range bounds on the object variable and we're scanning in POST order,
        // narrow the cursor's leaf range by object-key range. Two cases are safe:
        //   - **Temporal** types: comparison is within-type, so a cross-type value
        //     can't satisfy the filter — dropping it via narrowing is harmless.
        //   - **A uniform, order-preserving numeric predicate with no overlay**:
        //     no other-typed base rows exist and no novelty can introduce a
        //     cross-type match (see the numeric block below).
        // SPARQL numeric comparison is otherwise cross-type (an integer bound
        // matches double/decimal values under different o_types), so numeric
        // narrowing is gated on those preconditions.
        let mut range_min_okey: Option<u64> = None;
        let mut range_max_okey: Option<u64> = None;
        let mut range_o_type: Option<u16> = None;
        let mut bound_slices = false;
        let mut term_o_key_range: Option<(u64, u64)> = None;
        if order.base() == RunSortOrder::Post && filter.p_id.is_some() && self.bound_o.is_none() {
            if self.term_only && filter.o_type.is_none() {
                filter.o_type = Some(OType::TRIPLE_TERM.as_u16());
            }
            if let (Some(bounds), Some(p_id)) = (self.object_bounds.as_ref(), filter.p_id) {
                // A term-predicate bound is one contiguous handle interval:
                // handles are `(inner p_id << 32) | seq`.
                if let Some(sid) = bounds.term_predicate.as_ref() {
                    if let Some(p) = store_ref
                        .sid_to_iri(sid)
                        .and_then(|iri| store_ref.find_predicate_id(&iri))
                    {
                        let (lo, hi) = fluree_db_core::triple_term::term_handle_range(p);
                        let ot = OType::TRIPLE_TERM.as_u16();
                        range_o_type = Some(ot);
                        range_min_okey = Some(lo);
                        range_max_okey = Some(hi);
                        filter.o_type = Some(ot);
                        term_o_key_range = Some((lo, hi));
                    }
                }
                // Only numeric bounds can target a numeric predicate; gate the
                // manifest extent probe (which may open ≤2 boundary leaves) on
                // that so temporal/string range scans don't pay for it.
                let has_numeric_bound = |b: &Option<(FlakeValue, bool)>| {
                    matches!(
                        b,
                        Some((
                            FlakeValue::Long(_)
                                | FlakeValue::BigInt(_)
                                | FlakeValue::Decimal(_)
                                | FlakeValue::Double(_),
                            _
                        ))
                    )
                };
                // Numeric range narrowing is unsafe in general (cross-type:
                // `?o > 10` matches integer 11 AND decimal 11.5, stored under
                // different o_types). It's safe only when the predicate is
                // *uniformly* one order-preserving numeric type, in the index
                // and in novelty:
                //
                // - **Uniform base** (manifest extent min_o_type == max_o_type,
                //   o_key-ordered — any inline integer subtype, double/float, or
                //   inline decimal) means no other-typed *base* rows to miss.
                // - **Uniform novelty** is required because novelty can add a
                //   matching value of a *different* type (e.g. integer 100 to a
                //   decimal predicate). Its translated overlay op sorts outside
                //   the narrowed o_type/o_key window and would be dropped before
                //   the post-filter could rescue it. (Temporal narrowing doesn't
                //   need this: cross-type values can't satisfy a temporal filter,
                //   so dropping them is harmless.) With such an op pending we
                //   fall back to the full base scan + overlay merge + post-filter.
                //
                // The post-filter below stays as the correctness backstop.
                // A history read emits every event, including types no live
                // row holds, so only a snapshot read is narrowed.
                let numeric_uniform_ot = if (has_numeric_bound(&bounds.lower)
                    || has_numeric_bound(&bounds.upper))
                    && ctx.reads_exactly_one_graph()
                    && !ctx.is_history_range()
                    && !self.mode.is_history()
                {
                    let replay_to = (ctx.to_t < store_ref.max_t()).then_some(ctx.to_t);
                    let uniform = crate::fast_count::predicate_uniform_o_type(
                        store_ref, self.g_id, p_id, replay_to,
                    )
                    .map(OType::from_u16)
                    .filter(|ot| crate::fast_count::otype_okey_order_comparable(*ot));
                    match uniform {
                        Some(ot) if ctx.overlay_free_single_graph() => Some(ot),
                        // The context's own overlay is this scan's graph's.
                        Some(ot)
                            if self.g_id == ctx.binary_g_id
                                && matches!(
                                    ctx.active_graphs(),
                                    crate::dataset::ActiveGraphs::Single
                                )
                                && predicate_novelty_all_of_type(
                                    ctx,
                                    store_ref,
                                    self.g_id,
                                    p_id,
                                    ot.as_u16(),
                                )? =>
                        {
                            Some(ot)
                        }
                        _ => None,
                    }
                } else {
                    None
                };
                if let Some(pred_ot) = numeric_uniform_ot {
                    let enc = |v: &FlakeValue| {
                        crate::fast_count::encode_numeric_threshold_for_otype(pred_ot, v)
                    };
                    if let Some((v, _inclusive)) = bounds.lower.as_ref() {
                        range_min_okey = enc(v);
                    }
                    if let Some((v, _inclusive)) = bounds.upper.as_ref() {
                        range_max_okey = enc(v);
                    }
                    if range_min_okey.is_some() || range_max_okey.is_some() {
                        stamp_numeric_range_seek();
                        range_o_type = Some(pred_ot.as_u16());
                        filter.o_type = Some(pred_ot.as_u16());
                    }
                }

                // Temporal range narrowing (within-type comparison, always safe).
                // Skipped if the numeric-uniform branch above already narrowed.
                if numeric_uniform_ot.is_none() {
                    let supports_range = |ot: OType| -> bool {
                        matches!(
                            ot,
                            OType::XSD_DATE
                                | OType::XSD_DATE_TIME
                                | OType::XSD_TIME
                                | OType::XSD_G_YEAR
                                | OType::XSD_G_YEAR_MONTH
                                | OType::XSD_G_MONTH
                                | OType::XSD_G_DAY
                                | OType::XSD_G_MONTH_DAY
                        )
                    };

                    let encode = |v: &FlakeValue| -> Option<(u16, u64)> {
                        let (ot, key) = value_to_otype_okey_simple(v, store_ref).ok()?;
                        supports_range(ot).then_some((ot.as_u16(), key))
                    };

                    let mut ot: Option<u16> = None;
                    if let Some((v, _inclusive)) = bounds.lower.as_ref() {
                        if let Some((o_type, key)) = encode(v) {
                            ot = Some(o_type);
                            range_min_okey = Some(key);
                        }
                    }
                    if let Some((v, _inclusive)) = bounds.upper.as_ref() {
                        if let Some((o_type, key)) = encode(v) {
                            if ot.is_some() && ot != Some(o_type) {
                                // Mixed type bounds; don't attempt range narrowing.
                                ot = None;
                                range_min_okey = None;
                                range_max_okey = None;
                            } else {
                                ot = Some(o_type);
                                range_max_okey = Some(key);
                            }
                        }
                    }

                    if let Some(o_type) = ot {
                        range_o_type = Some(o_type);
                        // Also set the filter o_type so directory-level pre-skip can eliminate non-matching leaflets.
                        filter.o_type = Some(o_type);
                        // `<`, `<=`, `>` and `>=` also order an `xsd:string` row
                        // against a temporal bound, reading it as a value of that
                        // type, so seek that slice too, unranged (string ids are
                        // not in date order). `=` never equates the two, so its
                        // seek stays on the temporal slice.
                        if bounds.temporal_string_ordering {
                            object_slices =
                                vec![(OType::from_u16(o_type), None), (OType::XSD_STRING, None)];
                            bound_slices = true;
                        }
                    }
                }

                // Integer EQUALITY bounds (`FILTER(?v = 4112)`, the id-lookup
                // shape) narrow to a point seek. Cross-type numeric equality
                // is the hazard (an `xsd:double 4112.0` row matches the
                // decoded filter but lives in a different POST region), so
                // the seek only engages when every persisted leaflet AND
                // every overlay op for this predicate carries the candidate
                // o_type — then no other representation can exist and the
                // point range is exact. Mixed or unverifiable predicates keep
                // the broad scan + decoded filter. Under live novelty this is
                // what keeps a specific-value lookup at seek speed instead of
                // a full predicate scan (BUG-1b).
                if range_min_okey.is_none() && range_max_okey.is_none() {
                    if let (Some((lo, true)), Some((hi, true))) =
                        (bounds.lower.as_ref(), bounds.upper.as_ref())
                    {
                        if lo == hi && matches!(lo, FlakeValue::Long(_)) {
                            if let (Ok((ot, key)), Some(p_id)) =
                                (value_to_otype_okey_simple(lo, store_ref), filter.p_id)
                            {
                                let ot16 = ot.as_u16();
                                if predicate_otype_uniform(ctx, store_ref, self.g_id, p_id, ot16)? {
                                    range_o_type = Some(ot16);
                                    range_min_okey = Some(key);
                                    range_max_okey = Some(key);
                                    filter.o_type = Some(ot16);
                                }
                            }
                        }
                    }
                }

                // A string bound admits only `xsd:string` objects (plus, when
                // it orders against temporals, the temporal types its strings
                // parse as), so seek those slices rather than read every type
                // the predicate holds: tagged and otherwise-typed strings sort
                // into other o_types. An equality seeks its one string id, as
                // `?s <p> "a"` does. A bound already narrowed above (a date
                // on the other side) keeps that narrowing.
                let narrowed =
                    range_o_type.is_some() || range_min_okey.is_some() || range_max_okey.is_some();
                // An `=` against a typed literal (`"x"^^ex:T`) seeks its one
                // term, as `?s <p> "x"^^ex:T` does; a string or datatype the
                // index has never held is in novelty or nowhere.
                if let (Some(typed), Some((FlakeValue::String(_), _))) =
                    (bounds.string_datatype.as_ref(), bounds.lower.as_ref())
                {
                    stamp_typed_string_bound_seek();
                    let (value, _) = bounds.lower.as_ref().expect("matched above");
                    let encoded = match typed.sid() {
                        Some(dt) => value_to_otype_okey(
                            value,
                            dt,
                            None,
                            store_ref,
                            ctx.dict_novelty.as_ref(),
                            None,
                        ),
                        None => Err(std::io::Error::new(
                            std::io::ErrorKind::Unsupported,
                            "typed bound's datatype not resolved",
                        )),
                    };
                    match encoded {
                        Ok((ot, key)) => {
                            filter.o_type = Some(ot.as_u16());
                            filter.o_key = Some(key);
                        }
                        Err(e)
                            if matches!(
                                e.kind(),
                                std::io::ErrorKind::NotFound | std::io::ErrorKind::Unsupported
                            ) =>
                        {
                            return self.open_overlay_only_fallback(ctx, &s_sid, &p_sid).await;
                        }
                        Err(e) => return Err(QueryError::from_io("typed string bound", e)),
                    }
                } else if let Some(otypes) = bounds.string_bound_otypes().filter(|_| !narrowed) {
                    stamp_string_bound_seek();
                    let point = match (&bounds.lower, &bounds.upper) {
                        (
                            Some((lo @ FlakeValue::String(_), true)),
                            Some((hi @ FlakeValue::String(_), true)),
                        ) if lo == hi && otypes == [OType::XSD_STRING] => Some(lo),
                        _ => None,
                    };
                    let encoded = point.map(|s| {
                        value_to_otype_okey(
                            s,
                            &Sid::xsd_string(),
                            None,
                            store_ref,
                            ctx.dict_novelty.as_ref(),
                            None,
                        )
                    });
                    match encoded {
                        Some(Ok((ot, key))) => {
                            filter.o_type = Some(ot.as_u16());
                            filter.o_key = Some(key);
                        }
                        // Absent from the base dictionary; only novelty can hold it.
                        Some(Err(e)) if e.kind() == std::io::ErrorKind::NotFound => {
                            return self.open_overlay_only_fallback(ctx, &s_sid, &p_sid).await;
                        }
                        _ => match otypes.as_slice() {
                            [ot] => filter.o_type = Some(ot.as_u16()),
                            _ => {
                                object_slices = otypes.into_iter().map(|ot| (ot, None)).collect();
                                bound_slices = true;
                            }
                        },
                    }
                }
            }
        }

        // Create cursor. If any of (s_id, p_id, o_type, o_key) are bound OR we have a
        // temporal object-key range (POST + bounds), construct a narrow min/max key range
        // so we can seek into the branch manifest rather than scanning all leaves.
        self.term_o_key_range = term_o_key_range;
        self.value_o_key_range = range_o_type
            .filter(|_| term_o_key_range.is_none())
            .filter(|_| range_min_okey.is_some() || range_max_okey.is_some())
            .map(|ot| {
                (
                    ot,
                    range_min_okey.unwrap_or(0),
                    range_max_okey.unwrap_or(u64::MAX),
                )
            });

        // Inner-subject / inner-object bounds on a term variable: encode
        // them once here and compare each handle's dictionary key in the
        // row loop. A component the dictionaries do not hold names no
        // interned term, so no base row can match; only novelty remains.
        self.term_key_filter = None;
        if let Some(bounds) = self
            .object_bounds
            .as_ref()
            .filter(|b| b.has_term_component_bounds())
        {
            match encode_term_key_filter(bounds, store_ref, ctx.dict_novelty.as_ref()) {
                Ok(f) => self.term_key_filter = Some(f),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    return self.open_overlay_only_fallback(ctx, &s_sid, &p_sid).await;
                }
                // Unencodable: the row loop decodes and checks the term.
                Err(_) => {}
            }
        }

        // A pooled graph's rows are contiguous in the pooled GSPO, so the
        // graph alone narrows the leaves a scan of it routes.
        let use_range = |filter: &BinaryFilter| {
            filter.g_id.is_some()
                || filter.s_id.is_some()
                || filter.p_id.is_some()
                || filter.o_type.is_some()
                || filter.o_key.is_some()
                || range_min_okey.is_some()
                || range_max_okey.is_some()
        };

        // A bare number spanning several numeric datatypes seeks each slice
        // with its own cursor, drained in turn.
        let slice_filters = object_slice_filters(order, filter, &object_slices);
        if !object_slices.is_empty() && !bound_slices {
            stamp_bare_number_seek(slice_filters.len() > 1);
        }
        let open_cursor = |filter: BinaryFilter| {
            if !use_range(&filter) {
                let cursor = BinaryCursor::scan_all(
                    Arc::clone(&store_arc),
                    order,
                    Arc::clone(&branch),
                    filter,
                    projection,
                )
                .with_tracker(ctx.tracker.clone());
                return (cursor, None);
            }
            // The temporal key range bounds the temporal slice only, not an
            // `xsd:string` slice sought beside it.
            let in_range = filter.o_type.is_none() || filter.o_type == range_o_type;
            let (range_min_okey, range_max_okey) = if in_range {
                (range_min_okey, range_max_okey)
            } else {
                (None, None)
            };
            let min_key = RunRecordV2 {
                s_id: SubjectId(filter.s_id.unwrap_or(0)),
                o_key: filter.o_key.or(range_min_okey).unwrap_or(0),
                p_id: filter.p_id.unwrap_or(0),
                t: 0,
                o_i: 0,
                o_type: filter.o_type.or(range_o_type).unwrap_or(0),
                g_id: if self.spans_pool() { 0 } else { self.g_id },
            };
            let max_key = RunRecordV2 {
                s_id: SubjectId(filter.s_id.unwrap_or(u64::MAX)),
                o_key: filter.o_key.or(range_max_okey).unwrap_or(u64::MAX),
                p_id: filter.p_id.unwrap_or(u32::MAX),
                t: u32::MAX,
                o_i: LIST_INDEX_NONE,
                o_type: filter.o_type.or(range_o_type).unwrap_or(u16::MAX),
                g_id: if self.spans_pool() {
                    GraphId::MAX
                } else {
                    self.g_id
                },
            };
            let cursor = BinaryCursor::new(
                Arc::clone(&store_arc),
                order,
                Arc::clone(&branch),
                &min_key,
                &max_key,
                filter,
                projection,
            )
            .with_tracker(ctx.tracker.clone());
            (cursor, Some((min_key, max_key)))
        };
        let mut cursors: Vec<(BinaryCursor, Option<(RunRecordV2, RunRecordV2)>)> =
            slice_filters.into_iter().map(open_cursor).collect();

        // Overlay: translate novelty flakes to OverlayOp and attach to cursor.
        //
        // The WHOLE-graph translation + sort is a pure function of (overlay
        // epoch, graph, index) within one execution, and per-row join probes
        // re-open a scan per left row — so the whole-graph product is memoized
        // in the execution context and shared across cursors (see
        // `OverlayOpsCache`). Bounded (subject-/predicate-bracketed) products
        // are deliberately NOT memoized: a bounded walk is a sub-microsecond
        // seek even on a miss, while nested-loop probes bind a DIFFERENT
        // subject per left row — memoizing per-scope products would grow the
        // map by one entry per probed subject for the whole execution, with no
        // eviction, to save ~a microsecond on a duplicate probe.
        //
        // A drained overlay (a cached handle after an index install) has
        // nothing to merge. This asks the overlay itself rather than
        // `overlay_has_novelty`, which also trusts a zero epoch: this block is
        // the scan's only overlay merge, so a wrong answer here drops rows
        // instead of declining a fast path.
        if self.quad.is_none() && ctx.overlay.is_some_and(|o| !o.is_effectively_empty()) {
            let epoch = ctx.overlay().epoch();
            // A bound subject (or, failing that, a bound predicate) turns the
            // translation from a whole-novelty walk into a seek. Without it the
            // cost of opening ANY scan is O(accumulated novelty): under
            // sustained writes every commit bumps the overlay epoch and `to_t`,
            // so both the per-execution and the cross-query memo miss on every
            // transaction and every query, and the bound term is only applied
            // afterwards by `overlay_window_for_range` — a binary search over an
            // array that cost O(novelty) to build (fluree/db#1722).
            // A subject stays the leading bound for per-row probes. With no
            // subject, use both predicate and reference object when available:
            // translating a whole predicate discards the selective object bound.
            let bounded = if s_sid.is_none() {
                Self::bounded_object_walk(self.bound_o.as_ref(), p_sid.as_ref())
            } else {
                None
            }
            .or_else(|| Self::bounded_overlay_walk(&s_sid, &p_sid, self.bound_o.as_ref()));

            let translate_span = tracing::debug_span!(
                "overlay_translate",
                g_id = self.g_id,
                index = ?self.index,
                bounded = bounded.is_some(),
                fallback = tracing::field::Empty,
                cache_hit = tracing::field::Empty,
                segments = tracing::field::Empty,
                ops_len = tracing::field::Empty,
            );
            let _translate_guard = translate_span.enter();

            // Warm probe for the whole-graph product at (epoch, g_id, index):
            // the per-execution memo, then the cross-query
            // `global_translation_cache`. Returns only what is already warm —
            // it NEVER builds — so the bounded branch below can consult it
            // without ever paying an O(novelty) translate for a product it
            // didn't need. A global hit is promoted into the per-execution
            // memo so nested-loop reopens against the same execution hit the
            // cheaper layer.
            // Single source of truth for the cross-query key, shared by the
            // warm probe and the build path below so the two can never
            // disagree on a key dimension.
            // The cross-query layer is keyed on the overlay's process-unique
            // content version, never its epoch: a `StagedLedger` reports the
            // very epoch and `to_t` the committed novelty reports right after
            // its flakes commit, so an epoch key would serve the staged
            // translation (ids from a view-local dictionary) for the
            // committed state. An overlay that cannot vouch for a content
            // version is not cached across queries at all.
            let content_version = ctx.overlay().content_version();
            let make_global_key = |content_version: u64| GlobalTranslationKey {
                ledger_id: ctx.active_snapshot.ledger_id.as_str().into(),
                snapshot_t: ctx.active_snapshot.t,
                content_version,
                store_id: store_arc.store_id(),
                to_t: ctx.to_t,
                g_id: self.g_id,
                index: self.index,
                decimal_encoding: store_arc.decimal_encoding(),
                num_big_typing: store_arc.num_big_typing(),
            };

            let warm_whole_product = || -> Option<Arc<TranslatedOverlayOps>> {
                let cache_key = (epoch, self.g_id, self.index, OverlayWalkScope::Whole);
                {
                    let cache = ctx
                        .translated_overlay_cache
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if let Some(hit) = cache.get(&cache_key) {
                        translate_span.record("cache_hit", true);
                        return Some(Arc::clone(hit));
                    }
                }
                let hit = global_translation_cache().get(&make_global_key(content_version?))?;
                translate_span.record("cache_hit", true);
                ctx.translated_overlay_cache
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .insert(cache_key, Arc::clone(&hit));
                Some(hit)
            };

            // The whole-graph product: the warm layers above, then a fresh
            // build (inserted into both cache layers). Taken when nothing
            // brackets the walk, and as the selectivity-guard fallback below.
            let whole_graph_product = || {
                if let Some(hit) = warm_whole_product() {
                    return hit;
                }
                translate_span.record("cache_hit", false);
                // `overlay_segments` allocates, so only pay for it when a
                // subscriber is actually recording this span.
                if !translate_span.is_disabled() {
                    translate_span
                        .record("segments", ctx.overlay().overlay_segments(self.g_id).len());
                }
                // Cross-query layer: the translation is also stable across
                // executions for the same (ledger, snapshot, overlay epoch,
                // store, to_t) state — large overlays (reasoning
                // materializations) cost O(overlay × dict lookups) to
                // translate, which would otherwise put a flat multi-second
                // floor under every query at scale.
                let global_key = content_version.map(make_global_key);
                // Segment-aware path (raw Novelty): assemble from
                // per-segment caches so a write burst re-translates only
                // new segments. Falls back to the whole-graph translate
                // for non-segment-native overlays or an uncacheable
                // segment. Both paths return ops sorted by `order`; the
                // merged product is then resolved + cached per epoch.
                let (mut ops, mut untranslated, ephemeral_preds) = match collect_segment_merged_ops(
                    ctx, &store_arc, self.g_id, self.index, ctx.to_t,
                ) {
                    Some(triple) => triple,
                    None => {
                        let (mut ops, untrans, eph) = translate_overlay_flakes_with_untranslated(
                            ctx.overlay(),
                            &store_arc,
                            ctx.dict_novelty.as_ref(),
                            ctx.runtime_small_dicts,
                            ctx.to_t,
                            self.g_id,
                        );
                        sort_overlay_ops(&mut ops, order);
                        (ops, untrans, eph)
                    }
                };
                resolve_overlay_ops(&mut ops);
                if !untranslated.is_empty() {
                    untranslated = resolve_current_flakes(untranslated, self.index);
                }
                let entry = Arc::new(TranslatedOverlayOps {
                    ops: ops.into(),
                    untranslated,
                    ephemeral_preds,
                });
                if let Some(global_key) = global_key {
                    global_translation_cache().insert(global_key, Arc::clone(&entry));
                }
                ctx.translated_overlay_cache
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .insert(
                        (epoch, self.g_id, self.index, OverlayWalkScope::Whole),
                        Arc::clone(&entry),
                    );
                entry
            };

            // Warm-first: when a whole-graph product for this (epoch, g_id,
            // index) is already warm, a cache hit is cheaper than even a
            // bounded seek, and the cursor windows the whole product down to
            // the bound term via `overlay_window_for_range` exactly as the
            // pre-bounded path always did — so a warm cache is by definition
            // the case where bounding has nothing left to win. The probe never
            // builds: a cold or churning epoch misses in two lookups and keeps
            // the seek. This is what restores `global_translation_cache`
            // amortization on read-heavy windows at a stable epoch (where the
            // product gets built once by some unbracketed or guard-tripped
            // scan) without giving up the seek under sustained writes.
            let warm_hit = if bounded.is_some() {
                warm_whole_product()
            } else {
                None
            };
            let translated = if let Some(warm) = warm_hit {
                warm
            } else if let Some(walk) = bounded.as_ref() {
                // Bounded path — uncached end to end. The per-execution memo
                // is skipped (see the note atop this block), the cross-query
                // `global_translation_cache` is skipped (its key has no scope
                // dimension, and per-subject products are far too numerous to
                // be worth evicting whole-overlay entries for), and the
                // per-segment translation cache inside the whole-graph path is
                // likewise bypassed — a seek that touches a handful of flakes
                // has nothing to amortize.
                if !translate_span.is_disabled() {
                    translate_span
                        .record("segments", ctx.overlay().overlay_segments(self.g_id).len());
                }
                let (mut ops, mut untranslated, ephemeral_preds) =
                    translate_overlay_flakes_in_range(
                        ctx.overlay(),
                        &store_arc,
                        ctx.dict_novelty.as_ref(),
                        ctx.runtime_small_dicts,
                        ctx.to_t,
                        self.g_id,
                        walk.index,
                        Some(&walk.first),
                        Some(&walk.rhs),
                    );
                // Selectivity guard: an UNselective bracket (a hot predicate —
                // or pathologically a subject — matching a large share of the
                // novelty window) has no complexity advantage left, and paying
                // it uncached per execution forfeits the cross-query
                // amortization `global_translation_cache` provides during
                // read-heavy windows at a stable epoch. Discard the bounded
                // product and take the whole-graph path, restoring that
                // amortization exactly where it earned its keep. (Under epoch
                // churn the cross-query cache missed anyway, so nothing is
                // lost.) The walk already cost O(matched) either way; the
                // guard only converts a repeated per-execution cost into a
                // cached one.
                //
                // The absolute floor comes first: below it the bounded product
                // is trivially cheap no matter what share of the window it is,
                // so the guard doesn't run at all — which also means the
                // O(segments) `overlay_flake_count` denominator is only ever
                // computed when the walk has already done at least
                // floor-matched work to amortize it against.
                let matched = ops.len() + untranslated.len();
                let unselective = matched >= BOUNDED_WALK_GUARD_MIN_MATCHED
                    && ctx
                        .overlay()
                        .overlay_flake_count(self.g_id)
                        .is_some_and(|total| {
                            matched * 100 > total * BOUNDED_WALK_MAX_MATCH_PERCENT
                        });
                if unselective {
                    translate_span.record("fallback", true);
                    whole_graph_product()
                } else {
                    translate_span.record("cache_hit", false);
                    sort_overlay_ops(&mut ops, order);
                    resolve_overlay_ops(&mut ops);
                    if !untranslated.is_empty() {
                        untranslated = resolve_current_flakes(untranslated, self.index);
                    }
                    Arc::new(TranslatedOverlayOps {
                        ops: ops.into(),
                        untranslated,
                        ephemeral_preds,
                    })
                }
            } else {
                whole_graph_product()
            };
            translate_span.record("ops_len", translated.ops.len());

            // Record novelty-only predicates so that ephemeral p_ids from
            // overlay ops can be decoded back to Sids during row binding.
            for (sid, ep_id) in &translated.ephemeral_preds {
                if self.p_is_var
                    && !self.include_system_facts
                    && fluree_db_core::is_scan_hidden_predicate(sid)
                {
                    self.hidden_p_ids.push(*ep_id);
                }
                self.p_sids_ephemeral.insert(*ep_id, sid.clone());
            }

            if !translated.ops.is_empty() {
                // Range-bounded cursors get only the ops window intersecting
                // [min_key, max_key]: out-of-range ops can never match the
                // filter, and carrying them costs an O(overlay) merge walk per
                // cursor (per probe row in nested-loop joins) while defeating
                // leaflet pre-skips.
                for (cursor, range_keys) in &mut cursors {
                    let (start, end) = match range_keys {
                        Some((min_key, max_key)) => {
                            fluree_db_binary_index::overlay_window_for_range(
                                &translated.ops,
                                min_key,
                                max_key,
                                order,
                            )
                        }
                        None => (0, translated.ops.len()),
                    };
                    if start < end {
                        cursor.set_overlay_ops_window(Arc::clone(&translated.ops), start, end);
                    }
                }
            }

            // Some overlay flakes cannot be represented in V3 overlay ops (e.g., @vector).
            // Keep them as materialized flakes and stream them after the cursor completes.
            // (Already sorted + retraction-resolved in the cached entry.)
            if !translated.untranslated.is_empty() {
                // Apply equality match (subject/predicate/object) against pattern
                // constants. Use the SNAPSHOT-NORMALIZED `s_sid`/`p_sid` rather
                // than re-deriving raw ones from `self.pattern`: novelty flakes
                // carry compressed Sids, so an uncompressed pattern term
                // (`Sid(EMPTY, "http://…")`) or a `Ref::Iri` would otherwise
                // compare unequal against every flake and silently drop the
                // whole untranslated lane. `extract_bound_terms_snapshot`
                // already did that normalization for exactly this reason.
                // Raw (untranslatable) novelty flakes carry their tag in
                // `FlakeMeta`; a tagged bound object must match it.
                let bound_lang = self.pattern.dtc.as_ref().and_then(|d| d.lang_tag());

                let untranslated: Vec<_> = translated
                    .untranslated
                    .iter()
                    .filter(|f| {
                        s_sid.as_ref().is_none_or(|s| &f.s == s)
                            && p_sid.as_ref().is_none_or(|p| &f.p == p)
                            && self.bound_o.as_ref().is_none_or(|o| &f.o == o)
                            && bound_lang.is_none_or(|lang| {
                                f.m.as_ref()
                                    .and_then(|m| m.lang.as_deref())
                                    .is_some_and(|l| l.eq_ignore_ascii_case(lang))
                            })
                            && self
                                .object_bounds
                                .as_ref()
                                .is_none_or(|b| b.matches(&f.o, &f.dt))
                    })
                    .cloned()
                    .collect();

                if !untranslated.is_empty() {
                    self.range_iter = Some(untranslated.into_iter());
                }
            }
        }
        let mut cursors = cursors.into_iter().map(|(mut cursor, _)| {
            cursor.set_to_t(ctx.to_t);
            cursor
        });
        self.cursor = cursors.next();
        self.pending_cursors = cursors.collect();
        self.state = OperatorState::Open;

        // Compile pre-filters that can run on encoded columns (no decoding).
        let (encoded, pruned, compiled) = compile_encoded_pre_filters_and_prune_inline_ops(
            &self.inline_ops,
            &self.pattern,
            store_ref,
            self.quad.is_some() || !crate::fast_path_common::graph_has_novelty(ctx, self.g_id),
        );
        if self.range_iter.is_some() {
            self.decoded_lane_filters = compiled
                .into_iter()
                .map(|position| self.inline_ops[position].clone())
                .collect();
        }
        self.encoded_pre_filters = encoded;
        self.inline_ops = pruned;

        tracing::debug!(
            index = ?self.index,
            order = ?order,
            g_id = self.g_id,
            pattern = ?self.pattern,
            leaves = self
                .cursor
                .iter()
                .chain(&self.pending_cursors)
                .map(BinaryCursor::leaf_count)
                .sum::<usize>(),
            "BinaryScanOperator::open"
        );

        Ok(())
    }

    async fn next_batch(&mut self, ctx: &ExecutionContext<'_>) -> Result<Option<Batch>> {
        if !self.state.can_next() {
            if self.state == OperatorState::Created {
                return Err(QueryError::OperatorNotOpened);
            }
            return Ok(None);
        }

        let batch_size = ctx.batch_size;
        let num_vars = self.schema.len();
        let mut columns: Vec<Vec<Binding>> = (0..num_vars)
            .map(|_| Vec::with_capacity(batch_size))
            .collect();
        if let Some(facts) = self.row_facts.as_mut() {
            facts.clear();
        }

        // Residency mode: handle a store's ContentStore + retry budget for
        // the drain/fetch/retry arm in the cursor loop below.
        #[cfg(any(target_arch = "wasm32", feature = "residency"))]
        let residency_store: Option<std::sync::Arc<dyn fluree_db_core::ContentStore>> =
            self.store.as_ref().and_then(|s| s.content_store().cloned());
        #[cfg(any(target_arch = "wasm32", feature = "residency"))]
        let mut residency_budget = fluree_db_binary_index::read::need_fetch::RetryBudget::default();

        let mut produced = 0usize;

        // Prefer binary cursor (indexed data), then drain any overlay-only fallback flakes.
        while produced < batch_size {
            let Some(cursor) = &mut self.cursor else {
                break;
            };

            ctx.check_cancelled()?;
            match cursor.next_batch() {
                Ok(Some(batch)) => {
                    // Per-leaflet fuel charge happens inside cursor.next_batch.
                    ctx.check_cancelled()?;
                    let n = self.batch_to_bindings(&batch, &mut columns, Some(ctx))?;
                    produced += n;
                    ctx.check_cancelled()?;
                }
                Ok(None) => {
                    // Cursor exhausted: move to the next object slice, then to
                    // `range_iter`.
                    self.cursor = self.pending_cursors.pop_front();
                }
                Err(e) => {
                    // Residency mode: the cursor is re-enterable after a
                    // failed read, so this async frame drains the store's
                    // miss register, awaits the fetches, and retries the
                    // SAME leaf in place — no whole-query re-run for scans.
                    #[cfg(any(target_arch = "wasm32", feature = "residency"))]
                    if let Some(cs) = residency_store.as_deref() {
                        if residency_budget
                            .after_error(
                                cs,
                                fluree_db_binary_index::read::need_fetch::DEFAULT_FETCH_WIDTH,
                            )
                            .await
                            .map_err(|re| QueryError::from_io("residency retry", re))?
                        {
                            continue;
                        }
                    }
                    return Err(QueryError::from_io("V3 cursor", e));
                }
            }
        }

        // Price cursor-emitted rows at the batch boundary: leaflet touches are
        // far coarser than rows (thousands of rows per 10 uf touch), so a lane
        // that drains and materializes a whole predicate extent through this
        // operator — NLJ chains, property-join inner scans, filter scans —
        // otherwise reported floor-level fuel and stayed invisible to
        // `max_fuel` limits. One charge per batch (hot-loop purity); rows the
        // encoded prefilters drop inside the cursor are never emitted and are
        // not charged — their per-row cost is nanoseconds and the leaflet
        // touch already prices the I/O.
        ctx.tracker.consume_fuel(
            produced as u64 * fluree_db_core::tracking::schedule::PER_ROW_MICRO_FUEL,
        )?;

        if produced < batch_size && self.range_iter.is_some() {
            // Overlay/novelty rows are in-memory; charge per row at 1 micro-fuel.
            let n = self.flakes_to_bindings(&mut columns, ctx, batch_size - produced)?;
            for _ in 0..n {
                ctx.tracker
                    .consume_fuel(fluree_db_core::tracking::schedule::PER_ROW_MICRO_FUEL)?;
            }
            produced += n;
        }

        self.finalize_columns(columns, produced)
    }

    /// Count-only drain: when `count_only_eligible`, sums the overlay-merged
    /// cursor's row counts without decoding any bindings. This revives
    /// `GroupAggregateOperator`'s ungrouped `COUNT(*)` pushdown for scan
    /// children and is overlay-correct — the cursor already folds novelty and
    /// applies `to_t`, so it serves `COUNT(*)` under overlay (where the metadata
    /// `count_plan`/`count_rows` paths bail). When any per-row predicate is
    /// present, returns `Ok(None)` so the caller falls back to the streaming
    /// drain (which is where such rows are filtered).
    async fn drain_count(&mut self, ctx: &ExecutionContext<'_>) -> Result<Option<u64>> {
        if self.state != OperatorState::Open {
            return Ok(None);
        }
        // Counting rows undecoded would count the list members it hides.
        if !self.count_only_eligible() || self.hide_list_members {
            stamp_scan_count_drain(false);
            return Ok(None);
        }
        stamp_scan_count_drain(true);

        // Residency mode: handle a store's ContentStore + retry budget for
        // the drain/fetch/retry arm in the cursor loop below.
        #[cfg(any(target_arch = "wasm32", feature = "residency"))]
        let residency_store: Option<std::sync::Arc<dyn fluree_db_core::ContentStore>> =
            self.store.as_ref().and_then(|s| s.content_store().cloned());
        #[cfg(any(target_arch = "wasm32", feature = "residency"))]
        let mut residency_budget = fluree_db_binary_index::read::need_fetch::RetryBudget::default();

        let mut count: u64 = 0;
        while let Some(cursor) = self.cursor.as_mut() {
            ctx.check_cancelled()?;
            match cursor.next_batch() {
                Ok(Some(batch)) => {
                    ctx.check_cancelled()?;
                    count = count.checked_add(batch.row_count as u64).ok_or_else(|| {
                        QueryError::execution("COUNT(*) overflow in binary scan drain_count")
                    })?;
                }
                Ok(None) => {
                    self.cursor = self.pending_cursors.pop_front();
                }
                Err(e) => {
                    // Same residency retry as `next_batch`'s cursor frame.
                    #[cfg(any(target_arch = "wasm32", feature = "residency"))]
                    if let Some(cs) = residency_store.as_deref() {
                        if residency_budget
                            .after_error(
                                cs,
                                fluree_db_binary_index::read::need_fetch::DEFAULT_FETCH_WIDTH,
                            )
                            .await
                            .map_err(|re| QueryError::from_io("residency retry", re))?
                        {
                            continue;
                        }
                    }
                    return Err(QueryError::from_io("V3 cursor", e));
                }
            }
        }

        self.state = OperatorState::Exhausted;
        Ok(Some(count))
    }

    fn close(&mut self) {
        self.cursor = None;
        self.pending_cursors.clear();
        self.range_iter = None;
        self.store = None;
        self.p_sids = Vec::new().into();
        self.p_sids_ephemeral.clear();
        self.hidden_p_ids.clear();
        self.unresolved_bound_subject_iri = None;
        self.state = OperatorState::Closed;
    }
}

// ============================================================================
// Overlay translation: Flake → OverlayOp
// ============================================================================

/// Map of novelty-only predicate Sid → ephemeral p_id assigned during overlay translation.
pub type EphemeralPredicateMap = HashMap<Sid, u32>;

/// Identity of an overlay translation across query executions.
///
/// Every component that can change the translated product is included:
/// `content_version` is the overlay's process-unique content stamp (see
/// [`fluree_db_core::OverlayProvider::content_version`] — it moves on every
/// commit, covering novelty contents, dict novelty, and runtime small dicts,
/// and it is what separates a staged view from the committed novelty it
/// becomes, which share an epoch), snapshot/store swaps change `snapshot_t` /
/// `store_id`, and `to_t` bounds which overlay flakes are visible.
///
/// `store_id` (process-unique per store instance) is used instead of
/// `store_max_t` for the same reason as `SegmentOpsKey` (see its note): a
/// same-`index_t` store rebuild (refresh-on-new-namespace, or a per-view load)
/// re-ranks dict ids at an unchanged `store_max_t`, which the epoch protects
/// against for the commit case but not for a per-view-vs-live collision.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct GlobalTranslationKey {
    pub ledger_id: Arc<str>,
    pub snapshot_t: i64,
    pub content_version: u64,
    pub store_id: u64,
    pub to_t: i64,
    pub g_id: GraphId,
    pub index: IndexType,
    /// The base store's decimal-encoding policy. A full reindex can replace an
    /// arena-only (v2) root with an inline-decimal (v3) root at the *same*
    /// `index_t` (a pure re-encode of the same committed data), so `store_max_t`
    /// alone can't tell the two apart. The two roots translate the same novelty
    /// decimal to different `(o_type, o_key)` (NUM_BIG_OVERFLOW handle vs inline
    /// XSD_DECIMAL_INLINE); keying on the policy prevents serving a stale
    /// arena-keyed translation against an inline root (or vice versa).
    pub decimal_encoding: fluree_db_core::DecimalEncoding,
    /// The base store's NumBig typing, for the same reason: the two roots type
    /// a novelty big number by value and by declared datatype.
    pub num_big_typing: fluree_db_core::NumBigTyping,
}

/// Cross-query LRU of translated overlay ops.
///
/// Reasoning materializations are cached across queries (see
/// `global_reasoning_cache`), but their translation to V3 ops was rebuilt per
/// execution — O(overlay × dict lookups), a flat multi-second floor per query
/// once the overlay holds millions of derived facts. Entries are large
/// (~50 B/op), so the capacity is deliberately small: one or two database
/// states are typically hot.
pub fn global_translation_cache() -> &'static TranslationCache {
    use once_cell::sync::Lazy;
    static CACHE: Lazy<TranslationCache> = Lazy::new(|| TranslationCache::new(4));
    &CACHE
}

/// Thread-safe LRU for [`GlobalTranslationKey`] → [`TranslatedOverlayOps`].
pub struct TranslationCache {
    inner: std::sync::Mutex<lru::LruCache<GlobalTranslationKey, Arc<TranslatedOverlayOps>>>,
}

impl TranslationCache {
    fn new(capacity: usize) -> Self {
        Self {
            inner: std::sync::Mutex::new(lru::LruCache::new(
                std::num::NonZeroUsize::new(capacity).expect("capacity must be > 0"),
            )),
        }
    }

    fn get(&self, key: &GlobalTranslationKey) -> Option<Arc<TranslatedOverlayOps>> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(key)
            .cloned()
    }

    fn insert(&self, key: GlobalTranslationKey, value: Arc<TranslatedOverlayOps>) {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .put(key, value);
    }

    fn clear(&self) {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
    }

    fn held_for(&self, ledger_id: &str) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter(|(key, _)| key.ledger_id.as_ref() == ledger_id)
            .count()
    }
}

/// Drop every overlay translation this process keeps across executions.
/// Each is novelty's flakes in index form, values included: when stored
/// history is erased or replaced in place, none may outlive it here.
pub fn clear_translated_overlay_ops() {
    global_translation_cache().clear();
    crate::fast_path_common::shared_ops_clear();
    crate::binary_range::clear_range_translations();
}

/// Overlay translations kept across executions for `ledger_id`.
#[doc(hidden)]
pub fn translated_overlay_ops_held(ledger_id: &str) -> usize {
    global_translation_cache().held_for(ledger_id)
        + crate::fast_path_common::shared_ops_held_for(ledger_id)
}

/// Overlay translation product memoized per query execution (see
/// [`crate::context::OverlayOpsCache`]): translated + sorted + lifecycle-resolved
/// overlay ops, the flakes V3 cannot represent (sorted + retraction-resolved),
/// and the novelty-only predicate mapping.
#[derive(Debug)]
pub struct TranslatedOverlayOps {
    /// Sorted (per the memo key's index) and lifecycle-resolved overlay ops,
    /// shared across cursors via [`BinaryCursor::set_overlay_ops_shared`].
    pub ops: Arc<[OverlayOp]>,
    /// Flakes not representable as V3 ops (e.g. `@vector`), sorted by the
    /// index comparator with retractions resolved. Callers filter per pattern.
    pub untranslated: Vec<Flake>,
    /// Novelty-only predicate IRI → ephemeral p_id.
    pub ephemeral_preds: EphemeralPredicateMap,
}

/// Which slice of a graph's novelty a translated product covers.
///
/// Part of the per-execution memo key ([`crate::context::TranslatedOverlayCache`]):
/// a whole-overlay product and a subject-bounded one are different values and
/// must not alias. Only [`OverlayWalkScope::Whole`] products are ever inserted
/// (bounded products are rebuilt per scan — see `open()`); the scope stays in
/// the key as a type-level guard so a future cached bounded product cannot be
/// served to a whole-overlay consumer. See
/// [`BinaryScanOperator::bounded_overlay_walk`].
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum OverlayWalkScope {
    /// Every flake in the graph (the historical behaviour).
    Whole,
    /// Only flakes whose subject is this `Sid`.
    Subject(Sid),
    /// Only flakes whose predicate is this `Sid`.
    Predicate(Sid),
}

/// A leading-term-bracketed novelty walk: the index order to seek in and the
/// (exclusive, inclusive) boundary flakes. Bounded products are rebuilt per
/// scan rather than memoized, so no scope key travels with the walk (see
/// [`OverlayWalkScope`]).
struct BoundedOverlayWalk {
    index: IndexType,
    first: Flake,
    rhs: Flake,
}

/// Selectivity guard for the bounded overlay walk: when the bracketed walk
/// matches MORE than this percentage of the graph's novelty window, the
/// bounded product is discarded and the scan takes the whole-graph translate
/// path instead.
///
/// Rationale: the bounded product is uncached by design (see `open()`), which
/// is a pure win while the bracket is selective — a sub-microsecond seek needs
/// no cache. But an unselective bracket (a hot predicate over a large novelty
/// window) makes the walk O(novelty) per execution, where the whole-graph path
/// amortizes the same work across executions via `global_translation_cache`
/// during read-heavy windows at a stable epoch. Past this share of the window
/// the bounded walk has no complexity advantage left, so the fallback costs
/// at most one extra translate and restores the old amortization. Applied to
/// both scopes uniformly — a subject matching a quarter of novelty is
/// pathological, but the guard is nearly free.
const BOUNDED_WALK_MAX_MATCH_PERCENT: usize = 25;

/// Absolute floor under which the selectivity guard is skipped entirely: a
/// bounded product this small is trivially cheap to rebuild per execution
/// (O(matched) translate + sort), so even at 100% of a tiny novelty window it
/// is never worth discarding for the whole-graph cached path. The floor is
/// checked BEFORE the guard's `overlay_flake_count` denominator, so the
/// O(segments) count is only computed on walks that already matched at least
/// this many ops — the denominator's cost stays amortized against matched
/// work instead of being a fixed per-open tax on every selective seek.
const BOUNDED_WALK_GUARD_MIN_MATCHED: usize = 256;

/// Translate overlay flakes to V3 overlay ops, also returning flakes that cannot be translated
/// and the mapping of novelty-only predicate IRIs to ephemeral p_ids.
///
/// Some FlakeValue variants (notably `FlakeValue::Vector`) are not representable in the V3
/// overlay encoding. Those flakes are returned as fully materialized overlay-only rows so the
/// query engine can still see them (after the indexed cursor is exhausted).
///
/// The `ephemeral_preds` map contains predicate IRI → ephemeral p_id for predicates that
/// don't exist in the persisted index dictionary. Callers must use this to extend their
/// p_id → Sid lookup tables so that novelty-only predicates can be resolved during decode.
pub fn translate_overlay_flakes_with_untranslated(
    overlay: &dyn OverlayProvider,
    store: &Arc<BinaryIndexStore>,
    dict_novelty: Option<&Arc<fluree_db_core::dict_novelty::DictNovelty>>,
    runtime_small_dicts: Option<&RuntimeSmallDicts>,
    to_t: i64,
    g_id: GraphId,
) -> (Vec<OverlayOp>, Vec<Flake>, HashMap<Sid, u32>) {
    translate_overlay_flakes_in_range(
        overlay,
        store,
        dict_novelty,
        runtime_small_dicts,
        to_t,
        g_id,
        fluree_db_core::IndexType::Spot,
        None,
        None,
    )
}

/// [`translate_overlay_flakes_with_untranslated`] over a bounded slice of the
/// graph's novelty.
///
/// `walk_index` selects the order the bounds are interpreted in; `first`
/// (exclusive) / `rhs` (inclusive) are that order's boundary flakes, and
/// `leftmost` is derived from `first`. With both bounds `None` this walks the
/// whole graph and is byte-identical to the historical behaviour.
///
/// Bounding turns the walk into `Segment::range`'s two `partition_point` seeks
/// plus a `may_overlap` zone-map skip per segment — O(log novelty + matched)
/// instead of O(novelty). The caller is responsible for choosing bounds that
/// keep whole fact-key groups together (see
/// [`BinaryScanOperator::bounded_overlay_walk`]).
#[allow(clippy::too_many_arguments)]
pub fn translate_overlay_flakes_in_range(
    overlay: &dyn OverlayProvider,
    store: &Arc<BinaryIndexStore>,
    dict_novelty: Option<&Arc<fluree_db_core::dict_novelty::DictNovelty>>,
    runtime_small_dicts: Option<&RuntimeSmallDicts>,
    to_t: i64,
    g_id: GraphId,
    walk_index: IndexType,
    first: Option<&Flake>,
    rhs: Option<&Flake>,
) -> (Vec<OverlayOp>, Vec<Flake>, HashMap<Sid, u32>) {
    let mut ops = Vec::new();
    let mut untranslated = Vec::new();
    let mut ephemeral_preds: HashMap<Sid, u32> = HashMap::new();
    let mut next_ephemeral_p_id = runtime_small_dicts
        .map(|dicts| dicts.predicate_count().max(store.predicate_count()))
        .unwrap_or_else(|| store.predicate_count());

    // `leftmost` must be false whenever `first` is supplied, or the seek's lower
    // bound is ignored and the walk restarts at index 0.
    let leftmost = first.is_none();

    overlay.for_each_overlay_flake(
        g_id,
        walk_index,
        first,
        rhs,
        leftmost,
        to_t,
        &mut |flake| match translate_one_flake_v3_pub(
            flake,
            store,
            dict_novelty,
            runtime_small_dicts,
            &mut ephemeral_preds,
            &mut next_ephemeral_p_id,
            g_id,
        ) {
            Ok(op) => ops.push(op),
            Err(e) => {
                // Keep the raw flake for ALL failure kinds (mirrors the
                // range-provider keep-raw path, binary_range.rs:78-98). A
                // non-Unsupported failure (NotFound from a stale/detached
                // DictNovelty, InvalidData) still signals degraded dict state
                // worth investigating, but must not cost data — the untranslated
                // post-pass emits it as a materialized row.
                if e.kind() != std::io::ErrorKind::Unsupported {
                    tracing::warn!(error = %e, "failed to translate overlay flake to V3; keeping as raw");
                }
                untranslated.push(flake.clone());
            }
        },
    );

    (ops, untranslated, ephemeral_preds)
}

// ============================================================================
// Per-segment overlay translation (Tier-2)
//
// Caches each immutable novelty segment's dict-translation so a write burst
// re-translates only newly-appended segments. The cached product accelerates
// the global-cache MISS path in `open()` (it does NOT replace the per-epoch
// merged-product cache, so same-epoch repeats stay free). Scoped to raw
// `Novelty` overlays: a non-segmented overlay reports a single synthetic
// segment (`seg_id == u64::MAX`), which routes to the whole-graph path.
// ============================================================================

/// Translate (and cache) one segment's flakes into sorted, unresolved overlay
/// ops. Returns `None` when the segment cannot be cached/merged — a translation
/// failure or an ad-hoc ephemeral predicate id (detected by the
/// `next_ephemeral_p_id` counter moving) — so the caller falls back to the
/// whole-graph path for the whole assembly.
///
/// Caching uses the shared `LeafletCache` byte budget ("one pool, one budget"),
/// keyed by `segment_ops_key(store_id, seg_id, index)`. `store_id`
/// (process-unique per store instance) is what makes the key sound: a dictionary
/// rebuild constructs a fresh store (new id → no stale reuse), while ordinary
/// commits reuse the same store (cross-commit reuse preserved). With no leaflet
/// cache attached, the segment is translated fresh (no cross-query reuse) but
/// still correct.
#[allow(clippy::too_many_arguments)]
fn translate_segment_cached(
    overlay: &dyn OverlayProvider,
    store: &Arc<BinaryIndexStore>,
    dict_novelty: Option<&Arc<fluree_db_core::dict_novelty::DictNovelty>>,
    runtime_small_dicts: Option<&RuntimeSmallDicts>,
    g_id: GraphId,
    index: IndexType,
    order: RunSortOrder,
    seg_id: u64,
    seg_idx: usize,
) -> Option<Arc<CachedOverlaySegment>> {
    let cache = store.leaflet_cache();
    let cache_key = LeafletCache::segment_ops_key(store.store_id(), seg_id, index);
    if let Some(c) = cache {
        if let Some(hit) = c.get_segment_ops(cache_key) {
            return Some(hit);
        }
    }

    let base_p_id = runtime_small_dicts
        .map(|d| d.predicate_count().max(store.predicate_count()))
        .unwrap_or_else(|| store.predicate_count());

    let mut ops: Vec<OverlayOp> = Vec::new();
    let mut untranslated: Vec<Flake> = Vec::new();
    let mut ephemeral_preds: EphemeralPredicateMap = HashMap::new();
    let mut next_ephemeral_p_id = base_p_id;
    let mut hard_error = false;

    overlay.for_each_overlay_segment_flake(g_id, seg_id, seg_idx, index, &mut |flake| {
        if hard_error {
            return;
        }
        match translate_one_flake_v3_pub(
            flake,
            store,
            dict_novelty,
            runtime_small_dicts,
            &mut ephemeral_preds,
            &mut next_ephemeral_p_id,
            g_id,
        ) {
            Ok(op) => ops.push(op),
            Err(e) if e.kind() == std::io::ErrorKind::Unsupported => {
                untranslated.push(flake.clone());
            }
            Err(_) => hard_error = true,
        }
    });

    // Ad-hoc ephemeral id (counter moved) or a hard translation failure makes
    // this segment's ops non-mergeable / non-reproducible → don't cache.
    if hard_error || next_ephemeral_p_id != base_p_id {
        return None;
    }

    sort_overlay_ops(&mut ops, order);

    let entry = Arc::new(CachedOverlaySegment {
        ops: ops.into(),
        untranslated: untranslated.into(),
        ephemeral_preds: Arc::new(ephemeral_preds),
        dictionary: dict_novelty.map_or([0; 3], |dn| dn.frontier()),
        segments: Arc::from([]),
    });
    if let Some(c) = cache {
        c.insert_segment_ops(cache_key, Arc::clone(&entry));
    }
    Some(entry)
}

/// Assemble the overlay's merged ops from per-segment caches, mirroring the
/// product of `translate_overlay_flakes_with_untranslated` + `sort_overlay_ops`
/// for a raw `Novelty` overlay. Returns `None` to signal the caller to use the
/// whole-graph path: the overlay is not segment-native (one synthetic segment),
/// or a contributing segment is uncacheable. `to_t` is applied here (after
/// translation); lifecycle resolution is left to the caller.
fn collect_segment_merged_ops(
    ctx: &ExecutionContext<'_>,
    store: &Arc<BinaryIndexStore>,
    g_id: GraphId,
    index: IndexType,
    to_t: i64,
) -> Option<(Vec<OverlayOp>, Vec<Flake>, EphemeralPredicateMap)> {
    let overlay = ctx.overlay();
    let segs = overlay.overlay_segments(g_id);
    // Non-segment-native overlays report one synthetic segment; route them to
    // the whole-graph path (preserves reasoning-overlay behaviour exactly).
    if segs.len() == 1 && segs[0].seg_id == u64::MAX {
        return None;
    }

    let order = index_type_to_sort_order(index);

    // Translate (or hit the per-segment cache for) every contributing segment
    // first, so the merged vec can be sized in one allocation instead of
    // growing through ~log2(N) reallocation-and-memcpy rounds.
    let mut contributing: Vec<(
        &fluree_db_core::OverlaySegmentMeta,
        Arc<CachedOverlaySegment>,
    )> = Vec::with_capacity(segs.len());
    for (seg_idx, seg) in segs.iter().enumerate() {
        // Zone-map: a segment entirely after `to_t` contributes nothing.
        if seg.min_t > to_t {
            continue;
        }
        let cached = translate_segment_cached(
            overlay,
            store,
            ctx.dict_novelty.as_ref(),
            ctx.runtime_small_dicts,
            g_id,
            index,
            order,
            seg.seg_id,
            seg_idx,
        )?;
        contributing.push((seg, cached));
    }

    let total_ops: usize = contributing.iter().map(|(_, c)| c.ops.len()).sum();
    let mut merged_ops: Vec<OverlayOp> = Vec::with_capacity(total_ops);
    let mut merged_untranslated: Vec<Flake> = Vec::new();
    let mut merged_eph: EphemeralPredicateMap = HashMap::new();

    for (seg, cached) in &contributing {
        // Whole segments below `to_t` need no per-op filter; only a straddling
        // (compacted) segment does — but filtering every op is always correct.
        let needs_t_filter = seg.max_t > to_t;
        for op in cached.ops.iter() {
            if !needs_t_filter || op.t <= to_t {
                merged_ops.push(*op);
            }
        }
        for f in cached.untranslated.iter() {
            if f.t <= to_t {
                merged_untranslated.push(f.clone());
            }
        }
        // Stable (dictionary-backed) ids: identical Sid → identical id across
        // segments, so the merge is consistent.
        for (sid, id) in cached.ephemeral_preds.iter() {
            merged_eph.insert(sid.clone(), *id);
        }
    }

    // `merged_ops` is K already-sorted per-segment runs concatenated. The stable,
    // run-adaptive sort detects those runs and merges them in ~O(n log k) — a
    // k-way merge — rather than re-sorting (resolve is applied by the caller).
    // The remaining O(n) copy is inherent to producing one owned op vec; true
    // O(new-segment) cost would need an incremental/persistent merge, deferred
    // until profiling shows the (now integer-only) merge dominates the
    // already-cached per-segment dict translation.
    sort_overlay_ops_stable(&mut merged_ops, order);
    Some((merged_ops, merged_untranslated, merged_eph))
}

/// Translate a single Flake to an OverlayOp.
///
/// `pub(crate)` so `binary_range` can reuse it for overlay translation.
///
/// `g_id` is required for `FlakeValue::Vector` translation: vector retractions
/// re-resolve to the assertion's existing arena handle by FULL FACT IDENTITY
/// `(s_id, p_id, o_i, value)` via `BinaryIndexStore::find_vector_handle_by_fact`
/// so the overlay's `(s_id, p_id, o_type, o_key, o_i)` tuple matches the
/// indexed assertion. The value comparison is required because:
/// - Two distinct subjects can hold the same value under the same
///   predicate (each with its own handle), AND
/// - One subject can hold MULTIPLE different values under the same
///   predicate without a list index — so `(s, p, o_i)` alone is not unique.
///
/// `store` is `&Arc<BinaryIndexStore>` (not `&BinaryIndexStore`) because
/// the SPOT cursor scan inside `find_vector_handle_by_fact` requires an
/// owned `Arc`.
pub(crate) fn translate_one_flake_v3_pub(
    flake: &fluree_db_core::Flake,
    store: &Arc<BinaryIndexStore>,
    dict_novelty: Option<&Arc<fluree_db_core::dict_novelty::DictNovelty>>,
    runtime_small_dicts: Option<&RuntimeSmallDicts>,
    ephemeral_preds: &mut HashMap<Sid, u32>,
    next_ephemeral_p_id: &mut u32,
    g_id: GraphId,
) -> std::io::Result<OverlayOp> {
    // Subject: persisted → DictNovelty → error
    let s_id = resolve_subject_v3(&flake.s, store, dict_novelty)?;

    // Predicate: persisted → ephemeral (keyed by Sid to avoid namespace decode issues).
    //
    // For novelty-only predicates (not present in the persisted predicate dictionary),
    // we allocate ephemeral p_ids and later record them in `p_sids_ephemeral` so
    // decode produces the original Sid (in snapshot namespace space).
    let p_id = match store.sid_to_p_id(&flake.p) {
        Some(id) => id,
        None => runtime_small_dicts
            .and_then(|dicts| dicts.predicate_id(&flake.p))
            .map(|id| {
                *ephemeral_preds
                    .entry(flake.p.clone())
                    .or_insert(id.as_u32())
            })
            .unwrap_or_else(|| {
                *ephemeral_preds.entry(flake.p.clone()).or_insert_with(|| {
                    let id = *next_ephemeral_p_id;
                    *next_ephemeral_p_id += 1;
                    id
                })
            }),
    };

    // Vector short-circuit: re-resolve to the *exact* base assertion's
    // arena handle by FULL FACT IDENTITY `(s_id, p_id, o_i, value)`. The
    // value-bit comparison inside `find_vector_handle_by_fact` is what
    // disambiguates two distinct subjects sharing the same value AND a
    // single subject holding multiple values under the same predicate
    // without a list index — neither case is unique on `(s, p, o_i)` alone.
    let lang = flake.m.as_ref().and_then(|m| m.lang.as_deref());
    if let fluree_db_core::FlakeValue::Vector(v) = &flake.o {
        let o_i = flake
            .m
            .as_ref()
            .map_or(LIST_INDEX_NONE, fluree_db_core::FlakeMeta::packed_place);
        let f32_vec: Vec<f32> = v.iter().map(|&x| x as f32).collect();
        if let Some(handle) = store
            .find_vector_handle_by_fact(g_id, s_id, p_id, o_i, &f32_vec)
            .map_err(|e| std::io::Error::other(format!("vector fact-handle lookup: {e}")))?
        {
            return Ok(OverlayOp {
                s_id,
                p_id,
                o_type: fluree_db_core::o_type::OType::VECTOR.as_u16(),
                o_key: handle as u64,
                o_i,
                t: flake.t,
                op: flake.op,
                g_id,
            });
        }
        // No matching base row. For a retraction this means the assertion
        // is in novelty (not yet indexed) — fall through and the value_to_otype_okey
        // path will return Unsupported, materializing as an overlay-only
        // row that the merge layer can still pair with novelty. For an
        // assertion (vector inserted but never indexed yet) the same path
        // applies and produces a materialized row.
    }

    // Object value → (o_type, o_key), using flake.dt + lang for proper OType.
    // A term novelty derived has no handle until the index interns it; it is
    // an ordinary novelty-only value, so it takes the raw-flake lane.
    let (o_type, o_key) = value_to_otype_okey(
        &flake.o,
        &flake.dt,
        lang,
        store,
        dict_novelty,
        Some((g_id, p_id)),
    )
    .map_err(|e| match (&flake.o, e.kind()) {
        (fluree_db_core::FlakeValue::TripleTerm(_), std::io::ErrorKind::NotFound) => {
            std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "triple term not interned (novelty-only); use raw flake path",
            )
        }
        _ => e,
    })?;

    // List index
    let o_i = flake
        .m
        .as_ref()
        .map_or(LIST_INDEX_NONE, fluree_db_core::FlakeMeta::packed_place);

    Ok(OverlayOp {
        s_id,
        p_id,
        o_type: o_type.as_u16(),
        o_key,
        o_i,
        t: flake.t,
        op: flake.op,
        g_id,
    })
}

/// The id of subject `sid`, which a flake or a bound term names and so must
/// have one: [`TermDicts::subject_id`], with a miss as an error.
pub(crate) fn resolve_subject_v3(
    sid: &Sid,
    store: &BinaryIndexStore,
    dict_novelty: Option<&Arc<fluree_db_core::dict_novelty::DictNovelty>>,
) -> std::io::Result<u64> {
    crate::object_binding::TermDicts::for_one_lookup(store, dict_novelty.map(|dn| &**dn))
        .subject_id(sid.namespace_code, &sid.name)?
        .ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!(
                    "subject not found in persisted or novelty dict: ns={} name={}",
                    sid.namespace_code, sid.name
                ),
            )
        })
}

/// Look up `value`'s string-dict id across the novelty and persisted dicts.
///
/// `Ok(None)` is a genuine miss — the value is in neither dict — and carries no
/// allocation, so callers on hot paths (every novelty duration flake) pay
/// nothing to distinguish it. `Err` is a real dict/mmap I/O error propagated
/// verbatim from `find_string_id`, so a corrupt dictionary surfaces as an error
/// instead of being conflated with a miss.
///
/// DictNovelty first: it holds only strings the persisted tree doesn't, so
/// the order changes no answer, and a novelty string, which overlay
/// translation meets once per novelty flake, skips the persisted lookup
/// (for a long string, a hash and a probe for a key the tree can't hold).
fn find_string_id_v3(
    value: &str,
    store: &BinaryIndexStore,
    dict_novelty: Option<&Arc<fluree_db_core::dict_novelty::DictNovelty>>,
) -> std::io::Result<Option<u32>> {
    // 1. DictNovelty
    if let Some(dn) = dict_novelty {
        if dn.is_initialized() {
            if let Some(id) = dn.strings.find_string(value) {
                return Ok(Some(id));
            }
        }
    }
    // 2. Persisted
    store.find_string_id(value)
}

/// [`find_string_id_v3`] for callers that treat "not in dict" as an error,
/// rendering a miss as `NotFound`.
fn resolve_string_v3(
    value: &str,
    store: &BinaryIndexStore,
    dict_novelty: Option<&Arc<fluree_db_core::dict_novelty::DictNovelty>>,
) -> std::io::Result<u32> {
    find_string_id_v3(value, store, dict_novelty)?.ok_or_else(|| string_not_found_error(value))
}

fn string_not_found_error(value: &str) -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::NotFound,
        format!(
            "string not found in dict: {}",
            // A byte limit can split a UTF-8 character and panic while reporting the miss.
            value.chars().take(50).collect::<String>()
        ),
    )
}

/// The index encoding of an object value as `store` holds it: its type tag
/// and key. `numbig_ctx` names the graph and predicate whose arena holds a
/// big number.
pub fn encode_stored_object(
    val: &FlakeValue,
    dt_sid: &Sid,
    lang: Option<&str>,
    store: &BinaryIndexStore,
    numbig_ctx: Option<(GraphId, u32)>,
) -> std::io::Result<(OType, u64)> {
    value_to_otype_okey(val, dt_sid, lang, store, None, numbig_ctx)
}

/// Convert a FlakeValue to `(OType, o_key)` in V3 encoding.
///
/// Uses `dt_sid` (the flake's datatype Sid) and `lang` (from FlakeMeta) to derive
/// the correct OType, rather than inferring purely from the FlakeValue variant.
/// This is critical for:
/// - langString: OType must embed the lang_id, not use XSD_STRING
/// - numeric subtypes: xsd:int vs xsd:integer can share the same FlakeValue::Long
/// - string subtypes: xsd:anyURI vs xsd:string share FlakeValue::String
pub(crate) fn value_to_otype_okey(
    val: &FlakeValue,
    dt_sid: &Sid,
    lang: Option<&str>,
    store: &BinaryIndexStore,
    dict_novelty: Option<&Arc<fluree_db_core::dict_novelty::DictNovelty>>,
    // `(g_id, p_id)` for NumBig arena lookups: big numerics (overflow
    // integers, typed decimals) are arena-handle-keyed per (graph,
    // predicate). `None` (bound-object prefilter callers) keeps them
    // Unsupported as before.
    numbig_ctx: Option<(GraphId, u32)>,
) -> std::io::Result<(OType, u64)> {
    // If the value has a language tag, it's rdf:langString — encode lang_id into OType.
    if let Some(lang_tag) = lang {
        let str_id = resolve_string_v3(
            match val {
                FlakeValue::String(s) => s,
                _ => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "langString value must be FlakeValue::String",
                    ))
                }
            },
            store,
            dict_novelty,
        )?;
        // Resolve the BCP-47 tag to a persisted lang_id. A novelty-introduced
        // tag that has never been indexed has no persisted lang_id; encoding it
        // as a fixed fallback (e.g. lang_id=1) would collapse every such tag to
        // one OType, silently dropping distinct language variants that share a
        // string value ("animal"@en vs "animal"@fr) and mis-decoding their tags
        // (issue #1273). Instead, decline the encoded fast path with Unsupported
        // so the caller merges this flake via the raw-flake path, which carries
        // the real `FlakeMeta` lang tag and dedups on full identity. This mirrors
        // how a novelty-only custom datatype is handled below (unresolvable
        // `dt_otype` → Unsupported → raw fallback).
        let lang_id = store.resolve_lang_id(lang_tag).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "language tag not in persisted dict (novelty-only); use raw flake path",
            )
        })?;
        return Ok((OType::lang_string(lang_id), str_id as u64));
    }

    // For value types that are dt-dependent (Long, Double, String), resolve
    // the exact OType from the datatype Sid. For value types with 1:1
    // OType mapping (Bool, Date, Ref, etc.), the FlakeValue variant suffices.
    //
    // If the datatype cannot be resolved (novelty-only custom type not yet in
    // the persisted dict), return Unsupported so callers decline the fast path
    // rather than silently encoding under a wrong base-XSD type.
    let dt_otype = otype_from_dt_sid(dt_sid, store);

    match val {
        FlakeValue::Null => Ok((OType::NULL, 0)),
        FlakeValue::Boolean(b) => Ok((OType::XSD_BOOLEAN, *b as u64)),
        FlakeValue::Long(n) => {
            let ot = dt_otype.ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::Unsupported,
                    "datatype not resolvable to OType for Long value",
                )
            })?;
            Ok((ot, ObjKey::encode_i64(*n).as_u64()))
        }
        FlakeValue::Double(d) => {
            let ot = dt_otype.ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::Unsupported,
                    "datatype not resolvable to OType for Double value",
                )
            })?;
            // Do NOT optimize integral doubles to encode_i64: `ot` is the
            // datatype-derived OType (e.g. XSD_DOUBLE), whose decode kind is F64.
            // Pairing it with an i64-encoded key makes the reader run decode_f64
            // over integer bits, corrupting the value to a tiny subnormal
            // (55000.0 -> 2.71736e-319). Mirrors the encode-side guards in
            // resolver.rs / import_sink.rs. (fluree/db-r#142)
            // Every double, ±INF and NaN included, has the key the index
            // stores it under, so a bound literal finds its stored triple.
            Ok((ot, ObjKey::encode_f64(*d).as_u64()))
        }
        FlakeValue::Ref(sid) => {
            let s_id = resolve_subject_v3(sid, store, dict_novelty)?;
            Ok((OType::IRI_REF, s_id))
        }
        FlakeValue::String(s) => {
            let str_id = resolve_string_v3(s, store, dict_novelty)?;
            let ot = string_keyed_otype(dt_otype, dt_sid, store).ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::Unsupported,
                    "datatype not resolvable to OType for String value",
                )
            })?;
            Ok((ot, str_id as u64))
        }
        FlakeValue::Json(s) => {
            let str_id = resolve_string_v3(s, store, dict_novelty)?;
            Ok((OType::RDF_JSON, str_id as u64))
        }
        FlakeValue::Date(d) => {
            let days = d.days_since_epoch();
            Ok((OType::XSD_DATE, ObjKey::encode_date(days).as_u64()))
        }
        FlakeValue::DateTime(dt) => {
            let micros = dt.epoch_micros();
            Ok((
                OType::XSD_DATE_TIME,
                ObjKey::encode_datetime(micros).as_u64(),
            ))
        }
        FlakeValue::Time(t) => {
            let micros = t.micros_since_midnight();
            Ok((OType::XSD_TIME, ObjKey::encode_time(micros).as_u64()))
        }
        FlakeValue::GYear(g) => Ok((OType::XSD_G_YEAR, ObjKey::encode_g_year(g.year()).as_u64())),
        FlakeValue::GYearMonth(g) => Ok((
            OType::XSD_G_YEAR_MONTH,
            ObjKey::encode_g_year_month(g.year(), g.month()).as_u64(),
        )),
        FlakeValue::GMonth(g) => Ok((
            OType::XSD_G_MONTH,
            ObjKey::encode_g_month(g.month()).as_u64(),
        )),
        FlakeValue::GDay(g) => Ok((OType::XSD_G_DAY, ObjKey::encode_g_day(g.day()).as_u64())),
        FlakeValue::GMonthDay(g) => Ok((
            OType::XSD_G_MONTH_DAY,
            ObjKey::encode_g_month_day(g.month(), g.day()).as_u64(),
        )),
        FlakeValue::YearMonthDuration(d) => Ok((
            OType::XSD_YEAR_MONTH_DURATION,
            ObjKey::encode_year_month_dur(d.months()).as_u64(),
        )),
        FlakeValue::DayTimeDuration(d) => Ok((
            OType::XSD_DAY_TIME_DURATION,
            ObjKey::encode_day_time_dur(d.micros()).as_u64(),
        )),
        // Generic duration: keyed by the string-dict id of its canonical
        // lexical form, mirroring the resolver's DurationStr arm so overlay
        // rows key identically to indexed rows of the same value. DictNovelty
        // never interns duration lexicals, so a canonical form absent from the
        // persisted dict is the normal novelty-only case. That miss must
        // surface as Unsupported: the SPOT-cursor translation lane routes only
        // Unsupported to its raw-flake path and DROPS other error kinds, while
        // the binary-range lane raw-routes any error — Unsupported is the one
        // signal every lane preserves. A real dict I/O error, by contrast,
        // propagates verbatim (not relabelled Unsupported) so a corrupt
        // dictionary surfaces instead of silently taking the raw-flake path.
        FlakeValue::Duration(d) => {
            match find_string_id_v3(&d.to_canonical_string(), store, dict_novelty)? {
                Some(str_id) => Ok((OType::XSD_DURATION, str_id as u64)),
                None => Err(std::io::Error::new(
                    std::io::ErrorKind::Unsupported,
                    "generic duration not in persisted dict (novelty-only); use raw flake path",
                )),
            }
        }
        FlakeValue::GeoPoint(bits) => Ok((OType::GEO_POINT, bits.0)),
        // Big numerics mirror the resolver: i64-fitting integers are inline;
        // everything else is keyed by a per-(graph, predicate) NumBig arena
        // handle, resolvable read-only for values the index has seen, under the
        // o_type the root types it by. A value absent from the arena (asserted
        // only in novelty) has no handle — Unsupported, so callers take the
        // raw-flake / decline path.
        FlakeValue::BigInt(bi) => {
            let ot = dt_otype.ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::Unsupported,
                    "datatype not resolvable to OType for BigInt value",
                )
            })?;
            if let Some(v) = num_traits::ToPrimitive::to_i64(bi.as_ref()) {
                return Ok((ot, ObjKey::encode_i64(v).as_u64()));
            }
            find_numbig_okey(val, ot, store, numbig_ctx)
        }
        FlakeValue::Decimal(bd) => {
            // Mirror the resolver exactly: under InlineWhenFits a decimal that
            // fits is stored inline (XSD_DECIMAL_INLINE), so the constant must
            // encode the same way to match the stored row; values that don't fit
            // (and every decimal under ArenaOnly) live in the NumBig arena.
            if store.decimal_encoding().inlines() {
                if let Some(key) = ObjKey::encode_decimal(bd) {
                    return Ok((OType::XSD_DECIMAL_INLINE, key.as_u64()));
                }
            }
            find_numbig_okey(val, OType::XSD_DECIMAL, store, numbig_ctx)
        }
        FlakeValue::TripleTerm(term) => compose_term_handle(term, store, dict_novelty),
        // Not handled: Vector (arena + HNSW identity; raw-merge is the
        // intended lane).
        _ => Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            format!("unsupported FlakeValue variant for V3 overlay: {val:?}"),
        )),
    }
}

/// Resolve a big numeric value to its `(NumBig o_type, arena handle)`
/// encoding, or `Unsupported` when the value is not in the arena, no
/// `(g_id, p_id)` context is available, or its datatype has no NumBig form.
/// `datatype` is the inline o_type of the value's declared datatype.
fn find_numbig_okey(
    val: &FlakeValue,
    datatype: OType,
    store: &BinaryIndexStore,
    numbig_ctx: Option<(GraphId, u32)>,
) -> std::io::Result<(OType, u64)> {
    let o_type = store.num_big_typing().o_type_for(datatype);
    o_type
        .zip(numbig_ctx.and_then(|(g_id, p_id)| store.find_numbig_handle(g_id, p_id, val)))
        .map(|(o_type, handle)| (o_type, handle as u64))
        .ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "big numeric value not in NumBig arena (novelty-new); use raw flake path",
            )
        })
}

/// Build the narrowest safe binary prefilter for a bound object.
///
/// A bare number has no single encoding; seek [`untyped_numeric_slices`].
pub(crate) fn encode_bound_object_prefilter(
    val: &FlakeValue,
    dt_sid: Option<&Sid>,
    lang: Option<&str>,
    store: &BinaryIndexStore,
    dict_novelty: Option<&Arc<fluree_db_core::dict_novelty::DictNovelty>>,
) -> std::io::Result<(OType, u64)> {
    match (dt_sid, lang) {
        (Some(dt_sid), lang) => value_to_otype_okey(val, dt_sid, lang, store, dict_novelty, None),
        (None, Some(_)) => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "lang tag requires datatype constraint",
        )),
        (None, None) => match val {
            // Without a datatype constraint, plain strings are ambiguous:
            // could be xsd:string or rdf:langString.
            FlakeValue::String(_) => Err(std::io::Error::other(
                "string without dtc: type ambiguous (could be langString)",
            )),
            FlakeValue::Long(_) | FlakeValue::Double(_) => Err(std::io::Error::other(
                "untyped number spans numeric datatypes",
            )),
            _ => value_to_otype_okey_simple(val, store)
                .map_err(|e| std::io::Error::other(e.to_string())),
        },
    }
}

/// Set `FLUREE_DISABLE_DECIMAL_SEEKS` (read once per process) to restore the
/// general numeric matcher for bound decimal objects.
fn decimal_seeks_disabled() -> bool {
    static DISABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *DISABLED.get_or_init(|| std::env::var_os("FLUREE_DISABLE_DECIMAL_SEEKS").is_some())
}

/// A base-only proof. A mixed/unknown leaflet declines, even if the arena itself
/// contains only decimals: numerically equal inline values must not be missed.
/// Joins open a scan per driving row, so the proof is memoized on the store.
fn predicate_is_decimal_only(store: &BinaryIndexStore, g_id: GraphId, p_id: u32) -> bool {
    store
        .memoized_decimal_only_proof(g_id, p_id, || prove_decimal_only(store, g_id, p_id))
        .unwrap_or(false)
}

/// `None` when a leaf directory can't be read: decline without caching.
fn prove_decimal_only(store: &BinaryIndexStore, g_id: GraphId, p_id: u32) -> Option<bool> {
    use fluree_db_binary_index::format::run_record::RunSortOrder;
    let typing = store.num_big_typing();
    let Some(decimal_type) = typing.o_type_for(OType::XSD_DECIMAL) else {
        return Some(false);
    };
    // A by-value o_type holds integers too, so the arena must hold none. A
    // typed decimal o_type holds only decimals.
    if (typing == fluree_db_core::NumBigTyping::ByValue
        && !store.numbig_is_decimal_only(g_id, p_id))
        || store.dedicated_branch(g_id, RunSortOrder::Post).is_none()
    {
        return Some(false);
    }
    let decimal_type = decimal_type.as_u16();
    for leaf in
        crate::fast_path_common::leaf_entries_for_predicate(store, g_id, RunSortOrder::Post, p_id)
    {
        // POST sorts by predicate, then object type. Interior leaf extrema
        // prove uniformity without opening directories. Only the (at most two)
        // boundary leaves can require directory reads, even for huge predicates.
        if leaf.first_key.p_id == p_id && leaf.last_key.p_id == p_id {
            if leaf.first_key.o_type != decimal_type || leaf.last_key.o_type != decimal_type {
                return Some(false);
            }
            continue;
        }
        let dir = store.open_leaf_dir(&leaf.leaf_cid).ok()?;
        for entry in &dir.entries {
            if entry.row_count == 0 || entry.p_const.is_some_and(|p| p != p_id) {
                continue;
            }
            if entry.p_const != Some(p_id) || entry.o_type_const != Some(decimal_type) {
                return Some(false);
            }
        }
    }
    Some(true)
}

fn decimal_object_key(
    store: &BinaryIndexStore,
    g_id: GraphId,
    p_id: Option<u32>,
    value: &bigdecimal::BigDecimal,
) -> std::io::Result<(OType, u64)> {
    if store.decimal_encoding().inlines() {
        if let Some(key) = ObjKey::encode_decimal(value) {
            return Ok((OType::XSD_DECIMAL_INLINE, key.as_u64()));
        }
    }
    match p_id.and_then(|p| store.find_decimal_handles(g_id, p, value)) {
        Some(handles) if handles.is_empty() => Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "decimal absent from predicate arena",
        )),
        Some(handles) if handles.len() == 1 => store
            .num_big_typing()
            .o_type_for(OType::XSD_DECIMAL)
            .map(|o_type| (o_type, u64::from(handles[0])))
            .ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::Unsupported, "no NumBig decimal o_type")
            }),
        _ => Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "decimal arena unavailable or has multiple equal-value handles",
        )),
    }
}

fn infer_exact_datatype_sid_from_stats(
    stats_view: Option<&fluree_db_core::StatsView>,
    g_id: GraphId,
    p_id: RuntimePredicateId,
    value: &FlakeValue,
) -> Option<Sid> {
    let stats = stats_view?.get_graph_property(g_id, p_id)?;
    // Read the observed-tag *set*, never the `datatypes` counts: the counts
    // are novelty-merged as a blind ±1 delta log, so a no-op delete naming a
    // tag the base carries can zero that tag out while its data is still
    // there — and a scan narrowed to the surviving tag then returns rows that
    // don't match the query (#1738). The observed set is monotone under
    // retraction (asserts add, no retraction removes), and for a read below
    // the published index `t` the stats builder substitutes the historical
    // set (or clears it below the accumulation boundary), so "only one
    // string-compatible tag" is a conclusive statement about the whole
    // logical DB at the queried `t`. Empty means "unknown": no narrowing.
    if stats.observed_datatypes.is_empty() {
        return None;
    }
    let present: &[fluree_db_core::ValueTypeTag] = &stats.observed_datatypes;

    // Untyped string values can only match string-compatible datatypes, so
    // non-string tags on the predicate (int/date/ref/…) are irrelevant. Narrow
    // when exactly one string-compatible tag is present and it is non-lang
    // (langString needs a language id → multi-slice path). UNKNOWN is unsafe —
    // it may stand in for a string-valued datatype, so its presence declines
    // narrowing.
    if matches!(value, FlakeValue::String(_)) {
        if present.contains(&fluree_db_core::ValueTypeTag::UNKNOWN) {
            return None;
        }
        let mut strs: Vec<fluree_db_core::ValueTypeTag> = present
            .iter()
            .copied()
            .filter(|t| t.is_string_compatible())
            .collect();
        strs.sort();
        strs.dedup();
        return match strs.as_slice() {
            [only] if *only != fluree_db_core::ValueTypeTag::LANG_STRING => {
                datatype_sid_for_untyped_value(value, *only)
            }
            _ => None,
        };
    }

    // Non-string values: exact single-datatype inference.
    let mut tags = present.to_vec();
    tags.sort();
    tags.dedup();
    if tags.len() != 1 {
        return None;
    }
    datatype_sid_for_untyped_value(value, tags[0])
}

fn datatype_sid_for_untyped_value(
    value: &FlakeValue,
    tag: fluree_db_core::ValueTypeTag,
) -> Option<Sid> {
    match value {
        FlakeValue::Decimal(_) if tag == fluree_db_core::ValueTypeTag::DECIMAL => {
            Some(Sid::new(namespaces::XSD, xsd_names::DECIMAL))
        }
        // Untyped string → the single string-compatible datatype the caller's
        // stats gate selected. langString is intentionally absent: it needs a
        // language id, so it routes through the (future) multi-slice path.
        FlakeValue::String(_) => match tag {
            fluree_db_core::ValueTypeTag::STRING => {
                Some(Sid::new(namespaces::XSD, xsd_names::STRING))
            }
            fluree_db_core::ValueTypeTag::ANY_URI => {
                Some(Sid::new(namespaces::XSD, xsd_names::ANY_URI))
            }
            fluree_db_core::ValueTypeTag::NORMALIZED_STRING => {
                Some(Sid::new(namespaces::XSD, xsd_names::NORMALIZED_STRING))
            }
            fluree_db_core::ValueTypeTag::TOKEN => {
                Some(Sid::new(namespaces::XSD, xsd_names::TOKEN))
            }
            fluree_db_core::ValueTypeTag::LANGUAGE => {
                Some(Sid::new(namespaces::XSD, xsd_names::LANGUAGE))
            }
            fluree_db_core::ValueTypeTag::BASE64_BINARY => {
                Some(Sid::new(namespaces::XSD, xsd_names::BASE64_BINARY))
            }
            fluree_db_core::ValueTypeTag::HEX_BINARY => {
                Some(Sid::new(namespaces::XSD, xsd_names::HEX_BINARY))
            }
            _ => None,
        },
        _ => None,
    }
}

/// Routing stamp for `drain_count`: `proceed` when it counts the cursor
/// without binding rows, `fallback:gate_declined` when a per-row check
/// (`count_only_eligible`) sends `COUNT(*)` to the streaming drain.
fn stamp_scan_count_drain(counts: bool) {
    use crate::fast_path_outcome::{stamp_fast_path, FastPathFallback, FastPathOutcome};
    stamp_fast_path(
        "scan-count-drain",
        if counts {
            FastPathOutcome::Proceed
        } else {
            FastPathOutcome::Fallback(FastPathFallback::GateDeclined)
        },
    );
}

/// Routing stamp for a bare-number object: `proceed` when the scan seeks its
/// slices, `fallback:gate_declined` when it walks unnarrowed.
const BARE_NUMBER_SEEK_SITE: &str = "bare_number_seek";

fn stamp_bare_number_seek(seeks: bool) {
    use crate::fast_path_outcome::{stamp_fast_path, FastPathFallback, FastPathOutcome};
    stamp_fast_path(
        BARE_NUMBER_SEEK_SITE,
        if seeks {
            FastPathOutcome::Proceed
        } else {
            FastPathOutcome::Fallback(FastPathFallback::GateDeclined)
        },
    );
}

/// Routing stamp: a scan under a string object bound seeks the `o_type`
/// slices the bound admits (see `ObjectBounds::string_bound_otypes`).
const STRING_BOUND_SEEK_SITE: &str = "string_bound_seek";

/// Routing stamp: a scan seeks the one term an `=` against a typed literal
/// names (a pushed `FILTER(?o = "x"^^ex:T)`).
const TYPED_STRING_BOUND_SEEK_SITE: &str = "typed_string_bound_seek";

fn stamp_typed_string_bound_seek() {
    use crate::fast_path_outcome::{stamp_fast_path, FastPathOutcome};
    stamp_fast_path(TYPED_STRING_BOUND_SEEK_SITE, FastPathOutcome::Proceed);
}

/// The `o_type` a string of datatype `dt_sid` is keyed under in `store`
/// (`dt_otype` is the datatype's own, when it has one): a string-keyed
/// type's own, else the customer type of the datatype's id, as the indexer
/// keys an ill-typed literal (#1987).
fn string_keyed_otype(
    dt_otype: Option<OType>,
    dt_sid: &Sid,
    store: &BinaryIndexStore,
) -> Option<OType> {
    dt_otype.and_then(|ot| {
        if ot.is_string_keyed() {
            Some(ot)
        } else {
            store.find_dt_id(dt_sid).map(OType::customer_datatype)
        }
    })
}

/// Resolve `bounds`' typed string datatype
/// ([`ObjectBounds::resolve_string_datatype`]) for a reader of `ctx`'s
/// snapshot and, when given, `store`'s index, which keys it as
/// [`value_to_otype_okey`] keys a string of that datatype.
pub(crate) fn resolve_bound_datatype(
    bounds: &mut ObjectBounds,
    ctx: &ExecutionContext<'_>,
    store: Option<&BinaryIndexStore>,
) {
    use crate::parse::encode::IriEncoder;
    bounds.resolve_string_datatype(
        |iri| Some(ctx.active_snapshot.encode_datatype(iri)),
        |dt| store.and_then(|store| string_keyed_otype(otype_from_dt_sid(dt, store), dt, store)),
    );
}

/// Routing stamp: a scan seeks the key window of a numeric range bound (a
/// pushed `FILTER(?o > 10)`) rather than reading every value of the predicate.
const NUMERIC_RANGE_SEEK_SITE: &str = "numeric_range_seek";

fn stamp_numeric_range_seek() {
    use crate::fast_path_outcome::{stamp_fast_path, FastPathOutcome};
    stamp_fast_path(NUMERIC_RANGE_SEEK_SITE, FastPathOutcome::Proceed);
}

fn stamp_string_bound_seek() {
    use crate::fast_path_outcome::{stamp_fast_path, FastPathOutcome};
    stamp_fast_path(STRING_BOUND_SEEK_SITE, FastPathOutcome::Proceed);
}

/// One seek of a bare-number scan: the rows of `o_type` keyed `o_key`, or with
/// no `o_key` every row of `o_type`, left to the decoded-value filter.
pub(crate) type ObjectSlice = (OType, Option<u64>);

/// Every integer and float datatype, for a predicate whose datatypes are unknown.
const NUMERIC_TAGS: [fluree_db_core::ValueTypeTag; 15] = {
    use fluree_db_core::ValueTypeTag as T;
    [
        T::INTEGER,
        T::LONG,
        T::INT,
        T::SHORT,
        T::BYTE,
        T::UNSIGNED_LONG,
        T::UNSIGNED_INT,
        T::UNSIGNED_SHORT,
        T::UNSIGNED_BYTE,
        T::NON_NEGATIVE_INTEGER,
        T::POSITIVE_INTEGER,
        T::NON_POSITIVE_INTEGER,
        T::NEGATIVE_INTEGER,
        T::DOUBLE,
        T::FLOAT,
    ]
};

/// Every slice an untyped number can be stored under, in `o_type` order: one per
/// numeric datatype in `observed` (the predicate's observed datatypes; every
/// integer and float datatype when `None`), keyed by that datatype's encoding of
/// the value. The number is a `Long` or `Double` (a bare integer or double), or
/// a `Decimal` or `BigInt` (a bare decimal, or an integer too large for `i64`).
///
/// A bare number matches every numeric datatype holding an equal value, and
/// the families encode differently (`i64` keys for integer types, `f64` keys
/// for `xsd:double`/`xsd:float`), so no single seek covers them. Equality
/// follows `FlakeValue::numeric_cmp`: an integer has a float slice only when
/// `f64` holds it exactly, and a double has integer slices only when it is
/// integral.
///
/// Decimals may use inline keys. A decimal that doesn't fit inline, and an
/// integer beyond `i64`, live in the NumBig arena under the o_type of their
/// datatype ([`fluree_db_core::NumBigTyping`]): an integer tag reaches its
/// NumBig o_type when the value is an integer beyond `i64`, `DECIMAL` reaches
/// the decimal one, and `UNKNOWN` (or unknown datatypes) every NumBig o_type;
/// see [`numbig_slices`]. `p_id: None` searches every predicate's arena.
///
/// `None` for a non-finite value, so the caller scans unnarrowed under the
/// decoded-value filter. `Some(vec![])` means no row can hold the value.
pub(crate) fn untyped_numeric_slices(
    store: &BinaryIndexStore,
    g_id: GraphId,
    p_id: Option<u32>,
    observed: Option<&[fluree_db_core::ValueTypeTag]>,
    value: &FlakeValue,
    arena_is_current: bool,
) -> Option<Vec<ObjectSlice>> {
    use fluree_db_core::ValueTypeTag;

    let (as_i64, as_f64) = match value {
        FlakeValue::Long(n) => {
            let f = *n as f64;
            (Some(*n), (f < 2f64.powi(63) && f as i64 == *n).then_some(f))
        }
        FlakeValue::Double(d) if d.is_finite() => {
            let integral = d.fract() == 0.0 && *d >= -(2f64.powi(63)) && *d < 2f64.powi(63);
            (integral.then_some(*d as i64), Some(*d))
        }
        // A decimal or a big integer has an integer or float slice only where
        // that type holds the value exactly: `numeric_cmp` compares exactly.
        FlakeValue::Decimal(d) => (exact_i64(d), exact_f64(d)),
        FlakeValue::BigInt(b) => {
            let d = bigdecimal::BigDecimal::from((**b).clone());
            (exact_i64(&d), exact_f64(&d))
        }
        _ => return None,
    };
    // An arena integer lies outside `i64`, so only a value that is an integer
    // beyond `i64` can equal one.
    let big_int = match value {
        FlakeValue::BigInt(b) if as_i64.is_none() => Some((**b).clone()),
        FlakeValue::Decimal(d) if as_i64.is_none() && d.is_integer() => {
            num_bigint::ToBigInt::to_bigint(&**d)
        }
        FlakeValue::Double(d) if as_i64.is_none() && d.fract() == 0.0 => {
            bigdecimal::BigDecimal::try_from(*d)
                .ok()
                .and_then(|d| num_bigint::ToBigInt::to_bigint(&d))
        }
        _ => None,
    };

    let typing = store.num_big_typing();
    let mut wanted = NumBigWanted::default();
    if observed.is_none() {
        wanted.all(typing);
    }
    let mut slices = Vec::new();
    for &tag in observed.unwrap_or(&NUMERIC_TAGS) {
        if tag == ValueTypeTag::UNKNOWN {
            wanted.all(typing);
            continue;
        }
        if tag == ValueTypeTag::DECIMAL {
            wanted.decimal = typing.o_type_for(OType::XSD_DECIMAL);
            continue;
        }
        let key = if tag.is_integer_type() {
            if big_int.is_some() {
                let datatype = numeric_tag_o_type(tag);
                wanted
                    .integer
                    .extend(datatype.and_then(|ot| typing.o_type_for(ot)));
            }
            as_i64.map(|n| ObjKey::encode_i64(n).as_u64())
        } else if tag.is_float_type() {
            as_f64.map(|f| ObjKey::encode_f64(f).as_u64())
        } else {
            continue;
        };
        if let Some(key) = key {
            slices.push((numeric_tag_o_type(tag)?, Some(key)));
        }
    }
    if typing == fluree_db_core::NumBigTyping::ByValue && wanted.any() {
        // One o_type holds every arena value, so a seek reaching it looks for
        // the value both as a decimal and as an integer.
        wanted.all(typing);
    }
    if wanted.decimal.is_some() && store.decimal_encoding().inlines() {
        // Decimal rows can be inline as well as arena-backed. The inline key
        // is canonical, so one slice holds every scale of the value (`1.5`,
        // `1.50`).
        let decimal = match value {
            FlakeValue::Long(n) => Some(bigdecimal::BigDecimal::from(*n)),
            FlakeValue::Double(d) => bigdecimal::BigDecimal::try_from(*d).ok(),
            FlakeValue::Decimal(d) => Some((**d).clone()),
            FlakeValue::BigInt(b) => Some(bigdecimal::BigDecimal::from((**b).clone())),
            _ => None,
        };
        if let Some(key) = decimal.as_ref().and_then(ObjKey::encode_decimal) {
            slices.push((OType::XSD_DECIMAL_INLINE, Some(key.as_u64())));
        }
    }
    slices.extend(numbig_slices(
        store,
        g_id,
        p_id,
        value,
        big_int.as_ref(),
        &wanted,
        arena_is_current,
    ));
    slices.sort_unstable();
    slices.dedup();
    Some(slices)
}

/// The NumBig o_types a bare number may be stored under: the decimal one, and
/// one per integer datatype that can hold an integer beyond `i64`. Under
/// [`fluree_db_core::NumBigTyping::ByValue`] both name the one by-value
/// o_type.
#[derive(Default)]
struct NumBigWanted {
    decimal: Option<OType>,
    integer: Vec<OType>,
}

impl NumBigWanted {
    /// Every NumBig o_type of `typing`.
    fn all(&mut self, typing: fluree_db_core::NumBigTyping) {
        self.decimal = typing.o_type_for(OType::XSD_DECIMAL);
        self.integer = typing
            .o_types()
            .iter()
            .copied()
            .filter(|ot| ot.inline_twin().is_none_or(OType::is_integer))
            .collect();
    }

    fn any(&self) -> bool {
        self.decimal.is_some() || !self.integer.is_empty()
    }
}

/// `value` as an `i64`, when it is one exactly.
fn exact_i64(value: &bigdecimal::BigDecimal) -> Option<i64> {
    use num_traits::ToPrimitive;
    if value.is_integer() {
        value.to_i64()
    } else {
        None
    }
}

/// `value` as an `f64`, when an `f64` holds it exactly.
fn exact_f64(value: &bigdecimal::BigDecimal) -> Option<f64> {
    use num_traits::ToPrimitive;
    let f = value.to_f64().filter(|f| f.is_finite())?;
    let back = bigdecimal::BigDecimal::try_from(f).ok()?;
    (back.cmp(value) == std::cmp::Ordering::Equal).then_some(f)
}

/// The predicate's observed datatypes for [`untyped_numeric_slices`]; `None`
/// when unknown. The observed set, never the `datatypes` counts: a no-op
/// retraction can zero a tag's count while its rows remain (#1738).
pub(crate) fn observed_datatypes(
    stats_view: Option<&fluree_db_core::StatsView>,
    g_id: GraphId,
    p_id: u32,
) -> Option<&[fluree_db_core::ValueTypeTag]> {
    stats_view?
        .get_graph_property(g_id, RuntimePredicateId::from_u32(p_id))
        .map(|stats| stats.observed_datatypes.as_slice())
        .filter(|observed| !observed.is_empty())
}

/// NumBig rows a bare number can equal, under the o_types `wanted` names. Arena
/// handles reflect the index at `max_t`, so they are consulted only for a
/// current read; a value the index has not seen has no handle, and its novelty
/// rows reach the scan through the raw-flake lane. Otherwise each wanted
/// o_type is one whole slice.
fn numbig_slices(
    store: &BinaryIndexStore,
    g_id: GraphId,
    p_id: Option<u32>,
    value: &FlakeValue,
    big_int: Option<&num_bigint::BigInt>,
    wanted: &NumBigWanted,
    arena_is_current: bool,
) -> Vec<ObjectSlice> {
    // An arena integer lies outside `i64`, so the integer o_types are sought
    // only for an integer beyond `i64`, and the value as a decimal only under
    // the decimal o_type.
    let integer: &[OType] = if big_int.is_some() {
        &wanted.integer
    } else {
        &[]
    };
    let big_int = big_int.filter(|_| !integer.is_empty());
    let decimal = match value {
        FlakeValue::Long(n) => Some(bigdecimal::BigDecimal::from(*n)),
        FlakeValue::Double(d) => bigdecimal::BigDecimal::try_from(*d).ok(),
        FlakeValue::Decimal(d) => Some((**d).clone()),
        FlakeValue::BigInt(b) => Some(bigdecimal::BigDecimal::from((**b).clone())),
        _ => None,
    }
    .filter(|_| wanted.decimal.is_some());
    let whole = || -> Vec<ObjectSlice> {
        wanted
            .decimal
            .iter()
            .chain(integer)
            .map(|&ot| (ot, None))
            .collect()
    };
    if !arena_is_current || decimal_seeks_disabled() {
        return whole();
    }
    let mut slices = Vec::new();
    let mut push = |o_types: &[OType], handles: Vec<u32>| {
        for handle in handles {
            slices.extend(o_types.iter().map(|&ot| (ot, Some(u64::from(handle)))));
        }
    };
    let decimal_types: Vec<OType> = wanted.decimal.into_iter().collect();
    let big_int_value = big_int.map(|b| FlakeValue::BigInt(Box::new(b.clone())));
    match p_id {
        Some(p_id) => {
            if let Some(decimal) = &decimal {
                push(
                    &decimal_types,
                    store
                        .find_decimal_handles(g_id, p_id, decimal)
                        .unwrap_or_default(),
                );
            }
            if let Some(big_int) = &big_int_value {
                push(
                    integer,
                    store
                        .find_numbig_handle(g_id, p_id, big_int)
                        .into_iter()
                        .collect(),
                );
            }
        }
        None => {
            for (_, arena) in store.numbig_arenas(g_id) {
                if let Some(decimal) = &decimal {
                    push(&decimal_types, arena.find_bigdec_handles(decimal));
                }
                if let Some(big_int) = big_int {
                    push(integer, arena.find_bigint(big_int).into_iter().collect());
                }
            }
        }
    }
    slices
}

fn numeric_tag_o_type(tag: fluree_db_core::ValueTypeTag) -> Option<OType> {
    let sid = tag.to_sid()?;
    if sid.namespace_code != namespaces::XSD {
        return None;
    }
    fluree_vocab::datatype::KnownDatatype::from_xsd_local(&sid.name)
        .map(fluree_db_core::o_type_registry::known_datatype_to_otype)
}

/// One filter per slice, when scanning them one after another yields rows in
/// `order`: every key component that sorts ahead of `o_type` is bound, so the
/// slices are disjoint, ascending runs of one key prefix. Otherwise (or with
/// no slices) the unnarrowed `filter`, left to the decoded-value filter.
pub(crate) fn object_slice_filters(
    order: RunSortOrder,
    filter: BinaryFilter,
    slices: &[ObjectSlice],
) -> Vec<BinaryFilter> {
    let ordered = match order {
        RunSortOrder::Opst | RunSortOrder::OpstG => true,
        RunSortOrder::Post | RunSortOrder::PostG => filter.p_id.is_some(),
        RunSortOrder::Gspo => {
            filter.g_id.is_some() && filter.s_id.is_some() && filter.p_id.is_some()
        }
        _ => filter.s_id.is_some() && filter.p_id.is_some(),
    };
    if slices.is_empty() || !ordered {
        return vec![filter];
    }
    slices
        .iter()
        .map(|&(o_type, o_key)| BinaryFilter {
            o_type: Some(o_type.as_u16()),
            o_key,
            ..filter.clone()
        })
        .collect()
}

/// Resolve a datatype Sid to its exact OType.
///
/// Resolution order:
/// 1. Well-known: Sid → IRI → `resolve_iri_to_otype_option` (XSD, rdf:JSON, etc.)
/// 2. Custom persisted: Sid → positional `dt_id` → `OType::customer_datatype(dt_id)`
/// 3. Unknown (novelty-only custom type): `None`
fn otype_from_dt_sid(dt_sid: &Sid, store: &BinaryIndexStore) -> Option<OType> {
    // Well-known datatypes: resolve via IRI string matching.
    if let Some(iri) = store.sid_to_iri(dt_sid) {
        if let Some(ot) = fluree_db_core::o_type_registry::resolve_iri_to_otype_option(&iri) {
            return Some(ot);
        }
    }
    // Custom persisted datatypes: look up the Sid's position in the datatype dict.
    let dt_id = store.find_dt_id(dt_sid)?;
    Some(OType::customer_datatype(dt_id))
}

/// The inner-subject / inner-object bounds of a term variable in encoded
/// form. `NotFound` when a component is absent from the dictionaries (no
/// interned term can carry it); any other error leaves the bounds to the
/// decoded check.
fn encode_term_key_filter(
    bounds: &fluree_db_core::ObjectBounds,
    store: &BinaryIndexStore,
    dict_novelty: Option<&Arc<fluree_db_core::dict_novelty::DictNovelty>>,
) -> std::io::Result<TermKeyFilter> {
    let s_id = match bounds.term_subject.as_ref() {
        Some(sid) => Some(resolve_subject_v3(sid, store, dict_novelty)?),
        None => None,
    };
    let o = match bounds.term_object.as_ref() {
        Some((value, dtc)) => {
            let (dt, lang) = match dtc {
                DatatypeConstraint::Explicit(dt) => (dt.clone(), None),
                DatatypeConstraint::LangTag(tag) => (
                    Sid::new(namespaces::RDF, rdf_names::LANG_STRING),
                    Some(tag.as_ref()),
                ),
            };
            let (ot, key) = term_object_key(value, &dt, lang, store, dict_novelty)?;
            Some((ot.as_u16(), key))
        }
        None => None,
    };
    Ok(TermKeyFilter { s_id, o })
}

/// A term's object as a term key holds it. A decimal, big-integer or vector
/// object is keyed by the persisted string id of its canonical form; a form
/// the index never interned names no indexed term, so it is `NotFound`.
pub(crate) fn term_object_key(
    value: &FlakeValue,
    dt: &Sid,
    lang: Option<&str>,
    store: &BinaryIndexStore,
    dict_novelty: Option<&Arc<fluree_db_core::dict_novelty::DictNovelty>>,
) -> std::io::Result<(OType, u64)> {
    let Some((o_type, form)) = fluree_db_core::triple_term::lexical_term_object(value, dt) else {
        return value_to_otype_okey(value, dt, lang, store, dict_novelty, None);
    };
    match store.find_string_id(&form)? {
        Some(id) => Ok((o_type, u64::from(id))),
        None => Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "term object form is not interned",
        )),
    }
}

/// A constant triple term's handle: the term dictionary's, else the
/// provisional handle dictionary novelty gives a term the index has not
/// interned. A term neither holds is `NotFound`: no link names it, so the
/// pattern cannot match.
pub fn compose_term_handle(
    term: &fluree_db_core::TripleTermValue,
    store: &BinaryIndexStore,
    dict_novelty: Option<&Arc<fluree_db_core::dict_novelty::DictNovelty>>,
) -> std::io::Result<(OType, u64)> {
    use std::io::{Error, ErrorKind};
    match persisted_term_handle(term, store, dict_novelty) {
        Ok(Some(handle)) => return Ok((OType::TRIPLE_TERM, handle)),
        Ok(None) => {}
        Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::Unsupported) => {}
        Err(e) => return Err(e),
    }
    // A provisional handle's key names its nested term's handle, so a term
    // whose nested term has none stays materialized too.
    if let FlakeValue::TripleTerm(inner) = &term.o {
        compose_term_handle(inner, store, dict_novelty)?;
    }
    let provisional = dict_novelty
        .filter(|dn| dn.is_initialized())
        .and_then(|dn| dn.terms.find(term))
        .zip(store.sid_to_p_id(&term.p))
        .map(|(index, p_id)| fluree_db_core::triple_term::novelty_term_handle(p_id, index));
    match provisional {
        Some(handle) => Ok((OType::TRIPLE_TERM, handle)),
        None => Err(Error::new(
            ErrorKind::NotFound,
            "triple term is not interned",
        )),
    }
}

/// The handle the persisted term dictionary holds for `term`.
fn persisted_term_handle(
    term: &fluree_db_core::TripleTermValue,
    store: &BinaryIndexStore,
    dict_novelty: Option<&Arc<fluree_db_core::dict_novelty::DictNovelty>>,
) -> std::io::Result<Option<u64>> {
    let Some(p_id) = store.sid_to_p_id(&term.p) else {
        return Ok(None);
    };
    let s_id = resolve_subject_v3(&term.s, store, dict_novelty)?;
    let (o_type, o_key) =
        term_object_key(&term.o, &term.dt, term.lang.as_deref(), store, dict_novelty)?;
    store.find_term_handle(&fluree_db_core::triple_term::TermKey {
        s_id,
        p_id,
        o_type,
        o_key,
    })
}

/// The encoded base edge behind any term handle: the dictionary's key, or for
/// a provisional handle the key its novelty term encodes to. `None` when
/// neither dictionary can name it.
pub(crate) fn term_key_for_handle(
    handle: u64,
    store: &BinaryIndexStore,
    dict_novelty: Option<&Arc<fluree_db_core::dict_novelty::DictNovelty>>,
) -> std::io::Result<Option<fluree_db_core::triple_term::TermKey>> {
    use fluree_db_core::triple_term::{novelty_term_index, term_handle_p_id, TermKey};
    let Some(index) = novelty_term_index(handle) else {
        return store.resolve_term_key(handle);
    };
    let Some(term) = dict_novelty.and_then(|dn| dn.terms.resolve(index)) else {
        return Ok(None);
    };
    let encoded = resolve_subject_v3(&term.s, store, dict_novelty).and_then(|s_id| {
        term_object_key(&term.o, &term.dt, term.lang.as_deref(), store, dict_novelty).map(
            |(o_type, o_key)| TermKey {
                s_id,
                p_id: term_handle_p_id(handle),
                o_type,
                o_key,
            },
        )
    });
    match encoded {
        Ok(key) => Ok(Some(key)),
        Err(e)
            if matches!(
                e.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::Unsupported
            ) =>
        {
            Ok(None)
        }
        Err(e) => Err(e),
    }
}

/// Simplified FlakeValue → (OType, o_key) translation for fast-path operators.
///
/// Uses default OType for each value variant (no dt_sid/lang context needed).
/// Works for the common cases in bound-object count queries. Does not handle
/// langString (no language tag available) or custom datatypes.
pub(crate) fn value_to_otype_okey_simple(
    val: &FlakeValue,
    store: &BinaryIndexStore,
) -> std::io::Result<(OType, u64)> {
    use fluree_db_core::value_id::ObjKey;
    use std::io::{Error, ErrorKind};

    match val {
        FlakeValue::Null => Ok((OType::NULL, 0)),
        FlakeValue::Boolean(b) => Ok((OType::XSD_BOOLEAN, *b as u64)),
        FlakeValue::Long(n) => Ok((OType::XSD_INTEGER, ObjKey::encode_i64(*n).as_u64())),
        FlakeValue::TripleTerm(term) => compose_term_handle(term, store, None),
        // Every double, ±INF and NaN included, has its stored key: a bound
        // object matches the stored term (SPARQL 1.1 §18.3.1).
        FlakeValue::Double(d) => Ok((OType::XSD_DOUBLE, ObjKey::encode_f64(*d).as_u64())),
        FlakeValue::Ref(sid) => {
            // Resolve via `sid_to_store_s_id`: a fast by-parts lookup, then a
            // fallback that rebuilds the IRI *from the store's own namespace
            // table* (`store.sid_to_iri`) and re-finds it. This recovers the
            // common by-parts miss where the SID is EMPTY/OVERFLOW-coded and
            // carries the full IRI in `name` (e.g. an rdfs:Class object after
            // bulk import), so a *present* ref isn't mistaken for absent.
            //
            // It is NOT a general "decode via the query snapshot" fallback —
            // this helper only has the store, so for non-EMPTY codes it relies
            // on canonical encoding keeping snapshot/store namespace codes in
            // agreement. Only a miss through both steps is treated as absent,
            // letting the caller short-circuit to the overlay-only path
            // (NotFound) instead of scanning the whole predicate.
            let s_id = crate::sid_iri::sid_to_store_s_id(store, sid)?.ok_or_else(|| {
                Error::new(ErrorKind::NotFound, "ref object not found in V6 dict")
            })?;
            Ok((OType::IRI_REF, s_id))
        }
        FlakeValue::String(s) => {
            // String interning has no namespace dimension, so a miss here is a
            // reliable "absent from base dict" signal (NotFound).
            let str_id = store
                .find_string_id(s)
                .map_err(|e| Error::other(format!("find_string_id: {e}")))?
                .ok_or_else(|| {
                    Error::new(ErrorKind::NotFound, "string value not found in V6 dict")
                })?;
            Ok((OType::XSD_STRING, str_id as u64))
        }
        FlakeValue::Json(s) => {
            let str_id = store
                .find_string_id(s)
                .map_err(|e| Error::other(format!("find_string_id: {e}")))?
                .ok_or_else(|| {
                    Error::new(ErrorKind::NotFound, "JSON value not found in V6 dict")
                })?;
            Ok((OType::RDF_JSON, str_id as u64))
        }
        FlakeValue::Date(d) => Ok((
            OType::XSD_DATE,
            ObjKey::encode_date(d.days_since_epoch()).as_u64(),
        )),
        FlakeValue::DateTime(dt) => Ok((
            OType::XSD_DATE_TIME,
            ObjKey::encode_datetime(dt.epoch_micros()).as_u64(),
        )),
        FlakeValue::Time(t) => Ok((
            OType::XSD_TIME,
            ObjKey::encode_time(t.micros_since_midnight()).as_u64(),
        )),
        FlakeValue::GYear(g) => Ok((OType::XSD_G_YEAR, ObjKey::encode_g_year(g.year()).as_u64())),
        FlakeValue::GYearMonth(g) => Ok((
            OType::XSD_G_YEAR_MONTH,
            ObjKey::encode_g_year_month(g.year(), g.month()).as_u64(),
        )),
        FlakeValue::GMonth(g) => Ok((
            OType::XSD_G_MONTH,
            ObjKey::encode_g_month(g.month()).as_u64(),
        )),
        FlakeValue::GDay(g) => Ok((OType::XSD_G_DAY, ObjKey::encode_g_day(g.day()).as_u64())),
        FlakeValue::GMonthDay(g) => Ok((
            OType::XSD_G_MONTH_DAY,
            ObjKey::encode_g_month_day(g.month(), g.day()).as_u64(),
        )),
        FlakeValue::YearMonthDuration(d) => Ok((
            OType::XSD_YEAR_MONTH_DURATION,
            ObjKey::encode_year_month_dur(d.months()).as_u64(),
        )),
        FlakeValue::DayTimeDuration(d) => Ok((
            OType::XSD_DAY_TIME_DURATION,
            ObjKey::encode_day_time_dur(d.micros()).as_u64(),
        )),
        FlakeValue::Duration(d) => {
            // Generic durations intern their canonical lexical form in the
            // string dict (see DecodeKind::Duration on the decode side), so a
            // miss is a reliable "absent from base dict" signal (NotFound),
            // like String.
            let str_id = store
                .find_string_id(&d.to_canonical_string())
                .map_err(|e| Error::other(format!("find_string_id: {e}")))?
                .ok_or_else(|| {
                    Error::new(ErrorKind::NotFound, "duration value not found in V6 dict")
                })?;
            Ok((OType::XSD_DURATION, str_id as u64))
        }
        _ => Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            format!("unsupported FlakeValue variant for V6 fast-path: {val:?}"),
        )),
    }
}

#[cfg(test)]
mod bounded_overlay_walk_tests {
    //! The two invariants that make a bound-term overlay translation sound
    //! (fluree/db#1722). Both are checked against a real `Novelty` / real
    //! `resolve_overlay_ops`, over randomized inputs, with no binary store —
    //! the store only affects how a flake is *encoded*, never which flakes the
    //! walk yields or how a fact's lifecycle resolves.

    use super::*;
    use fluree_db_core::flake::FlakeMeta;
    use fluree_db_core::OverlayProvider;
    use fluree_db_novelty::Novelty;

    fn sid(ns: u16, name: &str) -> Sid {
        Sid::new(ns, name)
    }

    /// `OverlayOp` is a foreign type without `PartialEq`; compare by value.
    fn op_tuple(o: &OverlayOp) -> (u64, u32, u16, u64, u64, i64, bool) {
        (o.s_id, o.p_id, o.o_type, o.o_key, o.o_i, o.t, o.op)
    }

    /// SplitMix64 — deterministic, dependency-free.
    fn rng(state: &mut u64) -> u64 {
        *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = *state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Novelty with `commits` commits over a small subject/predicate space, so
    /// fact keys repeat and assert/retract lifecycles genuinely interleave
    /// across segments.
    fn build_novelty(seed: u64, commits: i64, per_commit: usize) -> Novelty {
        let mut st = seed;
        let mut n = Novelty::new(0);
        let no_graphs: HashMap<Sid, fluree_db_core::GraphId> = HashMap::new();
        for t in 1..=commits {
            let mut flakes = Vec::with_capacity(per_commit);
            for _ in 0..per_commit {
                let s = sid(100, &format!("s{}", rng(&mut st) % 7));
                let p = sid(101, &format!("p{}", rng(&mut st) % 5));
                let o = FlakeValue::Long((rng(&mut st) % 4) as i64);
                let op = !rng(&mut st).is_multiple_of(3); // ~1/3 retractions
                let m = if rng(&mut st).is_multiple_of(4) {
                    Some(FlakeMeta::with_index((rng(&mut st) % 3) as i32))
                } else {
                    None
                };
                flakes.push(Flake::new(
                    s,
                    p,
                    o,
                    sid(fluree_vocab::namespaces::XSD, "integer"),
                    t,
                    op,
                    m,
                ));
            }
            // Ignore per-commit dedup rejections; whatever lands is our fixture.
            let _ = n.apply_commit(flakes, t, &no_graphs);
        }
        n
    }

    fn walk(n: &Novelty, w: Option<&BoundedOverlayWalk>, to_t: i64) -> Vec<Flake> {
        let (index, first, rhs, leftmost) = match w {
            Some(w) => (w.index, Some(&w.first), Some(&w.rhs), false),
            None => (IndexType::Spot, None, None, true),
        };
        let mut out = Vec::new();
        n.for_each_overlay_flake(0, index, first, rhs, leftmost, to_t, &mut |f| {
            out.push(f.clone());
        });
        out
    }

    fn sorted(mut v: Vec<Flake>) -> Vec<Flake> {
        v.sort_by(IndexType::Spot.comparator());
        v
    }

    /// INVARIANT A (window completeness): the bounded walk yields EXACTLY the
    /// flakes of the whole walk that carry the bracketed term — no misses (which
    /// would leak a stale base row) and no strays.
    #[test]
    fn bounded_walk_yields_exactly_the_bracketed_terms() {
        for seed in 0..24u64 {
            let n = build_novelty(seed, 12, 9);
            // Several `to_t` values, including mid-history (time travel).
            for to_t in [3i64, 7, 12, i64::MAX] {
                let all = walk(&n, None, to_t);

                for k in 0..7 {
                    let s = sid(100, &format!("s{k}"));
                    let w = BinaryScanOperator::bounded_overlay_walk(&Some(s.clone()), &None, None)
                        .expect("subject bracket");
                    assert_eq!(w.index, IndexType::Spot);
                    let expected: Vec<Flake> =
                        sorted(all.iter().filter(|f| f.s == s).cloned().collect());
                    assert_eq!(
                        sorted(walk(&n, Some(&w), to_t)),
                        expected,
                        "subject window mismatch (seed {seed}, to_t {to_t}, s{k})"
                    );
                }

                for (i, j) in (0..7).flat_map(|i| (0..5).map(move |j| (i, j))) {
                    let s = sid(100, &format!("s{i}"));
                    let p = sid(101, &format!("p{j}"));
                    let w = BinaryScanOperator::bounded_overlay_walk(
                        &Some(s.clone()),
                        &Some(p.clone()),
                        None,
                    )
                    .expect("subject+predicate bracket");
                    assert_eq!(w.index, IndexType::Spot);
                    let expected: Vec<Flake> = sorted(
                        all.iter()
                            .filter(|f| f.s == s && f.p == p)
                            .cloned()
                            .collect(),
                    );
                    assert_eq!(
                        sorted(walk(&n, Some(&w), to_t)),
                        expected,
                        "subject+predicate window mismatch (seed {seed}, to_t {to_t}, s{i}, p{j})"
                    );
                }

                for k in 0..5 {
                    let p = sid(101, &format!("p{k}"));
                    let w = BinaryScanOperator::bounded_overlay_walk(&None, &Some(p.clone()), None)
                        .expect("predicate bracket");
                    assert_eq!(w.index, IndexType::Psot);
                    let expected: Vec<Flake> =
                        sorted(all.iter().filter(|f| f.p == p).cloned().collect());
                    assert_eq!(
                        sorted(walk(&n, Some(&w), to_t)),
                        expected,
                        "predicate window mismatch (seed {seed}, to_t {to_t}, p{k})"
                    );
                }
            }
        }
    }

    /// A subject absent from novelty must yield an EMPTY window, not the whole
    /// graph — the failure mode where a mis-built bracket silently degrades to
    /// `leftmost` and re-scans everything.
    #[test]
    fn bounded_walk_on_absent_subject_is_empty() {
        let n = build_novelty(99, 10, 8);
        let w = BinaryScanOperator::bounded_overlay_walk(&Some(sid(100, "nope")), &None, None)
            .expect("subject bracket");
        assert!(walk(&n, Some(&w), i64::MAX).is_empty());
        assert!(!walk(&n, None, i64::MAX).is_empty(), "fixture non-empty");
    }

    #[test]
    fn reference_object_window_preserves_complete_fact_histories() {
        let mut novelty = Novelty::new(0);
        let graphs = HashMap::new();
        let target = FlakeValue::Ref(sid(100, "target"));
        for t in 1..=6 {
            let mut flakes = Vec::new();
            for i in 0..30 {
                // Adjacent reference values, repeated facts, different
                // predicates and list positions all share the same window.
                let object = match i % 3 {
                    0 => target.clone(),
                    1 => FlakeValue::Ref(sid(100, "target-next")),
                    _ => FlakeValue::Long(i),
                };
                flakes.push(Flake::new(
                    sid(101, &format!("s{i}")),
                    sid(102, &format!("p{}", i % 4)),
                    object,
                    sid(103, &format!("dt{}", i % 2)),
                    t,
                    t % 2 == 1,
                    Some(FlakeMeta::with_index((i % 3) as i32)),
                ));
            }
            novelty.apply_commit(flakes, t, &graphs).expect("commit");
        }
        let bound = BinaryScanOperator::bounded_object_walk(Some(&target), None)
            .expect("reference bracket");
        assert_eq!(bound.index, IndexType::Opst);
        let events = |flakes: Vec<Flake>| {
            sorted(flakes)
                .into_iter()
                .map(|f| {
                    let (t, op) = (f.t, f.op);
                    (f, t, op) // Flake equality alone intentionally ignores t/op.
                })
                .collect::<Vec<_>>()
        };
        for to_t in [1, 2, 3, 6, i64::MAX] {
            let expected = walk(&novelty, None, to_t)
                .into_iter()
                .filter(|f| f.o == target)
                .collect();
            assert_eq!(events(walk(&novelty, Some(&bound), to_t)), events(expected));
        }
        // A predicate+reference bracket uses POST, including its complete
        // datatype range. This must be the intersection, not either whole run.
        for predicate in [sid(102, "p0"), sid(102, "p3"), sid(102, "absent")] {
            let bound =
                BinaryScanOperator::bounded_object_walk(Some(&target), Some(&predicate)).unwrap();
            assert_eq!(bound.index, IndexType::Post);
            for to_t in [1, 2, 3, 6, i64::MAX] {
                let expected = walk(&novelty, None, to_t)
                    .into_iter()
                    .filter(|f| f.o == target && f.p == predicate)
                    .collect();
                assert_eq!(events(walk(&novelty, Some(&bound), to_t)), events(expected));
            }
        }
        let missing = FlakeValue::Ref(sid(100, "absent"));
        let bound = BinaryScanOperator::bounded_object_walk(Some(&missing), None).unwrap();
        assert!(walk(&novelty, Some(&bound), i64::MAX).is_empty());
    }

    /// A term object's window is the run of terms sharing its base subject
    /// and predicate: every flake on the target term, nothing from another
    /// base edge.
    #[test]
    fn term_object_window_holds_the_terms_of_its_base_edge() {
        let mut novelty = Novelty::new(0);
        let graphs = HashMap::new();
        let term = |s: &str, p: &str, o: i64| {
            FlakeValue::TripleTerm(Box::new(fluree_db_core::TripleTermValue {
                s: sid(100, s),
                p: sid(100, p),
                o: FlakeValue::Long(o),
                dt: sid(2, "integer"),
                lang: None,
            }))
        };
        let reifies = sid(3, "reifies");
        let target = term("a", "p", 1);
        let objects = [
            target.clone(),
            term("a", "p", 2),
            term("a", "q", 1),
            term("b", "p", 1),
            FlakeValue::Ref(sid(100, "a")),
        ];
        for t in 1..=4 {
            let flakes = (0..20)
                .map(|i| {
                    Flake::new(
                        sid(101, &format!("r{i}")),
                        reifies.clone(),
                        objects[i % objects.len()].clone(),
                        sid(103, "tripleTerm"),
                        t,
                        t % 2 == 1,
                        None,
                    )
                })
                .collect();
            novelty.apply_commit(flakes, t, &graphs).expect("commit");
        }
        let bound = BinaryScanOperator::bounded_object_walk(Some(&target), Some(&reifies))
            .expect("term bracket");
        assert_eq!(bound.index, IndexType::Post);
        let in_run = |f: &Flake| match &f.o {
            FlakeValue::TripleTerm(t) => t.s == sid(100, "a") && t.p == sid(100, "p"),
            _ => false,
        };
        for to_t in [1, 2, 4] {
            let all = walk(&novelty, None, to_t);
            let window = sorted(walk(&novelty, Some(&bound), to_t));
            assert_eq!(
                window,
                sorted(all.iter().filter(|f| in_run(f)).cloned().collect())
            );
            assert!(window.iter().any(|f| f.o == target));
        }
    }

    /// One subject and predicate, several reference values with full
    /// assert/retract histories and datatypes: the window is exactly the bound
    /// value's history, not a neighbouring value's or another predicate's.
    #[test]
    fn subject_predicate_reference_window_keeps_fact_histories() {
        let mut novelty = Novelty::new(0);
        let graphs = HashMap::new();
        let s = sid(100, "s");
        let p = sid(101, "p");
        let target = FlakeValue::Ref(sid(102, "target"));
        for t in 1..=6 {
            let mut flakes = Vec::new();
            for (dt, list_index) in [("dt0", 0), ("dt1", 1)] {
                let fact = |s: &Sid, p: &Sid, o: FlakeValue| {
                    Flake::new(
                        s.clone(),
                        p.clone(),
                        o,
                        sid(103, dt),
                        t,
                        t % 2 == 1,
                        Some(FlakeMeta::with_index(list_index)),
                    )
                };
                flakes.push(fact(&s, &p, target.clone()));
                flakes.push(fact(&s, &p, FlakeValue::Ref(sid(102, "target-next"))));
                flakes.push(fact(&s, &p, FlakeValue::Ref(sid(102, "target-prev"))));
                flakes.push(fact(&s, &sid(101, "q"), target.clone()));
                flakes.push(fact(&sid(100, "t"), &p, target.clone()));
            }
            novelty.apply_commit(flakes, t, &graphs).expect("commit");
        }
        let walk_bound = BinaryScanOperator::bounded_overlay_walk(
            &Some(s.clone()),
            &Some(p.clone()),
            Some(&target),
        )
        .expect("bracket");
        assert_eq!(walk_bound.index, IndexType::Spot);
        let events = |flakes: Vec<Flake>| {
            sorted(flakes)
                .into_iter()
                .map(|f| {
                    let (t, op) = (f.t, f.op);
                    (f, t, op) // Flake equality alone intentionally ignores t/op.
                })
                .collect::<Vec<_>>()
        };
        for to_t in [1, 2, 3, 6, i64::MAX] {
            let expected: Vec<Flake> = walk(&novelty, None, to_t)
                .into_iter()
                .filter(|f| f.s == s && f.p == p && f.o == target)
                .collect();
            assert!(!expected.is_empty());
            assert_eq!(
                events(walk(&novelty, Some(&walk_bound), to_t)),
                events(expected)
            );
        }
        let absent = FlakeValue::Ref(sid(102, "absent"));
        let walk_absent =
            BinaryScanOperator::bounded_overlay_walk(&Some(s.clone()), &Some(p), Some(&absent))
                .expect("bracket");
        assert!(walk(&novelty, Some(&walk_absent), i64::MAX).is_empty());
    }

    /// A literal object does not narrow beneath subject+predicate: `Long(5)`
    /// and `Double(5.0)` both stay in the window, as do all other values.
    #[test]
    fn subject_predicate_window_keeps_every_literal() {
        let mut novelty = Novelty::new(0);
        let graphs = HashMap::new();
        let (s, p) = (sid(100, "s"), sid(101, "p"));
        let flakes = [
            (FlakeValue::Long(5), "integer"),
            (FlakeValue::Double(5.0), "double"),
            (FlakeValue::Long(6), "integer"),
            (FlakeValue::String("5".into()), "string"),
        ]
        .into_iter()
        .map(|(o, dt)| Flake::new(s.clone(), p.clone(), o, sid(2, dt), 1, true, None))
        .collect();
        novelty.apply_commit(flakes, 1, &graphs).expect("commit");
        for bound in [FlakeValue::Long(5), FlakeValue::Double(5.0)] {
            let w = BinaryScanOperator::bounded_overlay_walk(
                &Some(s.clone()),
                &Some(p.clone()),
                Some(&bound),
            )
            .expect("bracket");
            assert_eq!(walk(&novelty, Some(&w), i64::MAX).len(), 4);
        }
    }

    #[test]
    fn object_window_does_not_narrow_literal_match_semantics() {
        for value in [
            FlakeValue::Long(5),
            FlakeValue::Double(5.0),
            FlakeValue::Double(f64::NAN),
            FlakeValue::String("5".into()),
        ] {
            assert!(BinaryScanOperator::bounded_object_walk(Some(&value), None).is_none());
        }
        assert!(BinaryScanOperator::bounded_object_walk(None, None).is_none());
    }

    /// Beneath no predicate an object does not narrow: SPOT scatters it across
    /// the subject's predicates, so the window holds every predicate/object
    /// for that subject and an object-typed pattern can never lose a novelty
    /// retraction.
    #[test]
    fn subject_bracket_without_predicate_ignores_bound_object() {
        let n = build_novelty(7, 10, 9);
        let s = sid(100, "s3");
        let object = FlakeValue::Ref(sid(100, "s1"));
        let w = BinaryScanOperator::bounded_overlay_walk(&Some(s.clone()), &None, Some(&object))
            .expect("bracket");
        let got = walk(&n, Some(&w), i64::MAX);
        let distinct_objects: std::collections::HashSet<_> =
            got.iter().map(|f| f.o.clone()).collect();
        let distinct_preds: std::collections::HashSet<_> =
            got.iter().map(|f| f.p.clone()).collect();
        assert!(got.iter().all(|f| f.s == s));
        assert!(
            distinct_objects.len() > 1 && distinct_preds.len() > 1,
            "fixture should span several predicates/objects for s3"
        );
    }

    /// INVARIANT B (resolve is subset-stable): lifecycle resolution decides each
    /// fact key independently, so resolving one subject's ops in isolation gives
    /// the same survivors as resolving the whole graph and then filtering. This
    /// is what lets the window be built before `resolve_overlay_ops` runs.
    #[test]
    fn resolve_is_stable_under_subject_partition() {
        for seed in 0..32u64 {
            let mut st = seed;
            let mut ops: Vec<OverlayOp> = Vec::new();
            for _ in 0..160 {
                ops.push(OverlayOp {
                    s_id: rng(&mut st) % 6,
                    p_id: (rng(&mut st) % 4) as u32,
                    o_type: 0,
                    o_key: rng(&mut st) % 3,
                    o_i: LIST_INDEX_NONE,
                    t: (rng(&mut st) % 9) as i64,
                    op: rng(&mut st).is_multiple_of(2),
                    g_id: 0,
                });
            }

            let mut whole = ops.clone();
            sort_overlay_ops(&mut whole, RunSortOrder::Spot);
            resolve_overlay_ops(&mut whole);

            for s_id in 0..6u64 {
                let mut part: Vec<OverlayOp> =
                    ops.iter().filter(|o| o.s_id == s_id).copied().collect();
                sort_overlay_ops(&mut part, RunSortOrder::Spot);
                resolve_overlay_ops(&mut part);

                let from_whole: Vec<_> = whole
                    .iter()
                    .filter(|o| o.s_id == s_id)
                    .map(op_tuple)
                    .collect();
                let part: Vec<_> = part.iter().map(op_tuple).collect();
                assert_eq!(
                    part, from_whole,
                    "resolve differs for s_id {s_id} (seed {seed})"
                );
            }
        }
    }

    /// The predicate half of Invariant B: the same subset-stability must hold
    /// for a predicate-bracketed window, since `bounded_overlay_walk` falls back
    /// to a predicate bracket when only the predicate is bound.
    #[test]
    fn resolve_is_stable_under_predicate_partition() {
        for seed in 100..132u64 {
            let mut st = seed;
            let mut ops: Vec<OverlayOp> = Vec::new();
            for _ in 0..160 {
                ops.push(OverlayOp {
                    s_id: rng(&mut st) % 6,
                    p_id: (rng(&mut st) % 4) as u32,
                    o_type: 0,
                    o_key: rng(&mut st) % 3,
                    o_i: LIST_INDEX_NONE,
                    t: (rng(&mut st) % 9) as i64,
                    op: rng(&mut st).is_multiple_of(2),
                    g_id: 0,
                });
            }

            let mut whole = ops.clone();
            sort_overlay_ops(&mut whole, RunSortOrder::Psot);
            resolve_overlay_ops(&mut whole);

            for p_id in 0..4u32 {
                let mut part: Vec<OverlayOp> =
                    ops.iter().filter(|o| o.p_id == p_id).copied().collect();
                sort_overlay_ops(&mut part, RunSortOrder::Psot);
                resolve_overlay_ops(&mut part);

                let from_whole: Vec<_> = whole
                    .iter()
                    .filter(|o| o.p_id == p_id)
                    .map(op_tuple)
                    .collect();
                let part: Vec<_> = part.iter().map(op_tuple).collect();
                assert_eq!(
                    part, from_whole,
                    "resolve differs for p_id {p_id} (seed {seed})"
                );
            }
        }
    }

    /// The bracket is a leading-term bracket, so a fact key can never straddle
    /// the window boundary: every op sharing a `FactKeyV3` shares its subject
    /// AND its predicate. Pins the premise Invariant B relies on.
    #[test]
    fn fact_key_implies_same_subject_and_predicate() {
        let a = OverlayOp {
            s_id: 3,
            p_id: 9,
            o_type: 1,
            o_key: 4,
            o_i: LIST_INDEX_NONE,
            t: 5,
            op: true,
            g_id: 0,
        };
        let b = OverlayOp {
            t: 8,
            op: false,
            ..a
        };
        assert_eq!(a.fact_key(), b.fact_key());
        assert_eq!((a.s_id, a.p_id), (b.s_id, b.p_id));

        let other_subject = OverlayOp { s_id: 4, ..a };
        assert_ne!(a.fact_key(), other_subject.fact_key());
        let other_pred = OverlayOp { p_id: 10, ..a };
        assert_ne!(a.fact_key(), other_pred.fact_key());
    }

    /// An unbound subject AND predicate must decline the bounded path entirely
    /// (a wildcard scan still needs the whole-overlay product), and a bound
    /// object alone must NOT enable it — the OPST/cross-type case is
    /// deliberately excluded.
    #[test]
    fn declines_when_no_sid_or_pid_is_bound() {
        assert!(BinaryScanOperator::bounded_overlay_walk(&None, &None, None).is_none());
    }

    /// With both bound, the subject wins (the more selective term in practice).
    #[test]
    fn prefers_subject_over_predicate() {
        let w = BinaryScanOperator::bounded_overlay_walk(
            &Some(sid(100, "s1")),
            &Some(sid(101, "p1")),
            None,
        )
        .expect("bracket");
        assert_eq!(w.index, IndexType::Spot);
        // The SPOT bracket leads with the subject, then the predicate.
        assert_eq!(w.first.s, sid(100, "s1"));
        assert_eq!(w.rhs.s, sid(100, "s1"));
        assert_eq!(w.first.p, sid(101, "p1"));
        assert_eq!(w.rhs.p, sid(101, "p1"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fluree_db_core::{
        stats_view::GraphPropertyStatData, NumBigTyping, StatsView, ValueTypeTag,
    };

    #[test]
    fn string_not_found_error_preserves_short_values_and_truncates_ascii() {
        for (value, preview) in [
            (String::new(), String::new()),
            ("tolerance ±0.1".to_owned(), "tolerance ±0.1".to_owned()),
            ("a".repeat(50), "a".repeat(50)),
            ("a".repeat(51), "a".repeat(50)),
        ] {
            let error = string_not_found_error(&value);
            assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
            assert_eq!(
                error.to_string(),
                format!("string not found in dict: {preview}")
            );
        }
    }

    #[test]
    fn string_not_found_error_handles_multibyte_characters_at_truncation_boundary() {
        // Byte 50 splits each of these UTF-8 characters. Formatting the
        // dictionary miss must return an error rather than panic.
        for character in ['±', '界', '🦀'] {
            let preview = format!("{}{character}", "a".repeat(49));
            let value = format!("{preview} trailing text");
            let error = string_not_found_error(&value);
            assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
            assert_eq!(
                error.to_string(),
                format!("string not found in dict: {preview}")
            );
        }

        // Fewer than 50 characters can still exceed 50 bytes.
        let value = "界".repeat(20);
        assert_eq!(
            string_not_found_error(&value).to_string(),
            format!("string not found in dict: {value}")
        );
    }

    fn stats_with(
        datatypes: Vec<(ValueTypeTag, u64)>,
        observed_datatypes: Vec<ValueTypeTag>,
    ) -> StatsView {
        let mut stats = StatsView::default();
        stats.graph_properties.insert(
            0,
            HashMap::from([(
                RuntimePredicateId::from_u32(7),
                GraphPropertyStatData {
                    count: 10,
                    ndv_values: 0,
                    ndv_subjects: 0,
                    datatypes,
                    observed_datatypes,
                },
            )]),
        );
        stats
    }

    /// Slices on predicate 7 of an index holding no NumBig arena.
    fn slices_for(
        observed: Option<&[ValueTypeTag]>,
        value: FlakeValue,
        arena_is_current: bool,
    ) -> Option<Vec<ObjectSlice>> {
        typed_slices_for(NumBigTyping::Declared, observed, value, arena_is_current)
    }

    /// [`slices_for`] on an index of `typing`.
    fn typed_slices_for(
        typing: NumBigTyping,
        observed: Option<&[ValueTypeTag]>,
        value: FlakeValue,
        arena_is_current: bool,
    ) -> Option<Vec<ObjectSlice>> {
        let mut store = BinaryIndexStore::empty();
        store.set_num_big_typing_for_test(typing);
        untyped_numeric_slices(&store, 0, Some(7), observed, &value, arena_is_current)
    }

    fn big_int(s: &str) -> FlakeValue {
        FlakeValue::BigInt(Box::new(s.parse().unwrap()))
    }

    fn int_key(n: i64) -> Option<u64> {
        Some(ObjKey::encode_i64(n).as_u64())
    }

    fn f64_key(f: f64) -> Option<u64> {
        Some(ObjKey::encode_f64(f).as_u64())
    }

    #[test]
    fn bare_number_seeks_every_numeric_datatype_of_the_predicate() {
        let observed = [
            ValueTypeTag::INTEGER,
            ValueTypeTag::LONG,
            ValueTypeTag::DOUBLE,
            ValueTypeTag::STRING,
        ];
        let expected = vec![
            (OType::XSD_INTEGER, int_key(25)),
            (OType::XSD_LONG, int_key(25)),
            (OType::XSD_DOUBLE, f64_key(25.0)),
        ];
        assert_eq!(
            slices_for(Some(&observed), FlakeValue::Long(25), true),
            Some(expected.clone())
        );
        assert_eq!(
            slices_for(Some(&observed), FlakeValue::Double(25.0), true),
            Some(expected)
        );
        assert_eq!(
            slices_for(Some(&observed), FlakeValue::Double(2.5), true),
            Some(vec![(OType::XSD_DOUBLE, f64_key(2.5))]),
            "a fractional double has no integer representation"
        );
    }

    #[test]
    fn single_numeric_datatype_is_one_slice() {
        assert_eq!(
            slices_for(Some(&[ValueTypeTag::INT]), FlakeValue::Long(42), true),
            Some(vec![(OType::XSD_INT, int_key(42))])
        );
    }

    #[test]
    fn integer_has_a_float_slice_only_when_f64_holds_it_exactly() {
        let observed = [ValueTypeTag::LONG, ValueTypeTag::DOUBLE];
        let n = (1i64 << 53) + 1;
        assert_eq!(
            slices_for(Some(&observed), FlakeValue::Long(n), true),
            Some(vec![(OType::XSD_LONG, int_key(n))])
        );
        let n = 1i64 << 60;
        assert_eq!(
            slices_for(Some(&observed), FlakeValue::Long(n), true),
            Some(vec![
                (OType::XSD_LONG, int_key(n)),
                (OType::XSD_DOUBLE, f64_key(n as f64)),
            ])
        );
        assert_eq!(
            slices_for(Some(&observed), FlakeValue::Long(i64::MAX), true),
            Some(vec![(OType::XSD_LONG, int_key(i64::MAX))]),
            "i64::MAX rounds up to 2^63"
        );
    }

    #[test]
    fn no_numeric_datatype_is_no_slices() {
        let observed = [ValueTypeTag::STRING, ValueTypeTag::DATE];
        assert_eq!(
            slices_for(Some(&observed), FlakeValue::Long(25), true),
            Some(vec![])
        );
    }

    #[test]
    fn numbig_datatypes_seek_arena_handles_or_the_whole_numbig_type() {
        for typing in [NumBigTyping::ByValue, NumBigTyping::Declared] {
            let decimal = typing.o_type_for(OType::XSD_DECIMAL).unwrap();
            for tag in [ValueTypeTag::DECIMAL, ValueTypeTag::UNKNOWN] {
                let observed = [ValueTypeTag::INTEGER, tag];
                assert_eq!(
                    typed_slices_for(typing, Some(&observed), FlakeValue::Long(25), true),
                    Some(vec![(OType::XSD_INTEGER, int_key(25))]),
                    "{typing:?} {tag:?}: no arena holds the value"
                );
                // An arena integer lies outside `i64`, so 25 can equal only an
                // arena decimal.
                assert_eq!(
                    typed_slices_for(typing, Some(&observed), FlakeValue::Long(25), false),
                    Some(vec![(OType::XSD_INTEGER, int_key(25)), (decimal, None)]),
                    "{typing:?} {tag:?}: arena handles only prove a current read"
                );
            }
            // An integral double beyond i64 is looked up as a decimal (and,
            // where an integer o_type is sought, as an integer).
            assert_eq!(
                typed_slices_for(
                    typing,
                    Some(&[ValueTypeTag::DECIMAL]),
                    FlakeValue::Double(1e19),
                    true
                ),
                Some(vec![]),
                "{typing:?}: no arena holds the value"
            );
            assert_eq!(
                typed_slices_for(
                    typing,
                    Some(&[ValueTypeTag::DECIMAL]),
                    FlakeValue::Double(1e19),
                    false
                ),
                Some(vec![(decimal, None)]),
                "{typing:?}"
            );
            for value in [f64::NAN, f64::INFINITY] {
                assert_eq!(
                    typed_slices_for(
                        typing,
                        Some(&[ValueTypeTag::DOUBLE]),
                        FlakeValue::Double(value),
                        true
                    ),
                    None
                );
            }
        }
    }

    /// An integer beyond `i64` counts under its declared integer tag, so that
    /// tag must reach its NumBig o_type: an `xsd:unsignedLong` above
    /// `i64::MAX` is found under `UNSIGNED_LONG`, not only under `UNKNOWN`
    /// (#1321). By value, every arena value shares one o_type.
    #[test]
    fn an_integer_tag_seeks_its_num_big_o_type_for_a_big_integer() {
        let max_u64 = big_int("18446744073709551615");
        assert_eq!(
            slices_for(Some(&[ValueTypeTag::UNSIGNED_LONG]), max_u64.clone(), false),
            Some(vec![(OType::NUM_BIG_UNSIGNED_LONG, None)])
        );
        assert_eq!(
            slices_for(
                Some(&[ValueTypeTag::INTEGER, ValueTypeTag::UNSIGNED_LONG]),
                max_u64.clone(),
                false
            ),
            Some(vec![
                (OType::NUM_BIG_INTEGER, None),
                (OType::NUM_BIG_UNSIGNED_LONG, None),
            ])
        );
        // A type whose values all fit `i64` holds no arena value.
        assert_eq!(
            slices_for(Some(&[ValueTypeTag::LONG]), max_u64.clone(), false),
            Some(vec![])
        );
        assert_eq!(
            typed_slices_for(
                NumBigTyping::ByValue,
                Some(&[ValueTypeTag::INTEGER]),
                max_u64,
                false
            ),
            Some(vec![(OType::NUM_BIG_OVERFLOW, None)])
        );
    }

    #[test]
    fn unknown_datatypes_seek_every_numeric_datatype() {
        for typing in [NumBigTyping::ByValue, NumBigTyping::Declared] {
            let decimal = typing.o_type_for(OType::XSD_DECIMAL).unwrap();
            let slices = typed_slices_for(typing, None, FlakeValue::Long(25), false).unwrap();
            assert_eq!(slices.len(), NUMERIC_TAGS.len() + 1, "{typing:?}");
            assert!(slices.contains(&(OType::XSD_UNSIGNED_BYTE, int_key(25))));
            assert!(slices.contains(&(OType::XSD_FLOAT, f64_key(25.0))));
            assert_eq!(slices.last(), Some(&(decimal, None)), "{typing:?}");
            assert!(slices.windows(2).all(|w| w[0] < w[1]), "in o_type order");

            assert_eq!(
                typed_slices_for(typing, None, FlakeValue::Double(2.5), false),
                Some(vec![
                    (OType::XSD_DOUBLE, f64_key(2.5)),
                    (OType::XSD_FLOAT, f64_key(2.5)),
                    (decimal, None),
                ])
            );
        }
        // Every NumBig o_type can hold an integer beyond `i64`'s value.
        let slices = slices_for(None, big_int("-18446744073709551616"), false).unwrap();
        for ot in OType::NUM_BIG_TYPED {
            assert!(slices.contains(&(ot, None)), "{ot:?}");
        }
    }

    #[test]
    fn decimal_seek_inference_requires_a_single_observed_type() {
        let value = FlakeValue::Decimal(Box::new("230.00".parse().unwrap()));
        for observed in [
            vec![ValueTypeTag::DECIMAL],
            vec![ValueTypeTag::DECIMAL, ValueTypeTag::INTEGER],
            vec![ValueTypeTag::DECIMAL, ValueTypeTag::DOUBLE],
            vec![ValueTypeTag::DECIMAL, ValueTypeTag::UNKNOWN],
            vec![],
        ] {
            let singleton = observed == [ValueTypeTag::DECIMAL];
            // Counts alone can look uniform after no-op retractions.
            let stats = stats_with(vec![(ValueTypeTag::DECIMAL, 10)], observed);
            assert_eq!(
                infer_exact_datatype_sid_from_stats(
                    Some(&stats),
                    0,
                    RuntimePredicateId::from_u32(7),
                    &value
                ),
                singleton.then(|| Sid::new(namespaces::XSD, xsd_names::DECIMAL)),
            );
        }
    }

    #[test]
    fn bound_predicate_retains_a_leading_index_bound() {
        for object in [
            Term::Value(FlakeValue::Decimal(Box::new("230.00".parse().unwrap()))),
            Term::Value(FlakeValue::Long(230)),
            Term::Value(FlakeValue::String("value".into())),
            Term::Sid(Sid::new(100, "target")),
        ] {
            let pattern =
                TriplePattern::new(Ref::Var(VarId(0)), Ref::Sid(Sid::new(100, "p")), object);
            assert_eq!(
                BinaryScanOperator::new(pattern.clone(), None, vec![]).index,
                IndexType::Post
            );
            let explicit = BinaryScanOperator::new_with_emit_and_index(
                pattern.clone(),
                None,
                vec![],
                EmitMask::ALL,
                Some(IndexType::Opst),
            );
            assert_eq!(explicit.index, IndexType::Opst);
            let mut subject_bound = pattern;
            subject_bound.s = Ref::Sid(Sid::new(100, "s"));
            assert_eq!(
                BinaryScanOperator::new(subject_bound, None, vec![]).index,
                IndexType::Spot
            );
        }
        let variable_predicate = TriplePattern::new(
            Ref::Var(VarId(0)),
            Ref::Var(VarId(1)),
            Term::Sid(Sid::new(100, "target")),
        );
        assert_eq!(
            BinaryScanOperator::new(variable_predicate, None, vec![]).index,
            IndexType::Opst
        );
    }

    /// #1738's mechanism, pinned at the consumer: a spurious retraction can
    /// zero a tag out of the count breakdown while its data still exists, so
    /// slices come from the observed set, never the counts.
    #[test]
    fn observed_set_not_counts_decides_the_slices() {
        let stats = stats_with(
            vec![(ValueTypeTag::LONG, 5)],
            vec![ValueTypeTag::INT, ValueTypeTag::LONG],
        );
        assert_eq!(
            slices_for(
                observed_datatypes(Some(&stats), 0, 7),
                FlakeValue::Long(42),
                true
            ),
            Some(vec![
                (OType::XSD_LONG, int_key(42)),
                (OType::XSD_INT, int_key(42)),
            ])
        );
    }

    /// An empty observed set means "unknown" (a read below the historical
    /// accumulation boundary, or a producer that could not fill it) and must
    /// fail closed to every numeric datatype, even when the counts look
    /// conclusive.
    #[test]
    fn empty_observed_set_seeks_every_numeric_datatype() {
        let stats = stats_with(vec![(ValueTypeTag::INT, 10)], vec![]);
        assert_eq!(observed_datatypes(Some(&stats), 0, 7), None);
        assert_eq!(
            slices_for(None, FlakeValue::Long(42), true).map(|slices| slices.len()),
            Some(NUMERIC_TAGS.len())
        );
    }

    /// Every upper-bound builder in the tree must pin `t` to `i64::MAX` and
    /// `op` to `true`.
    ///
    /// That pin is what makes the `FlakeMeta::max()` narrowing unreachable
    /// (see its doc in `fluree-db-core/src/flake.rs`): `{lang: Some(_),
    /// i: Some(i32::MAX)}` sorts strictly above `FlakeMeta::max()`, so an
    /// inclusive upper bound would exclude it — except that all four index
    /// comparators compare `t` and `op` *before* the metadata tiebreak, and
    /// no real flake carries `t == i64::MAX`. The guard therefore lives in
    /// the builders, and this test quantifies over all seven of them: the four
    /// `Flake::max_*` in `fluree-db-core` (`max_psot` delegates to
    /// `max_spot`, asserted anyway so de-aliasing it can't drop the pin),
    /// plus `predicate_walk_bounds` in `fast_path_common` and
    /// `overlay_walk_bounds` / `bounded_overlay_walk` here.
    ///
    /// A new bound builder belongs in this list; one that deliberately does
    /// not pin `t` must instead show why reaching the narrowing is safe.
    #[test]
    fn every_bound_builder_pins_the_sentinel_guard() {
        let s = Sid::new(3, "s");
        let p = Sid::new(5, "p");

        let assert_pinned = |name: &str, upper: &Flake| {
            assert_eq!(
                upper.t,
                i64::MAX,
                "{name} must pin t to i64::MAX — it is the guard that keeps \
                 FlakeMeta::max()'s narrowing unreachable"
            );
            assert!(upper.op, "{name} must pin op to true");
        };

        // The four core builders (plus the max_spot alias).
        assert_pinned("Flake::max_spot", &Flake::max_spot());
        assert_pinned("Flake::max_psot", &Flake::max_psot());
        assert_pinned("Flake::max_for_subject", &Flake::max_for_subject(s.clone()));
        assert_pinned(
            "Flake::max_for_subject_predicate",
            &Flake::max_for_subject_predicate(s.clone(), p.clone()),
        );
        assert_pinned(
            "Flake::max_for_predicate",
            &Flake::max_for_predicate(p.clone()),
        );

        // The two query-side builders.
        let (_, rhs) = crate::fast_path_common::predicate_walk_bounds(&p);
        assert_pinned("predicate_walk_bounds", &rhs);

        // `overlay_walk_bounds` needs an operator instance; a bound-s/bound-p
        // pattern routes to Spot, whose leading component is pinned, so the
        // builder returns bounds. Exercise both `o_bounds` arms — the
        // unbound-object full range and the bound-object pin — since each
        // constructs its own `rhs`.
        let pattern = TriplePattern::new(
            Ref::Sid(s.clone()),
            Ref::Sid(p.clone()),
            Term::Var(VarId(0)),
        );
        let mut operator = BinaryScanOperator::new(pattern, None, vec![]);
        let (_, rhs) = operator
            .overlay_walk_bounds(&Some(s.clone()), &Some(p.clone()))
            .expect("Spot with a bound subject must produce walk bounds");
        assert_pinned("overlay_walk_bounds (unbound object)", &rhs);

        operator.bound_o = Some(FlakeValue::Long(42));
        let (_, rhs) = operator
            .overlay_walk_bounds(&Some(s.clone()), &Some(p.clone()))
            .expect("bound-object arm must still produce walk bounds");
        assert_pinned("overlay_walk_bounds (bound object)", &rhs);

        // `bounded_overlay_walk` is the translation-side bracket builder;
        // both its arms (subject/SPOT and predicate/PSOT) construct `rhs`
        // through the same closure, but assert each so de-fusing them can't
        // drop the pin from one.
        let walk = BinaryScanOperator::bounded_overlay_walk(&Some(s.clone()), &None, None)
            .expect("bound subject must produce a bracketed walk");
        assert_pinned("bounded_overlay_walk (subject bracket)", &walk.rhs);
        let object = FlakeValue::Ref(Sid::new(7, "target"));
        for bound in [None, Some(&object)] {
            let walk =
                BinaryScanOperator::bounded_overlay_walk(&Some(s.clone()), &Some(p.clone()), bound)
                    .expect("bound subject and predicate must produce a bracketed walk");
            assert_pinned(
                "bounded_overlay_walk (subject+predicate bracket)",
                &walk.rhs,
            );
        }
        let walk = BinaryScanOperator::bounded_overlay_walk(&None, &Some(p.clone()), None)
            .expect("bound predicate must produce a bracketed walk");
        assert_pinned("bounded_overlay_walk (predicate bracket)", &walk.rhs);

        let object = FlakeValue::Ref(Sid::new(7, "target"));
        for predicate in [None, Some(&p)] {
            let walk = BinaryScanOperator::bounded_object_walk(Some(&object), predicate)
                .expect("reference must produce a bracketed walk");
            assert_pinned("bounded_object_walk", &walk.rhs);
        }
    }
}
