//! Sort operator for ordering query results
//!
//! The `SortOperator` is a blocking operator that buffers all input rows,
//! sorts them by specified columns, and then emits results in batches.

use crate::binding::{Batch, Binding};
use crate::context::ExecutionContext;
use crate::error::Result;
use crate::operator::{
    compute_trimmed_vars, effective_schema, trim_batch, BoxedOperator, Operator, OperatorState,
};
use crate::var_registry::VarId;
use async_trait::async_trait;
use fluree_db_binary_index::TermView;
use fluree_db_core::clock::Instant;
use fluree_db_core::value_id::ObjKind;
use fluree_db_core::{DatatypeDictId, FlakeValue, Sid};
use rustc_hash::FxHashMap;
use std::cmp::Ordering;
use std::sync::Arc;
use tracing::Instrument;

/// Keep sort diagnostics cheap by only surfacing non-trivial blocking sorts at
/// debug level during perf captures.
const SORT_DEBUG_MIN_ROWS: u64 = 1_000;
const SORT_DEBUG_MIN_MS: u64 = 25;

/// Materialize an encoded binding to its decoded form for sort comparison.
///
/// This ensures ORDER BY uses correct term ordering (namespace/name for IRIs,
/// value semantics for literals) rather than raw ID ordering.
///
/// A plain `xsd:string` whose id is below `ordered_string_ids` stays encoded:
/// those ids are in the order of their strings, so two of them compare by id.
/// A string written since has an id past them and is decoded; where the two
/// meet, [`compare_sort_keys`] reads the kept one.
fn materialize_encoded_for_sort(
    b: &Binding,
    gv: &TermView,
    ordered_string_ids: u64,
) -> Option<Binding> {
    if is_kept_plain_string(b)
        && matches!(b, Binding::EncodedLit { o_key, .. } if *o_key < ordered_string_ids)
    {
        return None;
    }
    if !b.is_encoded() {
        return None;
    }
    crate::object_binding::decode_binding(b, gv).ok()
}

/// Materialize encoded bindings in sort key columns before sorting.
///
/// This is the safe boundary for materialization: we modify bindings BEFORE
/// they are used in any hash-based operations or sorting comparisons.
fn materialize_sort_keys_in_rows(
    rows: &mut [Vec<Binding>],
    sort_col_indices: &[usize],
    gv: &TermView,
    ordered_string_ids: u64,
) {
    for row in rows.iter_mut() {
        for &col_idx in sort_col_indices {
            if let Some(existing) = row.get(col_idx) {
                if let Some(materialized) =
                    materialize_encoded_for_sort(existing, gv, ordered_string_ids)
                {
                    row[col_idx] = materialized;
                }
            }
        }
    }
}

#[inline]
fn materialize_sort_keys_in_row(
    row: &mut Vec<Binding>,
    sort_col_indices: &[usize],
    gv: &TermView,
    ordered_string_ids: u64,
) {
    materialize_sort_keys_in_rows(
        std::slice::from_mut(row),
        sort_col_indices,
        gv,
        ordered_string_ids,
    );
}

/// Sort direction for ORDER BY clauses
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SortDirection {
    #[default]
    Ascending,
    Descending,
}

/// Sort specification for a single column
#[derive(Debug, Clone)]
pub struct SortSpec {
    /// Variable to sort by
    pub var: VarId,
    /// Sort direction
    pub direction: SortDirection,
}

impl SortSpec {
    /// Create an ascending sort specification
    pub fn asc(var: VarId) -> Self {
        Self {
            var,
            direction: SortDirection::Ascending,
        }
    }

    /// `true` for an ascending key.
    pub fn ascending(&self) -> bool {
        matches!(self.direction, SortDirection::Ascending)
    }

    /// Create a descending sort specification
    pub fn desc(var: VarId) -> Self {
        Self {
            var,
            direction: SortDirection::Descending,
        }
    }
}

/// Compare two bindings for sorting
///
/// Ordering rules:
/// 1. Type class ordering: Unbound < Poisoned < Sid < IriMatch < Iri < Lit < Grouped
/// 2. Within Sid: compare by (namespace_code, name)
/// 3. Within IriMatch: compare by canonical IRI string (for cross-ledger consistency)
/// 4. Within Iri: compare by string value (raw IRIs from graph sources)
/// 5. Within Lit: compare values with type-aware logic
///    - Numeric promotion: Long and Double are comparable
///    - NaN is sorted last within doubles
///    - Cross-type: use type ordering
/// 6. Grouped sorts last (shouldn't appear in normal sort contexts)
pub fn compare_bindings(a: &Binding, b: &Binding) -> Ordering {
    // Type class ordering: Unbound < Poisoned < IRI types < Lit types < Grouped
    // IRI types: Sid, IriMatch, Iri, EncodedSid, EncodedPid (all in same class)
    // Lit types: Lit, EncodedLit (same class)

    match (a, b) {
        // Unbound sorts first
        (Binding::Unbound, Binding::Unbound) => Ordering::Equal,
        (Binding::Unbound, _) => Ordering::Less,
        (_, Binding::Unbound) => Ordering::Greater,

        // Poisoned sorts after Unbound but before bound values
        (Binding::Poisoned, Binding::Poisoned) => Ordering::Equal,
        (Binding::Poisoned, _) => Ordering::Less,
        (_, Binding::Poisoned) => Ordering::Greater,

        // Grouped sorts last. Unreachable: a sort key never reads a per-group
        // list (the plan-time `Grouping::first_ungrouped_read` check); this
        // comparator cannot fail, so it keeps a total order.
        (Binding::Grouped(_), Binding::Grouped(_)) => {
            debug_assert!(
                false,
                "Grouped bindings should not appear in sort comparisons"
            );
            Ordering::Equal
        }
        (_, Binding::Grouped(_)) => Ordering::Less,
        (Binding::Grouped(_), _) => Ordering::Greater,

        // Path sorts last, by node sequence then per-hop edges. Comparing edges
        // after nodes keeps the order consistent with PartialEq/Hash (which key
        // on nodes + edges), so equal paths compare Equal. (Rarely sorted
        // directly; defensive total order.)
        (
            Binding::Path {
                nodes: xn,
                edges: xe,
            },
            Binding::Path {
                nodes: yn,
                edges: ye,
            },
        ) => xn.cmp(yn).then_with(|| xe.cmp(ye)),
        (_, Binding::Path { .. }) => Ordering::Less,
        (Binding::Path { .. }, _) => Ordering::Greater,

        // Relationship: defensive total order consistent with PartialEq's
        // reifier-or-(start,predicate,end) identity. When both are reified,
        // compare reifier alone (the identity PartialEq uses) so equal
        // relationships compare Equal; otherwise fall back to the full tuple,
        // which keeps reified vs plain distinct and ordered.
        (Binding::Rel(a), Binding::Rel(b)) => match (&a.reifier, &b.reifier) {
            (Some(x), Some(y)) => x.cmp(y),
            _ => (&a.reifier, &a.start, &a.predicate, &a.end).cmp(&(
                &b.reifier,
                &b.start,
                &b.predicate,
                &b.end,
            )),
        },
        (_, Binding::Rel(_)) => Ordering::Less,
        (Binding::Rel(_), _) => Ordering::Greater,

        // List sorts last, element-wise (cypher rejects ORDER BY <list>, so
        // this is only a defensive total order).
        (Binding::List(x), Binding::List(y)) => x
            .iter()
            .map(Some)
            .chain(std::iter::repeat(None))
            .zip(y.iter().map(Some).chain(std::iter::repeat(None)))
            .take(x.len().max(y.len()))
            .map(|(a, b)| match (a, b) {
                (Some(a), Some(b)) => compare_bindings(a, b),
                (Some(_), None) => Ordering::Greater,
                (None, Some(_)) => Ordering::Less,
                (None, None) => Ordering::Equal,
            })
            .find(|o| *o != Ordering::Equal)
            .unwrap_or(Ordering::Equal),
        (_, Binding::List(_)) => Ordering::Less,
        (Binding::List(_), _) => Ordering::Greater,

        // Map sorts after List, key-then-value. Entries are compared in key
        // order (not insertion order) so the order is consistent with the
        // key-order-insensitive PartialEq/Hash — equal maps compare Equal.
        // (Cypher rejects ORDER BY <map>, so this is only a defensive total
        // order.)
        (Binding::Map(x), Binding::Map(y)) => {
            let mut xs: Vec<&(Arc<str>, Binding)> = x.iter().collect();
            let mut ys: Vec<&(Arc<str>, Binding)> = y.iter().collect();
            xs.sort_by(|a, b| a.0.cmp(&b.0));
            ys.sort_by(|a, b| a.0.cmp(&b.0));
            xs.iter()
                .map(Some)
                .chain(std::iter::repeat(None))
                .zip(ys.iter().map(Some).chain(std::iter::repeat(None)))
                .take(xs.len().max(ys.len()))
                .map(|(a, b)| match (a, b) {
                    (Some((ka, va)), Some((kb, vb))) => {
                        ka.cmp(kb).then_with(|| compare_bindings(va, vb))
                    }
                    (Some(_), None) => Ordering::Greater,
                    (None, Some(_)) => Ordering::Less,
                    (None, None) => Ordering::Equal,
                })
                .find(|o| *o != Ordering::Equal)
                .unwrap_or(Ordering::Equal)
        }
        (_, Binding::Map(_)) => Ordering::Less,
        (Binding::Map(_), _) => Ordering::Greater,

        // IRI types vs Lit types: IRI sorts before Lit
        (
            Binding::Sid { .. }
            | Binding::IriMatch { .. }
            | Binding::Iri(_)
            | Binding::EncodedSid { .. }
            | Binding::EncodedPid { .. },
            Binding::Lit { .. } | Binding::EncodedLit { .. },
        ) => Ordering::Less,
        (
            Binding::Lit { .. } | Binding::EncodedLit { .. },
            Binding::Sid { .. }
            | Binding::IriMatch { .. }
            | Binding::Iri(_)
            | Binding::EncodedSid { .. }
            | Binding::EncodedPid { .. },
        ) => Ordering::Greater,

        // Within IRI types: compare by concrete value or ID
        (Binding::Sid { sid: a, .. }, Binding::Sid { sid: b, .. }) => compare_sids(a, b),
        (Binding::IriMatch { iri: a, .. }, Binding::IriMatch { iri: b, .. }) => a.cmp(b),
        (Binding::Iri(a), Binding::Iri(b)) => a.cmp(b),
        (Binding::EncodedSid { s_id: a, .. }, Binding::EncodedSid { s_id: b, .. }) => a.cmp(b),
        (Binding::EncodedPid { p_id: a }, Binding::EncodedPid { p_id: b }) => a.cmp(b),
        // Cross-IRI type comparisons: Sid < IriMatch/Iri < EncodedSid/EncodedPid
        // (Prefer materialized over encoded for consistent ordering)
        (Binding::Sid { .. }, Binding::IriMatch { .. } | Binding::Iri(_)) => Ordering::Less,
        (Binding::IriMatch { .. } | Binding::Iri(_), Binding::Sid { .. }) => Ordering::Greater,
        (Binding::IriMatch { iri: a, .. }, Binding::Iri(b)) => a.as_ref().cmp(b.as_ref()),
        (Binding::Iri(a), Binding::IriMatch { iri: b, .. }) => a.as_ref().cmp(b.as_ref()),
        // Encoded IRI types sort after decoded types when mixed
        (
            Binding::Sid { .. } | Binding::IriMatch { .. } | Binding::Iri(_),
            Binding::EncodedSid { .. } | Binding::EncodedPid { .. },
        ) => Ordering::Less,
        (
            Binding::EncodedSid { .. } | Binding::EncodedPid { .. },
            Binding::Sid { .. } | Binding::IriMatch { .. } | Binding::Iri(_),
        ) => Ordering::Greater,
        // EncodedSid vs EncodedPid: compare by ID (they're in same class)
        (Binding::EncodedSid { s_id, .. }, Binding::EncodedPid { p_id }) => {
            s_id.cmp(&(*p_id as u64))
        }
        (Binding::EncodedPid { p_id }, Binding::EncodedSid { s_id, .. }) => {
            (*p_id as u64).cmp(s_id)
        }

        // Within Lit types: compare by value
        (Binding::Lit { val: v1, .. }, Binding::Lit { val: v2, .. }) => {
            compare_flake_values(v1, v2)
        }
        (
            Binding::EncodedLit {
                o_kind: k1,
                o_key: ok1,
                p_id: p1,
                dt_id: dt1,
                lang_id: l1,
                arena_g_id: g1,
                ..
            },
            Binding::EncodedLit {
                o_kind: k2,
                o_key: ok2,
                p_id: p2,
                dt_id: dt2,
                lang_id: l2,
                arena_g_id: g2,
                ..
            },
        ) => {
            // IMPORTANT:
            // - `i_val` is list-index metadata and must not affect value ordering.
            // - An arena handle (NUM_BIG, VECTOR) is numbered per (graph,
            //   predicate), so both break its ties; for other kinds they must
            //   not affect ordering semantics.
            let base = k1
                .cmp(k2)
                .then(ok1.cmp(ok2))
                .then(dt1.cmp(dt2))
                .then(l1.cmp(l2));

            if base != Ordering::Equal {
                base
            } else if crate::binding::is_arena_kind(*k1) {
                p1.cmp(p2).then(g1.cmp(g2))
            } else {
                Ordering::Equal
            }
        }
        // A plain string the sort keeps encoded (its id orders it) against
        // a decoded literal of another type: their types decide, as they would
        // decoded. A triple term or JSON sorts after it, a number before.
        (Binding::Lit { val, .. }, kept)
            if is_kept_plain_string(kept) && !matches!(val, FlakeValue::String(_)) =>
        {
            compare_flake_values(val, &FlakeValue::String(String::new()))
        }
        (kept, Binding::Lit { val, .. })
            if is_kept_plain_string(kept) && !matches!(val, FlakeValue::String(_)) =>
        {
            compare_flake_values(&FlakeValue::String(String::new()), val)
        }
        // Cross-Lit type: Lit sorts before EncodedLit when mixed
        (Binding::Lit { .. }, Binding::EncodedLit { .. }) => Ordering::Less,
        (Binding::EncodedLit { .. }, Binding::Lit { .. }) => Ordering::Greater,
    }
}

/// The literal [`materialize_encoded_for_sort`] leaves encoded when its id is
/// among those in the order of their strings: a plain `xsd:string`.
fn is_kept_plain_string(b: &Binding) -> bool {
    matches!(
        b,
        Binding::EncodedLit { o_kind, dt_id, lang_id, .. }
            if *o_kind == ObjKind::LEX_ID.as_u8()
                && *dt_id == DatatypeDictId::STRING.as_u16()
                && *lang_id == 0
    )
}

/// Where a decoded string falls among the strings a sort left encoded: after
/// every id up to `after`, before every id from `before`. Their ids are in
/// the order of their text, so each one read narrows the ids still to read.
#[derive(Clone, Copy, Default)]
struct Between {
    after: Option<u64>,
    before: Option<u64>,
}

/// What a sort has read to order decoded strings against the plain strings
/// it left encoded.
#[derive(Default)]
struct KeptTexts {
    /// A kept string's text by id, read once.
    texts: FxHashMap<u64, Option<Arc<str>>>,
    between: FxHashMap<Box<str>, Between>,
}

/// Orders a decoded string against a kept one, reading the kept one's text
/// through `read` when the ids already read do not place it.
struct KeptStrings<'a> {
    read: &'a mut dyn FnMut(&Binding) -> Option<Arc<str>>,
    known: &'a mut KeptTexts,
}

impl KeptStrings<'_> {
    /// `text` against `kept`, or `None` when `kept` cannot be read.
    fn order(&mut self, text: &str, kept: &Binding) -> Option<Ordering> {
        let Binding::EncodedLit { o_key: id, .. } = kept else {
            return None;
        };
        if let Some(between) = self.known.between.get(text) {
            if between.after.is_some_and(|after| *id <= after) {
                return Some(Ordering::Greater);
            }
            if between.before.is_some_and(|before| *id >= before) {
                return Some(Ordering::Less);
            }
        }
        let read = &mut self.read;
        let kept_text = self
            .known
            .texts
            .entry(*id)
            .or_insert_with(|| read(kept))
            .clone()?;
        let ordering = text.cmp(&kept_text);
        let between = self.known.between.entry(Box::from(text)).or_default();
        match ordering {
            Ordering::Greater => between.after = between.after.max(Some(*id)),
            Ordering::Less => {
                between.before = Some(between.before.map_or(*id, |before| before.min(*id)));
            }
            Ordering::Equal => {}
        }
        Some(ordering)
    }
}

/// Reads a kept string's text through `gv`.
fn read_kept_string(kept: &Binding, gv: Option<&TermView>) -> Option<Arc<str>> {
    match crate::object_binding::decode_binding(kept, gv?).ok()? {
        Binding::Lit {
            val: FlakeValue::String(s),
            ..
        } => Some(Arc::from(s)),
        _ => None,
    }
}

/// [`compare_bindings`] for a sort's keys. Ids order the kept strings among
/// themselves only, so a kept string that meets a decoded one is read.
fn compare_sort_keys(a: &Binding, b: &Binding, kept: &mut KeptStrings<'_>) -> Ordering {
    match (a, b) {
        (
            Binding::Lit {
                val: FlakeValue::String(s),
                ..
            },
            k,
        ) if is_kept_plain_string(k) => kept.order(s, k).unwrap_or(Ordering::Less),
        (
            k,
            Binding::Lit {
                val: FlakeValue::String(s),
                ..
            },
        ) if is_kept_plain_string(k) => kept
            .order(s, k)
            .map_or(Ordering::Greater, Ordering::reverse),
        _ => compare_bindings(a, b),
    }
}

/// Compare two rows by the sort's keys.
fn compare_rows(
    a: &[Binding],
    b: &[Binding],
    sort_col_indices: &[usize],
    sort_specs: &[SortSpec],
    kept: &mut KeptStrings<'_>,
) -> Ordering {
    for (i, &col_idx) in sort_col_indices.iter().enumerate() {
        let ordering = compare_sort_keys(&a[col_idx], &b[col_idx], kept);
        if ordering != Ordering::Equal {
            return match sort_specs[i].direction {
                SortDirection::Ascending => ordering,
                SortDirection::Descending => ordering.reverse(),
            };
        }
    }
    Ordering::Equal
}

/// The first `k` rows, in sort order, of the rows pushed. Holds up to `2k`
/// and cuts back to `k` when full; a row not before the last cut's `k`th is
/// turned away on that one comparison.
///
/// Rows whose keys tie keep the order they were pushed in, as a full sort
/// does, so which of them are kept does not turn on the rows pushed beside
/// them.
struct TopRows {
    k: usize,
    /// Each row with its place among the rows pushed.
    rows: Vec<(u64, Vec<Binding>)>,
    pushed: u64,
    /// `rows[k - 1]` is the `k`th row of a cut.
    cut: bool,
}

impl TopRows {
    fn new(k: usize) -> Self {
        Self {
            k,
            rows: Vec::with_capacity(fluree_db_core::topk::initial_capacity(k)),
            pushed: 0,
            cut: false,
        }
    }

    fn push(
        &mut self,
        row: Vec<Binding>,
        cmp: &mut impl FnMut(&[Binding], &[Binding]) -> Ordering,
    ) {
        // A row that ties the `k`th came after it, so it is not before it.
        if self.k == 0 || (self.cut && cmp(&row, &self.rows[self.k - 1].1) != Ordering::Less) {
            return;
        }
        self.rows.push((self.pushed, row));
        self.pushed += 1;
        if self.rows.len() >= self.k.saturating_mul(2) {
            self.cut_back(cmp);
        }
    }

    fn cut_back(&mut self, cmp: &mut impl FnMut(&[Binding], &[Binding]) -> Ordering) {
        self.rows
            .select_nth_unstable_by(self.k - 1, |a, b| cmp(&a.1, &b.1).then(a.0.cmp(&b.0)));
        self.rows.truncate(self.k);
        self.cut = true;
    }

    fn finish(
        mut self,
        cmp: &mut impl FnMut(&[Binding], &[Binding]) -> Ordering,
    ) -> Vec<Vec<Binding>> {
        if self.rows.len() > self.k {
            self.cut_back(cmp);
        }
        self.rows
            .sort_unstable_by(|a, b| cmp(&a.1, &b.1).then(a.0.cmp(&b.0)));
        self.rows.into_iter().map(|(_, row)| row).collect()
    }
}

/// Compare two Sids for sorting
fn compare_sids(a: &Sid, b: &Sid) -> Ordering {
    match a.namespace_code.cmp(&b.namespace_code) {
        Ordering::Equal => a.name.cmp(&b.name),
        ord => ord,
    }
}

/// Compare two FlakeValues for sorting
///
/// Delegates to `FlakeValue::cmp` which implements total ordering with:
/// - Numeric class comparison (Long, Double, BigInt, Decimal compared by value)
/// - Temporal class comparison (DateTime, Date, Time compared by instant)
/// - Cross-type ordering by type discriminant
///
/// This ensures sort ordering is consistent with core's canonical ordering.
#[inline]
pub fn compare_flake_values(a: &FlakeValue, b: &FlakeValue) -> Ordering {
    a.cmp(b)
}

/// Sort operator - orders rows by specified columns
///
/// This is a **blocking operator** that must buffer all input before
/// producing any output. Memory usage is proportional to total row count.
///
/// Buffers all input rows, sorts them by the given `SortSpec` columns, then emits in sorted order.
pub struct SortOperator {
    /// Child operator
    child: BoxedOperator,
    /// Sort specifications
    sort_specs: Vec<SortSpec>,
    /// Output schema (same as child)
    in_schema: Arc<[VarId]>,
    /// Operator state
    state: OperatorState,
    /// Buffered rows (collected during first next_batch call)
    buffer: Option<Vec<Vec<Binding>>>,
    /// Optional top-k optimization: keep only the first k rows after ordering.
    ///
    /// This reduces sort cost from O(n log n) to ~O(n + k log k), but still
    /// requires draining the full child stream (ORDER BY is blocking).
    topk: Option<usize>,
    /// String ids below this are in the order of their strings (see
    /// `BinaryIndexStore::ordered_string_ids`).
    ordered_string_ids: u64,
    /// Current emit position in sorted buffer
    emit_idx: usize,
    /// Column indices for sort keys (resolved from schema)
    sort_col_indices: Vec<usize>,
    /// Variables required by downstream operators; if set, emitted output is trimmed.
    out_schema: Option<Arc<[VarId]>>,
}

impl SortOperator {
    /// Create a new sort operator
    ///
    /// # Arguments
    ///
    /// * `child` - The child operator to sort
    /// * `sort_specs` - Sort specifications (columns and directions)
    ///
    /// # Note
    ///
    /// Sort variables must exist in the child's schema. Variables not found
    /// in the schema will be ignored during sorting.
    pub fn new(child: BoxedOperator, sort_specs: Vec<SortSpec>) -> Self {
        let schema: Arc<[VarId]> = Arc::from(child.schema().to_vec().into_boxed_slice());

        // Resolve sort column indices from schema
        let sort_col_indices: Vec<usize> = sort_specs
            .iter()
            .filter_map(|spec| schema.iter().position(|&v| v == spec.var))
            .collect();

        Self {
            child,
            sort_specs,
            in_schema: schema,
            state: OperatorState::Created,
            buffer: None,
            emit_idx: 0,
            sort_col_indices,
            out_schema: None,
            topk: None,
            ordered_string_ids: 0,
        }
    }

    /// Create a sort operator with a top-k optimization.
    ///
    /// This is safe only when downstream semantics don't depend on rows beyond k
    /// (e.g., ORDER BY ... LIMIT k without DISTINCT/OFFSET applied after sort).
    pub fn new_topk(child: BoxedOperator, sort_specs: Vec<SortSpec>, k: usize) -> Self {
        let mut op = Self::new(child, sort_specs);
        op.topk = Some(k);
        op
    }

    /// Trim output to only the specified downstream variables.
    pub fn with_out_schema(mut self, downstream_vars: Option<&[VarId]>) -> Self {
        self.out_schema = compute_trimmed_vars(&self.in_schema, downstream_vars);
        self
    }

    /// Get the sort specifications
    pub fn sort_specs(&self) -> &[SortSpec] {
        &self.sort_specs
    }
}

#[async_trait]
impl Operator for SortOperator {
    /// Item 11 (F-AUD-7): DECLINE forwarding — a full sort must consume ALL input
    /// to order it; the scan-side top-k for `ORDER BY … LIMIT` travels a separate
    /// channel (`set_topk`, PR-5/item 8), not the row budget. Explicit (was a
    /// silent trait-default no-op) so the swallow is observable.
    fn set_row_budget(&mut self, budget: usize) {
        tracing::debug!(
            budget,
            "SORT row-budget swallowed (a full sort needs all input; top-k uses set_topk)"
        );
    }

    fn plan_children(&self) -> Vec<crate::plan_node::PlanChild<'_>> {
        vec![crate::plan_node::PlanChild::child(self.child.as_ref())]
    }

    fn children_mut(&mut self) -> Vec<&mut crate::operator::BoxedOperator> {
        vec![&mut self.child]
    }
    fn schema(&self) -> &[VarId] {
        effective_schema(&self.out_schema, &self.in_schema)
    }

    async fn open(&mut self, ctx: &ExecutionContext<'_>) -> Result<()> {
        if !self.state.can_open() {
            if self.state.is_closed() {
                return Err(crate::error::QueryError::OperatorClosed);
            }
            return Err(crate::error::QueryError::OperatorAlreadyOpened);
        }

        self.child.open(ctx).await?;
        self.buffer = None;
        self.emit_idx = 0;
        self.ordered_string_ids = ctx
            .term_view()
            .map_or(0, |gv| u64::from(gv.store().ordered_string_ids()));
        self.state = OperatorState::Open;
        Ok(())
    }

    async fn next_batch(&mut self, ctx: &ExecutionContext<'_>) -> Result<Option<Batch>> {
        if !self.state.can_next() {
            if self.state == OperatorState::Created {
                return Err(crate::error::QueryError::OperatorNotOpened);
            }
            return Ok(None);
        }

        // First call: buffer all input and sort
        if self.buffer.is_none() {
            let span = tracing::debug_span!(
                "sort_blocking",
                sort_keys = self.sort_col_indices.len(),
                schema_cols = self.in_schema.len(),
                topk = self.topk.unwrap_or(0),
                input_batches = tracing::field::Empty,
                input_rows = tracing::field::Empty,
                drain_ms = tracing::field::Empty,
                sort_ms = tracing::field::Empty,
                child_next_ms = tracing::field::Empty,
                build_rows_ms = tracing::field::Empty
            );
            // Use an async block with .instrument() so the span is NOT held
            // across .await via a thread-local guard (which would cause cross-request
            // trace contamination in tokio's multi-threaded runtime).
            let buffer = async {
                let span = tracing::Span::current();
                let use_streaming_topk = self.topk.is_some();
                let mut all_rows: Vec<Vec<Binding>> = Vec::new();
                let mut top: Option<TopRows> = self.topk.map(TopRows::new);
                let mut kept_texts = KeptTexts::default();

                // Drain child operator
                let drain_start = Instant::now();
                let mut input_batches: u64 = 0;
                let mut input_rows: u64 = 0;
                let mut child_next_ms: u64 = 0;
                let mut build_rows_ms: u64 = 0;

                // Build novelty-aware graph view once for the entire drain loop.
                let cached_gv = ctx.term_view();

                loop {
                    ctx.check_cancelled()?;
                    let next_start = Instant::now();
                    let next = self
                        .child
                        .next_batch(ctx)
                        .instrument(tracing::trace_span!("sort_child_next_batch"))
                        .await?;
                    child_next_ms += (next_start.elapsed().as_secs_f64() * 1000.0) as u64;
                    let Some(batch) = next else {
                        break;
                    };
                    ctx.check_cancelled()?;

                    input_batches += 1;
                    let build_span =
                        tracing::trace_span!("sort_build_rows_batch", rows = batch.len());
                    let build_start = Instant::now();
                    let _bg = build_span.enter();
                    let mut read = |kept: &Binding| read_kept_string(kept, cached_gv.as_ref());
                    let mut kept = KeptStrings {
                        read: &mut read,
                        known: &mut kept_texts,
                    };
                    let mut cmp = |a: &[Binding], b: &[Binding]| {
                        compare_rows(a, b, &self.sort_col_indices, &self.sort_specs, &mut kept)
                    };
                    for row_idx in 0..batch.len() {
                        input_rows += 1;
                        let mut row: Vec<Binding> = (0..self.in_schema.len())
                            .map(|col| batch.get_by_col(row_idx, col).clone())
                            .collect();
                        let Some(top) = top.as_mut() else {
                            all_rows.push(row);
                            continue;
                        };
                        if let Some(ref gv) = cached_gv {
                            materialize_sort_keys_in_row(
                                &mut row,
                                &self.sort_col_indices,
                                gv,
                                self.ordered_string_ids,
                            );
                        }
                        top.push(row, &mut cmp);
                    }
                    build_rows_ms += (build_start.elapsed().as_secs_f64() * 1000.0) as u64;
                    ctx.check_cancelled()?;
                }
                let drain_ms = (drain_start.elapsed().as_secs_f64() * 1000.0) as u64;

                // Sort rows
                // Late materialization hook:
                // If the batched-join path produced EncodedLit bindings, we must
                // materialize ONLY the ORDER BY key columns before sorting.
                let sort_execute_span = tracing::debug_span!(
                    "sort_execute",
                    total_rows = top.as_ref().map_or(all_rows.len(), |top| top.rows.len()),
                    sort_columns = self.sort_col_indices.len(),
                    materialize = ctx.term_view().is_some(),
                );
                let _sort_exec_guard = sort_execute_span.enter();
                ctx.check_cancelled()?;
                if top.is_none() {
                    if let Some(ref gv) = cached_gv {
                        materialize_sort_keys_in_rows(
                            &mut all_rows,
                            &self.sort_col_indices,
                            gv,
                            self.ordered_string_ids,
                        );
                    }
                }
                ctx.check_cancelled()?;
                let sort_start = Instant::now();
                let mut read = |kept: &Binding| read_kept_string(kept, cached_gv.as_ref());
                let mut kept = KeptStrings {
                    read: &mut read,
                    known: &mut kept_texts,
                };
                let mut cmp = |a: &[Binding], b: &[Binding]| {
                    compare_rows(a, b, &self.sort_col_indices, &self.sort_specs, &mut kept)
                };
                let out_rows: Vec<Vec<Binding>> = match top {
                    Some(top) => top.finish(&mut cmp),
                    None => {
                        all_rows.sort_by(|a, b| cmp(a, b));
                        all_rows
                    }
                };
                let sort_ms = (sort_start.elapsed().as_secs_f64() * 1000.0) as u64;
                drop(_sort_exec_guard);

                span.record("input_batches", input_batches);
                span.record("input_rows", input_rows);
                span.record("drain_ms", drain_ms);
                span.record("sort_ms", sort_ms);
                span.record("child_next_ms", child_next_ms);
                span.record("build_rows_ms", build_rows_ms);
                let total_ms = (drain_start.elapsed().as_secs_f64() * 1000.0) as u64;
                if input_rows >= SORT_DEBUG_MIN_ROWS || total_ms >= SORT_DEBUG_MIN_MS {
                    tracing::debug!(
                        input_batches,
                        input_rows,
                        output_rows = out_rows.len(),
                        use_streaming_topk,
                        topk = self.topk.unwrap_or(0),
                        total_ms,
                        drain_ms,
                        sort_ms,
                        child_next_ms,
                        build_rows_ms,
                        "sort blocking summary"
                    );
                } else {
                    tracing::trace!(
                        input_batches,
                        input_rows,
                        output_rows = out_rows.len(),
                        use_streaming_topk,
                        topk = self.topk.unwrap_or(0),
                        total_ms,
                        drain_ms,
                        sort_ms,
                        child_next_ms,
                        build_rows_ms,
                        "sort blocking summary"
                    );
                }

                Ok::<_, crate::error::QueryError>(out_rows)
            }
            .instrument(span)
            .await?;

            self.buffer = Some(buffer);
        }

        let rows = self.buffer.as_ref().unwrap();

        if self.emit_idx >= rows.len() {
            self.state = OperatorState::Exhausted;
            return Ok(None);
        }

        // Emit up to batch_size rows
        let batch_size = ctx.batch_size;
        let end_idx = (self.emit_idx + batch_size).min(rows.len());

        let num_cols = self.in_schema.len();
        let mut columns: Vec<Vec<Binding>> = (0..num_cols)
            .map(|_| Vec::with_capacity(end_idx - self.emit_idx))
            .collect();

        for row in &rows[self.emit_idx..end_idx] {
            for (col_idx, val) in row.iter().enumerate() {
                columns[col_idx].push(val.clone());
            }
        }

        self.emit_idx = end_idx;

        let batch = Batch::new(self.in_schema.clone(), columns)?;
        Ok(trim_batch(&self.out_schema, batch))
    }

    fn close(&mut self) {
        self.child.close();
        self.buffer = None; // Release memory
        self.state = OperatorState::Closed;
    }

    fn estimated_rows(&self) -> Option<usize> {
        // Sort doesn't change row count
        self.child.estimated_rows()
    }
}

#[cfg(test)]
mod kept_string_tests {
    use super::*;
    use fluree_db_core::DatatypeConstraint;

    fn kept(id: u64) -> Binding {
        Binding::EncodedLit {
            o_kind: ObjKind::LEX_ID.as_u8(),
            o_key: id,
            p_id: 1,
            dt_id: DatatypeDictId::STRING.as_u16(),
            lang_id: 0,
            i_val: fluree_db_core::list_index::NONE,
            t: 1,
            arena_g_id: fluree_db_core::NO_ARENA_GRAPH,
        }
    }

    fn decoded(text: &str) -> Binding {
        Binding::Lit {
            val: FlakeValue::String(text.to_string()),
            dtc: DatatypeConstraint::Explicit(Sid::new(2, "string")),
            t: None,
            op: None,
            p_id: None,
        }
    }

    /// Kept id `n` names the zero-padded `2n`, so ids are in text order and
    /// an odd number falls between two of them.
    fn text_of(kept: &Binding) -> Option<Arc<str>> {
        let Binding::EncodedLit { o_key, .. } = kept else {
            return None;
        };
        Some(Arc::from(format!("{:06}", o_key * 2)))
    }

    /// The first `k` of `rows` by one key, and how many kept strings were
    /// read to order them.
    fn first_k(rows: Vec<Binding>, k: usize, spec: SortSpec) -> (Vec<Binding>, usize) {
        let mut reads = 0;
        let mut read = |kept: &Binding| {
            reads += 1;
            text_of(kept)
        };
        let mut known = KeptTexts::default();
        let mut strings = KeptStrings {
            read: &mut read,
            known: &mut known,
        };
        let specs = [spec];
        let mut cmp = |a: &[Binding], b: &[Binding]| compare_rows(a, b, &[0], &specs, &mut strings);
        let mut top = TopRows::new(k);
        for row in rows {
            top.push(vec![row], &mut cmp);
        }
        let first = top
            .finish(&mut cmp)
            .into_iter()
            .map(|mut row| row.remove(0))
            .collect();
        (first, reads)
    }

    /// 1,000 kept strings in a scattered order.
    fn scattered_kept() -> Vec<Binding> {
        (0..1_000u64).map(|i| kept(i * 7_919 % 1_000)).collect()
    }

    #[test]
    fn kept_strings_alone_are_ordered_without_a_read() {
        let (first, reads) = first_k(scattered_kept(), 3, SortSpec::asc(VarId(0)));
        assert_eq!(first, [kept(0), kept(1), kept(2)]);
        assert_eq!(reads, 0);
    }

    /// A decoded string is placed among the kept ones by their text, and the
    /// ids read for it place the rest. Where it is the row every later one
    /// is measured against, from either end, few are read.
    #[test]
    fn a_decoded_string_among_the_first_reads_few_kept_strings() {
        for (text, spec) in [
            ("", SortSpec::asc(VarId(0))),
            ("999999", SortSpec::desc(VarId(0))),
        ] {
            let mut rows = scattered_kept();
            rows.insert(100, decoded(text));
            let (first, reads) = first_k(rows, 1, spec);
            assert_eq!(first, [decoded(text)]);
            assert!(reads <= 24, "{reads} kept strings read against {text:?}");
        }

        let mut rows = scattered_kept();
        rows.insert(100, decoded("000003"));
        rows.insert(600, decoded("000901"));
        rows.insert(50, decoded("001995"));
        let (first, _) = first_k(rows.clone(), 3, SortSpec::asc(VarId(0)));
        assert_eq!(first, [kept(0), kept(1), decoded("000003")]);
        let (last, _) = first_k(rows.clone(), 3, SortSpec::desc(VarId(0)));
        assert_eq!(last, [kept(999), kept(998), decoded("001995")]);

        let mut all = rows;
        let mut read = |kept: &Binding| text_of(kept);
        let mut known = KeptTexts::default();
        let mut strings = KeptStrings {
            read: &mut read,
            known: &mut known,
        };
        all.sort_by(|a, b| compare_sort_keys(a, b, &mut strings));
        assert_eq!(all[2], decoded("000003"));
        assert_eq!(all[452], decoded("000901"));
        assert_eq!(all[1_000], decoded("001995"));
        assert_eq!(all[1_002], kept(999));
    }

    /// Descending, the comparison is the same one reversed.
    #[test]
    fn a_decoded_string_orders_against_a_kept_ones_text() {
        let mut read = |kept: &Binding| text_of(kept);
        let mut known = KeptTexts::default();
        let mut strings = KeptStrings {
            read: &mut read,
            known: &mut known,
        };
        for (text, id, want) in [
            ("000003", 1, Ordering::Greater),
            ("000003", 2, Ordering::Less),
            ("000004", 2, Ordering::Equal),
            ("000003", 0, Ordering::Greater),
            ("000003", 900, Ordering::Less),
        ] {
            assert_eq!(
                compare_sort_keys(&decoded(text), &kept(id), &mut strings),
                want,
                "{text} against id {id}"
            );
            assert_eq!(
                compare_sort_keys(&kept(id), &decoded(text), &mut strings),
                want.reverse(),
                "id {id} against {text}"
            );
        }
    }

    /// A plain string the sort leaves encoded against decoded literals of
    /// other types: SPARQL 1.2 orders literals by type
    /// as `FlakeValue` does, a triple term after every other literal.
    #[test]
    fn a_kept_string_orders_by_type_against_decoded_literals() {
        let kept = kept(7);
        let lit = |val: FlakeValue| Binding::Lit {
            val,
            dtc: DatatypeConstraint::Explicit(Sid::new(2, "x")),
            t: None,
            op: None,
            p_id: None,
        };
        let triple = FlakeValue::TripleTerm(Box::new(fluree_db_core::TripleTermValue {
            s: Sid::new(9, "s"),
            p: Sid::new(9, "p"),
            o: FlakeValue::Ref(Sid::new(9, "o")),
            dt: Sid::new(0, ""),
            lang: None,
        }));
        for (decoded, want) in [
            (lit(triple), Ordering::Greater),
            (lit(FlakeValue::Json("{}".into())), Ordering::Greater),
            (lit(FlakeValue::Long(5)), Ordering::Less),
        ] {
            assert_eq!(compare_bindings(&decoded, &kept), want, "{decoded:?}");
            assert_eq!(
                compare_bindings(&kept, &decoded),
                want.reverse(),
                "{decoded:?}"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::QueryError;
    use crate::var_registry::VarRegistry;
    use fluree_db_core::LedgerSnapshot;

    /// Mock operator that emits predefined batches
    struct MockOperator {
        batches: Vec<Batch>,
        idx: usize,
        schema: Arc<[VarId]>,
        state: OperatorState,
    }

    impl MockOperator {
        fn new(batches: Vec<Batch>) -> Self {
            let schema = batches
                .first()
                .map(|b| Arc::from(b.schema().to_vec().into_boxed_slice()))
                .unwrap_or_else(|| Arc::from(Vec::new().into_boxed_slice()));
            Self {
                batches,
                idx: 0,
                schema,
                state: OperatorState::Created,
            }
        }
    }

    #[async_trait]
    impl Operator for MockOperator {
        fn schema(&self) -> &[VarId] {
            &self.schema
        }

        async fn open(&mut self, _ctx: &ExecutionContext<'_>) -> Result<()> {
            self.idx = 0;
            self.state = OperatorState::Open;
            Ok(())
        }

        async fn next_batch(&mut self, _ctx: &ExecutionContext<'_>) -> Result<Option<Batch>> {
            if self.state != OperatorState::Open {
                return Ok(None);
            }

            if self.idx < self.batches.len() {
                let batch = self.batches[self.idx].clone();
                self.idx += 1;
                Ok(Some(batch))
            } else {
                self.state = OperatorState::Exhausted;
                Ok(None)
            }
        }

        fn close(&mut self) {
            self.state = OperatorState::Closed;
        }

        fn estimated_rows(&self) -> Option<usize> {
            Some(
                self.batches
                    .iter()
                    .map(super::super::binding::Batch::len)
                    .sum(),
            )
        }
    }

    fn make_batch_with_values(schema: Arc<[VarId]>, values: Vec<i64>) -> Batch {
        let columns = vec![values
            .into_iter()
            .map(|v| Binding::lit(FlakeValue::Long(v), Sid::new(1, "long")))
            .collect()];
        Batch::new(schema, columns).unwrap()
    }

    fn make_batch_2col(schema: Arc<[VarId]>, col1: Vec<i64>, col2: Vec<i64>) -> Batch {
        assert_eq!(col1.len(), col2.len());
        let columns = vec![
            col1.into_iter()
                .map(|v| Binding::lit(FlakeValue::Long(v), Sid::new(1, "long")))
                .collect(),
            col2.into_iter()
                .map(|v| Binding::lit(FlakeValue::Long(v), Sid::new(1, "long")))
                .collect(),
        ];
        Batch::new(schema, columns).unwrap()
    }

    fn extract_long_values(batch: &Batch, col: usize) -> Vec<i64> {
        (0..batch.len())
            .filter_map(|i| {
                if let Binding::Lit {
                    val: FlakeValue::Long(v),
                    ..
                } = batch.get_by_col(i, col)
                {
                    Some(*v)
                } else {
                    None
                }
            })
            .collect()
    }

    // ===== compare_bindings tests =====

    #[test]
    fn test_compare_bindings_unbound() {
        assert_eq!(
            compare_bindings(&Binding::Unbound, &Binding::Unbound),
            Ordering::Equal
        );
        assert_eq!(
            compare_bindings(
                &Binding::Unbound,
                &Binding::lit(FlakeValue::Long(1), Sid::new(1, "long"))
            ),
            Ordering::Less
        );
        assert_eq!(
            compare_bindings(
                &Binding::lit(FlakeValue::Long(1), Sid::new(1, "long")),
                &Binding::Unbound
            ),
            Ordering::Greater
        );
    }

    #[test]
    fn test_compare_bindings_poisoned() {
        assert_eq!(
            compare_bindings(&Binding::Poisoned, &Binding::Poisoned),
            Ordering::Equal
        );
        assert_eq!(
            compare_bindings(&Binding::Poisoned, &Binding::Unbound),
            Ordering::Greater
        );
        assert_eq!(
            compare_bindings(&Binding::Unbound, &Binding::Poisoned),
            Ordering::Less
        );
        assert_eq!(
            compare_bindings(
                &Binding::Poisoned,
                &Binding::lit(FlakeValue::Long(1), Sid::new(1, "long"))
            ),
            Ordering::Less
        );
    }

    #[test]
    fn test_compare_bindings_sid() {
        let sid1 = Binding::sid(Sid::new(1, "apple"));
        let sid2 = Binding::sid(Sid::new(1, "banana"));
        let sid3 = Binding::sid(Sid::new(2, "apple"));

        assert_eq!(compare_bindings(&sid1, &sid1), Ordering::Equal);
        assert_eq!(compare_bindings(&sid1, &sid2), Ordering::Less); // apple < banana
        assert_eq!(compare_bindings(&sid1, &sid3), Ordering::Less); // ns 1 < ns 2
    }

    #[test]
    fn test_compare_bindings_long() {
        let a = Binding::lit(FlakeValue::Long(1), Sid::new(1, "long"));
        let b = Binding::lit(FlakeValue::Long(2), Sid::new(1, "long"));

        assert_eq!(compare_bindings(&a, &a), Ordering::Equal);
        assert_eq!(compare_bindings(&a, &b), Ordering::Less);
        assert_eq!(compare_bindings(&b, &a), Ordering::Greater);
    }

    #[test]
    fn test_compare_bindings_double() {
        let a = Binding::lit(FlakeValue::Double(1.5), Sid::new(1, "double"));
        let b = Binding::lit(FlakeValue::Double(2.5), Sid::new(1, "double"));

        assert_eq!(compare_bindings(&a, &a), Ordering::Equal);
        assert_eq!(compare_bindings(&a, &b), Ordering::Less);
    }

    #[test]
    fn test_compare_bindings_nan() {
        let nan = Binding::lit(FlakeValue::Double(f64::NAN), Sid::new(1, "double"));
        let num = Binding::lit(FlakeValue::Double(1.0), Sid::new(1, "double"));

        // NaN sorts last
        assert_eq!(compare_bindings(&nan, &num), Ordering::Greater);
        assert_eq!(compare_bindings(&num, &nan), Ordering::Less);
        assert_eq!(compare_bindings(&nan, &nan), Ordering::Equal);
    }

    #[test]
    fn test_compare_bindings_numeric_promotion() {
        let long_1 = Binding::lit(FlakeValue::Long(1), Sid::new(1, "long"));
        let double_1 = Binding::lit(FlakeValue::Double(1.0), Sid::new(1, "double"));
        let double_2 = Binding::lit(FlakeValue::Double(2.0), Sid::new(1, "double"));

        assert_eq!(compare_bindings(&long_1, &double_1), Ordering::Equal);
        assert_eq!(compare_bindings(&long_1, &double_2), Ordering::Less);
    }

    #[test]
    fn test_compare_bindings_string() {
        let a = Binding::lit(
            FlakeValue::String("apple".to_string()),
            Sid::new(1, "string"),
        );
        let b = Binding::lit(
            FlakeValue::String("banana".to_string()),
            Sid::new(1, "string"),
        );

        assert_eq!(compare_bindings(&a, &a), Ordering::Equal);
        assert_eq!(compare_bindings(&a, &b), Ordering::Less);
    }

    #[test]
    fn test_compare_bindings_cross_type() {
        // Type order: Null < Boolean < Long < Double < String < Ref
        let null = Binding::lit(FlakeValue::Null, Sid::new(1, "null"));
        let bool_val = Binding::lit(FlakeValue::Boolean(true), Sid::new(1, "bool"));
        let long_val = Binding::lit(FlakeValue::Long(1), Sid::new(1, "long"));
        let string_val = Binding::lit(FlakeValue::String("x".to_string()), Sid::new(1, "string"));

        assert_eq!(compare_bindings(&null, &bool_val), Ordering::Less);
        assert_eq!(compare_bindings(&bool_val, &long_val), Ordering::Less);
        assert_eq!(compare_bindings(&long_val, &string_val), Ordering::Less);
    }

    // ===== SortOperator tests =====

    #[tokio::test]
    async fn test_sort_single_column_asc() {
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let ctx = ExecutionContext::new(&snapshot, &vars);

        let schema: Arc<[VarId]> = Arc::from(vec![VarId(0)].into_boxed_slice());
        let batch = make_batch_with_values(schema.clone(), vec![3, 1, 4, 1, 5, 9, 2]);
        let mock = MockOperator::new(vec![batch]);

        let mut sort_op = SortOperator::new(Box::new(mock), vec![SortSpec::asc(VarId(0))]);
        sort_op.open(&ctx).await.unwrap();

        let result = sort_op.next_batch(&ctx).await.unwrap();
        assert!(result.is_some());
        let batch = result.unwrap();

        let values = extract_long_values(&batch, 0);
        assert_eq!(values, vec![1, 1, 2, 3, 4, 5, 9]);
    }

    #[tokio::test]
    async fn test_sort_single_column_desc() {
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let ctx = ExecutionContext::new(&snapshot, &vars);

        let schema: Arc<[VarId]> = Arc::from(vec![VarId(0)].into_boxed_slice());
        let batch = make_batch_with_values(schema.clone(), vec![3, 1, 4, 1, 5]);
        let mock = MockOperator::new(vec![batch]);

        let mut sort_op = SortOperator::new(Box::new(mock), vec![SortSpec::desc(VarId(0))]);
        sort_op.open(&ctx).await.unwrap();

        let result = sort_op.next_batch(&ctx).await.unwrap();
        assert!(result.is_some());
        let batch = result.unwrap();

        let values = extract_long_values(&batch, 0);
        assert_eq!(values, vec![5, 4, 3, 1, 1]);
    }

    /// Rows whose keys tie come out in the order they came in, as a full
    /// sort gives them, whatever else passed through the heap: the rows a
    /// scan may or may not send beside them must not change a page.
    #[tokio::test]
    async fn test_topk_keeps_ties_in_input_order() {
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let ctx = ExecutionContext::new(&snapshot, &vars);
        let schema: Arc<[VarId]> = Arc::from(vec![VarId(0), VarId(1)].into_boxed_slice());

        // Two hundred rows tie on the key; rows of a lesser key lie among
        // them. `k` is large enough that the top-k selects over more than a
        // handful of rows at once.
        let k = 50;
        let ties: Vec<i64> = (0..200).collect();
        let page = |others_between: usize| {
            let (schema, ties) = (schema.clone(), ties.clone());
            let ctx = &ctx;
            async move {
                let (mut keys, mut ids) = (Vec::new(), Vec::new());
                for id in ties {
                    keys.push(7);
                    ids.push(id);
                    for other in 0..others_between {
                        keys.push(1);
                        ids.push(100 + other as i64);
                    }
                }
                let mock = MockOperator::new(vec![make_batch_2col(schema, keys, ids)]);
                let mut sort_op =
                    SortOperator::new_topk(Box::new(mock), vec![SortSpec::desc(VarId(0))], k);
                sort_op.open(ctx).await.unwrap();
                let batch = sort_op.next_batch(ctx).await.unwrap().unwrap();
                extract_long_values(&batch, 1)
            }
        };
        for others_between in [0, 1, 3] {
            assert_eq!(
                page(others_between).await,
                (0..k as i64).collect::<Vec<_>>()
            );
        }
    }

    #[tokio::test]
    async fn test_sort_multi_column() {
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let ctx = ExecutionContext::new(&snapshot, &vars);

        let schema: Arc<[VarId]> = Arc::from(vec![VarId(0), VarId(1)].into_boxed_slice());
        // Sort by col0 asc, col1 desc
        // (2, 1), (1, 3), (1, 1), (2, 2) => (1, 3), (1, 1), (2, 2), (2, 1)
        let batch = make_batch_2col(schema.clone(), vec![2, 1, 1, 2], vec![1, 3, 1, 2]);
        let mock = MockOperator::new(vec![batch]);

        let mut sort_op = SortOperator::new(
            Box::new(mock),
            vec![SortSpec::asc(VarId(0)), SortSpec::desc(VarId(1))],
        );
        sort_op.open(&ctx).await.unwrap();

        let result = sort_op.next_batch(&ctx).await.unwrap();
        assert!(result.is_some());
        let batch = result.unwrap();

        let col0 = extract_long_values(&batch, 0);
        let col1 = extract_long_values(&batch, 1);
        assert_eq!(col0, vec![1, 1, 2, 2]);
        assert_eq!(col1, vec![3, 1, 2, 1]);
    }

    #[tokio::test]
    async fn test_sort_with_unbound() {
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let ctx = ExecutionContext::new(&snapshot, &vars);

        let schema: Arc<[VarId]> = Arc::from(vec![VarId(0)].into_boxed_slice());
        let columns = vec![vec![
            Binding::lit(FlakeValue::Long(3), Sid::new(1, "long")),
            Binding::Unbound,
            Binding::lit(FlakeValue::Long(1), Sid::new(1, "long")),
            Binding::Unbound,
        ]];
        let batch = Batch::new(schema.clone(), columns).unwrap();
        let mock = MockOperator::new(vec![batch]);

        let mut sort_op = SortOperator::new(Box::new(mock), vec![SortSpec::asc(VarId(0))]);
        sort_op.open(&ctx).await.unwrap();

        let result = sort_op.next_batch(&ctx).await.unwrap().unwrap();

        // Unbound sorts first
        assert!(matches!(result.get_by_col(0, 0), Binding::Unbound));
        assert!(matches!(result.get_by_col(1, 0), Binding::Unbound));
        // Then numbers
        assert!(matches!(
            result.get_by_col(2, 0),
            Binding::Lit {
                val: FlakeValue::Long(1),
                ..
            }
        ));
        assert!(matches!(
            result.get_by_col(3, 0),
            Binding::Lit {
                val: FlakeValue::Long(3),
                ..
            }
        ));
    }

    #[tokio::test]
    async fn test_sort_across_batches() {
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let ctx = ExecutionContext::new(&snapshot, &vars);

        let schema: Arc<[VarId]> = Arc::from(vec![VarId(0)].into_boxed_slice());
        let batch1 = make_batch_with_values(schema.clone(), vec![5, 3, 1]);
        let batch2 = make_batch_with_values(schema.clone(), vec![4, 2]);
        let mock = MockOperator::new(vec![batch1, batch2]);

        let mut sort_op = SortOperator::new(Box::new(mock), vec![SortSpec::asc(VarId(0))]);
        sort_op.open(&ctx).await.unwrap();

        let result = sort_op.next_batch(&ctx).await.unwrap();
        assert!(result.is_some());
        let batch = result.unwrap();

        let values = extract_long_values(&batch, 0);
        assert_eq!(values, vec![1, 2, 3, 4, 5]);
    }

    #[tokio::test]
    async fn test_sort_emits_in_batches() {
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        // Use small batch size
        let ctx = ExecutionContext::new(&snapshot, &vars).with_batch_size(3);

        let schema: Arc<[VarId]> = Arc::from(vec![VarId(0)].into_boxed_slice());
        let batch = make_batch_with_values(schema.clone(), vec![5, 4, 3, 2, 1, 0]);
        let mock = MockOperator::new(vec![batch]);

        let mut sort_op = SortOperator::new(Box::new(mock), vec![SortSpec::asc(VarId(0))]);
        sort_op.open(&ctx).await.unwrap();

        // First batch: 3 rows
        let result1 = sort_op.next_batch(&ctx).await.unwrap();
        assert!(result1.is_some());
        assert_eq!(result1.unwrap().len(), 3);

        // Second batch: 3 rows
        let result2 = sort_op.next_batch(&ctx).await.unwrap();
        assert!(result2.is_some());
        assert_eq!(result2.unwrap().len(), 3);

        // Exhausted
        let result3 = sort_op.next_batch(&ctx).await.unwrap();
        assert!(result3.is_none());
    }

    #[tokio::test]
    async fn test_sort_empty_input() {
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let ctx = ExecutionContext::new(&snapshot, &vars);

        let mock = MockOperator::new(vec![]);

        let mut sort_op = SortOperator::new(Box::new(mock), vec![SortSpec::asc(VarId(0))]);
        sort_op.open(&ctx).await.unwrap();

        let result = sort_op.next_batch(&ctx).await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_sort_preserves_schema() {
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let ctx = ExecutionContext::new(&snapshot, &vars);

        let schema: Arc<[VarId]> = Arc::from(vec![VarId(0), VarId(1), VarId(2)].into_boxed_slice());
        let columns: Vec<Vec<Binding>> = (0..3)
            .map(|col| {
                (0..5)
                    .map(|row| {
                        Binding::lit(
                            FlakeValue::Long((col * 10 + row) as i64),
                            Sid::new(1, "long"),
                        )
                    })
                    .collect()
            })
            .collect();
        let batch = Batch::new(schema.clone(), columns).unwrap();
        let mock = MockOperator::new(vec![batch]);

        let mut sort_op = SortOperator::new(Box::new(mock), vec![SortSpec::asc(VarId(0))]);
        assert_eq!(sort_op.schema(), &[VarId(0), VarId(1), VarId(2)]);

        sort_op.open(&ctx).await.unwrap();

        let result = sort_op.next_batch(&ctx).await.unwrap().unwrap();
        assert_eq!(result.schema(), &[VarId(0), VarId(1), VarId(2)]);
    }

    #[tokio::test]
    async fn test_sort_state_transitions() {
        let snapshot = LedgerSnapshot::genesis("test:main");
        let vars = VarRegistry::new();
        let ctx = ExecutionContext::new(&snapshot, &vars);

        let schema: Arc<[VarId]> = Arc::from(vec![VarId(0)].into_boxed_slice());
        let batch = make_batch_with_values(schema.clone(), vec![3, 1, 2]);
        let mock = MockOperator::new(vec![batch]);

        let mut sort_op = SortOperator::new(Box::new(mock), vec![SortSpec::asc(VarId(0))]);

        // Can't call next_batch before open
        let err = sort_op.next_batch(&ctx).await;
        assert!(matches!(err, Err(QueryError::OperatorNotOpened)));

        // Open successfully
        sort_op.open(&ctx).await.unwrap();

        // Can't open twice
        let err = sort_op.open(&ctx).await;
        assert!(matches!(err, Err(QueryError::OperatorAlreadyOpened)));

        // Get result
        let _ = sort_op.next_batch(&ctx).await.unwrap();

        // Close
        sort_op.close();

        // Can't open after close
        let err = sort_op.open(&ctx).await;
        assert!(matches!(err, Err(QueryError::OperatorClosed)));
    }
}
