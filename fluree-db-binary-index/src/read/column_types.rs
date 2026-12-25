//! V3 column-oriented read types.
//!
//! A projection-driven, column-selective model: each column is independently
//! materialized, constant (p_const/o_type_const), or absent (optional columns
//! like o_i that carry a sentinel default).

use std::sync::Arc;

use crate::format::column_block::ColumnId;
use crate::format::history_sidecar::HistEntryV2;
use crate::format::run_record::RunSortOrder;
use crate::format::run_record_v2::{read_ordered_key_v2, RunRecordV2, ORDERED_KEY_V2_SIZE};

// ============================================================================
// ColumnData — per-column representation
// ============================================================================

/// A single column's data for one leaflet.
///
/// Avoids allocation for constant or absent columns:
/// - `Block`: materialized (decompressed) column values.
/// - `Const`: every row has the same value (e.g. `p_const`, `o_type_const`).
/// - `AbsentDefault`: column not present; readers use the type's sentinel
///   (e.g. `u32::MAX` for o_i meaning "no list index").
#[derive(Debug, Clone)]
pub enum ColumnData<T: Copy> {
    /// Materialized column block (decompressed/decoded).
    Block(Arc<[T]>),
    /// Virtual constant — value is the same for every row in the leaflet.
    Const(T),
    /// Column not present and semantically defaulted.
    AbsentDefault,
}

impl<T: Copy> ColumnData<T> {
    /// Get the value at `idx`.
    ///
    /// # Panics
    /// - Out-of-bounds index on `Block`.
    /// - Called on `AbsentDefault` — use `is_absent()` to check first, or `get_or(default)`.
    #[inline]
    pub fn get(&self, idx: usize) -> T {
        match self {
            ColumnData::Block(arr) => arr[idx],
            ColumnData::Const(v) => *v,
            ColumnData::AbsentDefault => {
                panic!("ColumnData::get called on AbsentDefault; use get_or() or check is_absent() first")
            }
        }
    }

    /// Get the value at `idx`, or `default` if absent.
    #[inline]
    pub fn get_or(&self, idx: usize, default: T) -> T {
        match self {
            ColumnData::Block(arr) => arr[idx],
            ColumnData::Const(v) => *v,
            ColumnData::AbsentDefault => default,
        }
    }

    /// True if this column is absent (not stored, not constant).
    #[inline]
    pub fn is_absent(&self) -> bool {
        matches!(self, ColumnData::AbsentDefault)
    }

    /// True if this column is a constant.
    #[inline]
    pub fn is_const(&self) -> bool {
        matches!(self, ColumnData::Const(_))
    }

    /// Byte size estimate for cache weighing.
    pub fn byte_size(&self) -> usize {
        match self {
            ColumnData::Block(arr) => arr.len() * std::mem::size_of::<T>(),
            ColumnData::Const(_) => std::mem::size_of::<T>(),
            ColumnData::AbsentDefault => 0,
        }
    }
}

// ============================================================================
// ColumnBatch — one leaflet's worth of decoded columns
// ============================================================================

/// Columnar batch from one leaflet.
///
/// Fields are `ColumnData<T>` so constant columns (p_const, o_type_const)
/// avoid allocation, and optional columns (o_i, t) can be absent.
#[derive(Debug, Clone)]
pub struct ColumnBatch {
    /// Number of rows in this batch.
    pub row_count: usize,

    /// Subject IDs — always present.
    pub s_id: ColumnData<u64>,
    /// Object keys — always present.
    pub o_key: ColumnData<u64>,

    /// Predicate IDs — `Const(p_const)` for POST/PSOT leaflets.
    pub p_id: ColumnData<u32>,
    /// Object type tags — `Const(o_type_const)` when type-homogeneous.
    pub o_type: ColumnData<u16>,

    /// List index — `AbsentDefault` when all values are sentinel (`u32::MAX`).
    pub o_i: ColumnData<u64>,
    /// Transaction time — always stored on disk but only decoded when requested.
    pub t: ColumnData<u32>,
    /// Graph of each row — a column only in pooled-tree leaflets; dedicated
    /// trees leave it `AbsentDefault`.
    pub g_id: ColumnData<fluree_db_core::GraphId>,
}

impl ColumnBatch {
    /// Create an empty batch with zero rows.
    pub fn empty() -> Self {
        Self {
            row_count: 0,
            s_id: ColumnData::AbsentDefault,
            o_key: ColumnData::AbsentDefault,
            p_id: ColumnData::AbsentDefault,
            o_type: ColumnData::AbsentDefault,
            o_i: ColumnData::AbsentDefault,
            t: ColumnData::AbsentDefault,
            g_id: ColumnData::AbsentDefault,
        }
    }

    /// True if this batch has no rows.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.row_count == 0
    }

    /// Byte size estimate for cache weighing.
    pub fn byte_size(&self) -> usize {
        self.s_id.byte_size()
            + self.o_key.byte_size()
            + self.p_id.byte_size()
            + self.o_type.byte_size()
            + self.o_i.byte_size()
            + self.t.byte_size()
            + self.g_id.byte_size()
    }

    /// Project a (super)batch down to `requested`, mirroring what a fresh narrow
    /// decode of `requested` would yield: requested columns are shared by cheap
    /// `Arc` clone, unrequested columns become `AbsentDefault` so downstream
    /// `filter_batch`/`gather_batch` never carry or copy them (e.g. an unwanted
    /// `t`). Used by the leaflet cache's superset fallback so a warm-on-write
    /// `ColumnSet::ALL` batch can serve narrower reads.
    ///
    /// Sound only when `self` already covers `requested` (`cached ⊇ requested`).
    pub fn project_to(&self, requested: ColumnSet) -> ColumnBatch {
        macro_rules! keep {
            ($col:expr, $field:ident) => {
                if requested.contains($col) {
                    self.$field.clone()
                } else {
                    ColumnData::AbsentDefault
                }
            };
        }
        ColumnBatch {
            row_count: self.row_count,
            s_id: keep!(ColumnId::SId, s_id),
            o_key: keep!(ColumnId::OKey, o_key),
            p_id: keep!(ColumnId::PId, p_id),
            o_type: keep!(ColumnId::OType, o_type),
            o_i: keep!(ColumnId::OI, o_i),
            t: keep!(ColumnId::T, t),
            g_id: keep!(ColumnId::GId, g_id),
        }
    }

    /// `self` with the `columns` of `other` (a decode of the same leaflet)
    /// taken in its place.
    pub fn with_columns_from(&self, other: &ColumnBatch, columns: ColumnSet) -> ColumnBatch {
        debug_assert_eq!(self.row_count, other.row_count);
        macro_rules! pick {
            ($col:expr, $field:ident) => {
                if columns.contains($col) {
                    other.$field.clone()
                } else {
                    self.$field.clone()
                }
            };
        }
        ColumnBatch {
            row_count: self.row_count,
            s_id: pick!(ColumnId::SId, s_id),
            o_key: pick!(ColumnId::OKey, o_key),
            p_id: pick!(ColumnId::PId, p_id),
            o_type: pick!(ColumnId::OType, o_type),
            o_i: pick!(ColumnId::OI, o_i),
            t: pick!(ColumnId::T, t),
            g_id: pick!(ColumnId::GId, g_id),
        }
    }
}

// ============================================================================
// ColumnSet — bitflag set of column IDs
// ============================================================================

/// Bitflag set of column IDs (u16 for future-proofing).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColumnSet(pub u16);

impl ColumnSet {
    pub const EMPTY: Self = Self(0);

    /// All core columns (s_id, p_id, o_type, o_key), plus the graph, which is
    /// identity in the pooled tree and absent (free) everywhere else.
    pub const CORE: Self = Self(
        (1 << ColumnId::SId as u16)
            | (1 << ColumnId::PId as u16)
            | (1 << ColumnId::OType as u16)
            | (1 << ColumnId::OKey as u16)
            | (1 << ColumnId::GId as u16),
    );

    /// All columns including optional ones.
    pub const ALL: Self = Self(
        (1 << ColumnId::SId as u16)
            | (1 << ColumnId::PId as u16)
            | (1 << ColumnId::OType as u16)
            | (1 << ColumnId::OKey as u16)
            | (1 << ColumnId::OI as u16)
            | (1 << ColumnId::T as u16)
            | (1 << ColumnId::GId as u16),
    );

    #[inline]
    pub fn contains(self, col: ColumnId) -> bool {
        self.0 & (1 << col as u16) != 0
    }

    #[inline]
    pub fn insert(&mut self, col: ColumnId) {
        self.0 |= 1 << col as u16;
    }

    #[inline]
    pub fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    /// Create a set from a single column.
    #[inline]
    pub fn single(col: ColumnId) -> Self {
        Self(1 << col as u16)
    }

    #[inline]
    pub fn covers(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }

    #[inline]
    pub fn difference(self, other: Self) -> Self {
        Self(self.0 & !other.0)
    }
}

// ============================================================================
// ColumnProjection — what to load/decompress
// ============================================================================

/// Physical projection: which columns must be loaded/decompressed.
///
/// Separates "output" columns (materialized in the returned batch) from
/// "internal" columns needed by the cursor for correctness (filter evaluation,
/// overlay merge identity, sort-order comparison) but not returned to the operator.
#[derive(Debug, Clone, Copy)]
pub struct ColumnProjection {
    /// Columns that must be materialized in the returned batch.
    pub output: ColumnSet,
    /// Columns needed for cursor internals (filter/order/identity).
    /// May be dropped before returning the batch.
    pub internal: ColumnSet,
}

impl ColumnProjection {
    /// The effective set of columns to load: `output ∪ internal`.
    #[inline]
    pub fn effective(&self) -> ColumnSet {
        self.output.union(self.internal)
    }

    /// All columns, both output and internal.
    pub fn all() -> Self {
        Self {
            output: ColumnSet::ALL,
            internal: ColumnSet::EMPTY,
        }
    }

    /// Check if a column is needed (in either output or internal).
    #[inline]
    pub fn needs(&self, col: ColumnId) -> bool {
        self.effective().contains(col)
    }
}

// ============================================================================
// BinaryFilter — integer-ID filter for V3
// ============================================================================

/// Row-level integer-ID filter for V3 columnar scans.
///
/// Replaces V2's `BinaryFilter` which used `(s_id, p_id, o_kind, o_key)`.
/// V3 uses `(s_id, p_id, o_type, o_key, o_i)` matching the new identity model.
#[derive(Debug, Clone, Default)]
pub struct BinaryFilter {
    pub s_id: Option<u64>,
    pub p_id: Option<u32>,
    pub o_type: Option<u16>,
    pub o_key: Option<u64>,
    pub o_i: Option<u64>,
    /// Graph to keep, for a scan of the pooled tree on behalf of one graph.
    pub g_id: Option<fluree_db_core::GraphId>,
}

impl BinaryFilter {
    /// True if the filter has no constraints (matches everything).
    pub fn is_empty(&self) -> bool {
        self.s_id.is_none()
            && self.p_id.is_none()
            && self.o_type.is_none()
            && self.o_key.is_none()
            && self.o_i.is_none()
            && self.g_id.is_none()
    }

    /// The columns testing a row against this filter reads, which a cursor
    /// decodes whatever its projection. Destructured whole, so a field added
    /// to the filter must say what it reads.
    pub fn columns(&self) -> ColumnSet {
        let Self {
            s_id: _,
            p_id: _,
            o_type: _,
            o_key: _,
            o_i,
            g_id,
        } = self;
        let mut set = ColumnSet::EMPTY;
        for col in [
            ColumnId::SId,
            ColumnId::PId,
            ColumnId::OType,
            ColumnId::OKey,
        ] {
            set.insert(col);
        }
        if o_i.is_some() {
            set.insert(ColumnId::OI);
        }
        // The pooled tree holds many graphs: a graph filter reads each
        // row's graph.
        if g_id.is_some() {
            set.insert(ColumnId::GId);
        }
        set
    }

    /// Whether a row's graph passes this filter.
    #[inline]
    pub fn matches_graph(&self, g_id: fluree_db_core::GraphId) -> bool {
        self.g_id.is_none_or(|g| g == g_id)
    }

    /// Check whether a single row passes this filter.
    #[inline]
    pub fn matches(&self, s_id: u64, p_id: u32, o_type: u16, o_key: u64, o_i: u64) -> bool {
        if let Some(f) = self.s_id {
            if s_id != f {
                return false;
            }
        }
        if let Some(f) = self.p_id {
            if p_id != f {
                return false;
            }
        }
        if let Some(f) = self.o_type {
            if o_type != f {
                return false;
            }
        }
        if let Some(f) = self.o_key {
            if o_key != f {
                return false;
            }
        }
        if let Some(f) = self.o_i {
            if o_i != f {
                return false;
            }
        }
        true
    }

    /// Whether a history event's fact passes this filter, as a row's does.
    #[inline]
    pub fn matches_event(&self, e: &HistEntryV2) -> bool {
        self.matches(e.s_id.as_u64(), e.p_id, e.o_type, e.o_key, e.o_i)
            && self.matches_graph(e.g_id)
    }

    /// Check whether a leaflet can be entirely skipped based on directory
    /// metadata (p_const, o_type_const). Returns true if the leaflet
    /// definitely has no matching rows.
    pub fn skip_leaflet(&self, p_const: Option<u32>, o_type_const: Option<u16>) -> bool {
        if let (Some(filter_p), Some(leaflet_p)) = (self.p_id, p_const) {
            if filter_p != leaflet_p {
                return true;
            }
        }
        if let (Some(filter_ot), Some(leaflet_ot)) = (self.o_type, o_type_const) {
            if filter_ot != leaflet_ot {
                return true;
            }
        }
        false
    }

    /// True if a leaflet whose key range is `[first_key, last_key]` (encoded in
    /// `order`) provably contains no row matching this filter — so it can be
    /// skipped without decoding/loading.
    ///
    /// Sound pruning on the **order-leading contiguous bound prefix**: it walks
    /// the order's sort columns and, for each *bound* column, requires the bound
    /// value to fall within the leaflet's `[first, last]` range for that column
    /// — but only while the higher columns are constant across the leaflet
    /// (`first == last`), since a column is monotonic within the leaflet only
    /// then. It stops at the first **unbound** sort column (deeper columns are
    /// not range-bounded). This generalizes the OPST star-probe's
    /// `first_key`/`last_key` reject to every order, and `o_type` precedes
    /// `o_key` in all orders — so a bound `o_key` with a *wild* `o_type` (e.g.
    /// untyped strings) prunes nothing beyond `skip_leaflet`, which is correct.
    ///
    /// CALLER CONTRACT: only invoke when `!has_overlay` (overlay asserts can add
    /// rows to an otherwise-out-of-range base leaflet) and `!needs_history_replay`
    /// (a row-count-0 leaflet's keys don't bound its time-travel rows). These are
    /// the same guards `skip_leaflet` relies on.
    pub fn leaflet_out_of_range(
        &self,
        order: RunSortOrder,
        first_key: &[u8; ORDERED_KEY_V2_SIZE],
        last_key: &[u8; ORDERED_KEY_V2_SIZE],
    ) -> bool {
        // Sort-column sequence per order (`o_type` precedes `o_key`; `t` is not
        // part of the V3 ordered key and is never consulted).
        let fields: &[SortField] = match order {
            RunSortOrder::Gspo => &[
                SortField::G,
                SortField::S,
                SortField::P,
                SortField::OType,
                SortField::OKey,
                SortField::OI,
            ],
            RunSortOrder::Spot | RunSortOrder::SpotG => &[
                SortField::S,
                SortField::P,
                SortField::OType,
                SortField::OKey,
                SortField::OI,
            ],
            RunSortOrder::Psot | RunSortOrder::PsotG => &[
                SortField::P,
                SortField::S,
                SortField::OType,
                SortField::OKey,
                SortField::OI,
            ],
            RunSortOrder::Post | RunSortOrder::PostG => &[
                SortField::P,
                SortField::OType,
                SortField::OKey,
                SortField::OI,
                SortField::S,
            ],
            RunSortOrder::Opst | RunSortOrder::OpstG => &[
                SortField::OType,
                SortField::OKey,
                SortField::OI,
                SortField::P,
                SortField::S,
            ],
        };
        // Cheap bail before decoding the keys: nothing to prune if the leading
        // sort column is unbound.
        if self.bound_value(fields[0]).is_none() {
            return false;
        }
        let first = read_ordered_key_v2(order, first_key);
        let last = read_ordered_key_v2(order, last_key);
        for &f in fields {
            let fv = field_value(&first, f);
            let lv = field_value(&last, f);
            let Some(v) = self.bound_value(f) else {
                if fv != lv {
                    return false; // unbound varying column → deeper columns not range-bounded
                }
                continue; // unbound but constant across this leaflet → safe to descend
            };
            if v < fv || v > lv {
                return true; // bound value outside the leaflet's range for this column
            }
            if fv != lv {
                return false; // column varies in the leaflet → cannot prune deeper
            }
            // column is constant at the bound value → descend to the next column
        }
        false
    }

    #[inline]
    fn bound_value(&self, f: SortField) -> Option<u64> {
        match f {
            SortField::S => self.s_id,
            SortField::P => self.p_id.map(u64::from),
            SortField::OType => self.o_type.map(u64::from),
            SortField::OKey => self.o_key,
            SortField::OI => self.o_i,
            SortField::G => self.g_id.map(u64::from),
        }
    }
}

/// A V3 ordered-key sort column (`t` excluded).
#[derive(Clone, Copy)]
enum SortField {
    S,
    P,
    OType,
    OKey,
    OI,
    G,
}

#[inline]
fn field_value(rec: &RunRecordV2, f: SortField) -> u64 {
    match f {
        SortField::S => rec.s_id.as_u64(),
        SortField::P => u64::from(rec.p_id),
        SortField::OType => u64::from(rec.o_type),
        SortField::OKey => rec.o_key,
        SortField::OI => rec.o_i,
        SortField::G => u64::from(rec.g_id),
    }
}

// ============================================================================
// EmitMask → ColumnProjection conversion helpers
// ============================================================================

impl ColumnProjection {
    /// Build a projection for a basic scan that needs identity columns for
    /// cursor correctness plus specific output columns.
    ///
    /// `needs_t`: whether the `t` column should be loaded (for time-travel
    /// or when `?t` is bound in the query).
    pub fn for_scan(output: ColumnSet, needs_t: bool, _order: RunSortOrder) -> Self {
        // Internal columns: the cursor always needs enough to maintain sort
        // order for overlay merge and to evaluate the filter. The identity
        // columns (s_id, p_id, o_type, o_key, o_i) are always internal.
        let mut internal = ColumnSet::CORE;
        internal.insert(ColumnId::OI);
        if needs_t {
            internal.insert(ColumnId::T);
        }
        // Remove from internal anything already in output (avoid duplication).
        let internal = ColumnSet(internal.0 & !output.0);
        Self { output, internal }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::run_record_v2::write_ordered_key_v2;
    use fluree_db_core::subject_id::SubjectId;

    /// A pooled batch's graph column is cache weight like any other column.
    #[test]
    fn byte_size_counts_the_graph_column() {
        let batch = ColumnBatch {
            g_id: ColumnData::Block(vec![7u32; 25_000].into()),
            ..ColumnBatch::empty()
        };
        assert_eq!(batch.byte_size(), 100_000);
    }

    #[test]
    fn column_data_const() {
        let cd: ColumnData<u32> = ColumnData::Const(42);
        assert_eq!(cd.get(0), 42);
        assert_eq!(cd.get(999), 42);
        assert!(cd.is_const());
        assert!(!cd.is_absent());
    }

    #[test]
    fn column_data_block() {
        let arr: Arc<[u64]> = vec![10, 20, 30].into();
        let cd = ColumnData::Block(arr);
        assert_eq!(cd.get(0), 10);
        assert_eq!(cd.get(2), 30);
        assert!(!cd.is_const());
        assert!(!cd.is_absent());
    }

    #[test]
    fn column_data_absent_default() {
        let cd: ColumnData<u32> = ColumnData::AbsentDefault;
        assert!(cd.is_absent());
        assert_eq!(cd.get_or(0, u32::MAX), u32::MAX);
    }

    #[test]
    fn column_set_operations() {
        let mut set = ColumnSet::EMPTY;
        assert!(!set.contains(ColumnId::SId));
        set.insert(ColumnId::SId);
        assert!(set.contains(ColumnId::SId));
        assert!(!set.contains(ColumnId::PId));

        let set2 = ColumnSet::single(ColumnId::PId);
        let union = set.union(set2);
        assert!(union.contains(ColumnId::SId));
        assert!(union.contains(ColumnId::PId));
    }

    #[test]
    fn projection_effective() {
        let proj = ColumnProjection {
            output: ColumnSet::single(ColumnId::SId),
            internal: ColumnSet::single(ColumnId::OKey),
        };
        let eff = proj.effective();
        assert!(eff.contains(ColumnId::SId));
        assert!(eff.contains(ColumnId::OKey));
        assert!(!eff.contains(ColumnId::T));
    }

    #[test]
    fn filter_matches() {
        let filter = BinaryFilter {
            p_id: Some(5),
            ..Default::default()
        };
        assert!(filter.matches(1, 5, 0, 0, u64::MAX));
        assert!(!filter.matches(1, 6, 0, 0, u64::MAX));
    }

    #[test]
    fn filter_skip_leaflet() {
        let filter = BinaryFilter {
            p_id: Some(5),
            ..Default::default()
        };
        // p_const=5 matches filter → don't skip
        assert!(!filter.skip_leaflet(Some(5), None));
        // p_const=6 doesn't match filter → skip
        assert!(filter.skip_leaflet(Some(6), None));
        // no p_const → can't skip
        assert!(!filter.skip_leaflet(None, None));
    }

    fn ordered_key(
        order: RunSortOrder,
        s_id: u64,
        p_id: u32,
        o_type: u16,
        o_key: u64,
        o_i: u64,
    ) -> [u8; ORDERED_KEY_V2_SIZE] {
        let rec = RunRecordV2 {
            s_id: SubjectId(s_id),
            o_key,
            p_id,
            t: 0,
            o_i,
            o_type,
            g_id: 0,
        };
        let mut key = [0u8; ORDERED_KEY_V2_SIZE];
        write_ordered_key_v2(order, &rec, &mut key);
        key
    }

    #[test]
    fn leaflet_range_post_stops_before_subject_when_unbound_oi_varies() {
        let first_key = ordered_key(RunSortOrder::Post, 100, 5, 7, 11, 0);
        let last_key = ordered_key(RunSortOrder::Post, 1, 5, 7, 11, 1);
        let filter = BinaryFilter {
            p_id: Some(5),
            o_type: Some(7),
            o_key: Some(11),
            s_id: Some(1),
            ..Default::default()
        };

        assert!(!filter.leaflet_out_of_range(RunSortOrder::Post, &first_key, &last_key));
    }

    #[test]
    fn leaflet_range_opst_stops_before_predicate_when_unbound_oi_varies() {
        let first_key = ordered_key(RunSortOrder::Opst, 100, 100, 7, 11, 0);
        let last_key = ordered_key(RunSortOrder::Opst, 1, 1, 7, 11, 1);
        let filter = BinaryFilter {
            o_type: Some(7),
            o_key: Some(11),
            p_id: Some(1),
            ..Default::default()
        };

        assert!(!filter.leaflet_out_of_range(RunSortOrder::Opst, &first_key, &last_key));
    }

    #[test]
    fn leaflet_range_post_descends_past_constant_unbound_oi() {
        let first_key = ordered_key(RunSortOrder::Post, 10, 5, 7, 11, u64::MAX);
        let last_key = ordered_key(RunSortOrder::Post, 20, 5, 7, 11, u64::MAX);
        let filter = BinaryFilter {
            p_id: Some(5),
            o_type: Some(7),
            o_key: Some(11),
            s_id: Some(30),
            ..Default::default()
        };

        assert!(filter.leaflet_out_of_range(RunSortOrder::Post, &first_key, &last_key));
    }

    #[test]
    fn leaflet_range_opst_descends_past_constant_unbound_oi() {
        let first_key = ordered_key(RunSortOrder::Opst, 10, 10, 7, 11, u64::MAX);
        let last_key = ordered_key(RunSortOrder::Opst, 20, 20, 7, 11, u64::MAX);
        let filter = BinaryFilter {
            o_type: Some(7),
            o_key: Some(11),
            p_id: Some(30),
            ..Default::default()
        };

        assert!(filter.leaflet_out_of_range(RunSortOrder::Opst, &first_key, &last_key));
    }
}
