//! Binary cursor: iterates FLI3 leaves and produces `ColumnBatch` output.
//!
//! Yields **one `ColumnBatch` per leaflet** (not per leaf). This avoids the
//! broken batch-concat problem entirely and provides leaflet-at-a-time iteration.
//!
//! Overlay merge: two-pointer merge of indexed leaflet rows with sorted
//! `OverlayOp` values. The four merge cases:
//! row-only, overlay-only, same-identity (replace/retract), different-identity.

use std::io;
use std::ops::Range;
use std::sync::Arc;

use fluree_db_core::Tracker;

use crate::format::branch::BranchManifest;
use crate::format::run_record::RunSortOrder;
use crate::format::run_record::LIST_INDEX_NONE;
use crate::format::run_record_v2::cmp_v2_for_order;
use crate::format::run_record_v2::{read_ordered_key_v2, RunRecordV2};
use crate::read::types::cmp_overlay_vs_record;
use crate::read::types::{cmp_row_vs_overlay, OverlayOp};

use super::binary_index_store::BinaryIndexStore;
use super::column_loader::load_columns_cached_via_handle;
use super::column_types::{BinaryFilter, ColumnBatch, ColumnData, ColumnProjection, ColumnSet};
use super::replay::{batch_has_rows_above_t, replay_leaflet};
use crate::format::column_block::ColumnId;

// ============================================================================
// BinaryCursor
// ============================================================================

/// Shared empty overlay-ops slice: cursors are built far more often than they
/// carry overlay ops, so the no-overlay default is a refcount bump, not an
/// allocation.
fn empty_overlay_ops() -> Arc<[OverlayOp]> {
    static EMPTY: std::sync::OnceLock<Arc<[OverlayOp]>> = std::sync::OnceLock::new();
    Arc::clone(EMPTY.get_or_init(|| Arc::from(Vec::new())))
}

/// V3 columnar cursor: iterates leaflets across leaves in a branch manifest.
///
/// Yields one `ColumnBatch` per leaflet per `next_batch()` call.
/// Leaf bytes are fetched and decoded on demand when advancing to a new leaf.
pub struct BinaryCursor {
    store: Arc<BinaryIndexStore>,
    order: RunSortOrder,
    branch: Arc<BranchManifest>,
    leaf_range: Range<usize>,
    current_leaf_idx: usize,
    filter: BinaryFilter,
    projection: ColumnProjection,
    /// Decoded state for the currently-open leaf.
    current_leaf: Option<OpenLeaf>,
    /// Index of the next leaflet within the current leaf.
    current_leaflet_idx: usize,
    exhausted: bool,
    /// Overlay ops sorted by this cursor's sort order. Shared (`Arc`) so
    /// per-query caches can hand the same translated ops to many cursors
    /// without copying; this cursor consumes only `[overlay_pos, overlay_end)`.
    overlay_ops: Arc<[OverlayOp]>,
    /// Start position in overlay_ops for the current leaf (set per-leaf via slicing).
    overlay_pos: usize,
    /// Exclusive end of this cursor's overlay window. Ops at or beyond this
    /// are outside the cursor's key range and never consumed.
    overlay_end: usize,
    /// Exclusive end position in overlay_ops for the current leaf.
    /// Ops beyond this belong to a later leaf and must not be consumed.
    leaf_overlay_end: usize,
    /// Time bound for overlay ops (only emit ops with t <= to_t).
    to_t: i64,
    /// Optional fuel tracker. When set, charges one index touch per leaflet returned.
    tracker: Option<Tracker>,
    /// Key-range bounds for range cursors (`None` for full scans). Used to
    /// seek to the first in-range leaflet of each leaf and to early-break
    /// once past the range, instead of walking every directory entry.
    range_min: Option<RunRecordV2>,
    range_max: Option<RunRecordV2>,
    /// Sorted lead keys a batched probe wants; leaflets whose directory key
    /// range holds none of them are skipped. See [`Self::set_wanted_keys`].
    wanted_keys: Option<Arc<[u64]>>,
    /// A pooled secondary order's delta events, folded into the overlay ops
    /// on the first `next_batch` (once the caller has set novelty and `to_t`).
    pending_delta: Option<Arc<[OverlayOp]>>,
}

/// The delta a cursor over `order` of `store` merges: a pooled secondary
/// order's events beyond its branch, if any.
fn pending_delta(store: &BinaryIndexStore, order: RunSortOrder) -> Option<Arc<[OverlayOp]>> {
    if !order.is_pooled() || order == RunSortOrder::Gspo {
        return None;
    }
    store
        .pool_delta(order)
        .filter(|events| !events.is_empty())
        .cloned()
}

/// State for a leaf that's been opened via `LeafHandle`.
struct OpenLeaf {
    handle: Box<dyn super::leaf_access::LeafHandle>,
}

impl BinaryCursor {
    /// Create a new cursor over a range of leaves in a branch manifest.
    pub fn new(
        store: Arc<BinaryIndexStore>,
        order: RunSortOrder,
        branch: Arc<BranchManifest>,
        min_key: &crate::format::run_record_v2::RunRecordV2,
        max_key: &crate::format::run_record_v2::RunRecordV2,
        filter: BinaryFilter,
        projection: ColumnProjection,
    ) -> Self {
        let cmp = cmp_v2_for_order(order);
        let leaf_range = branch.find_leaves_in_range(min_key, max_key, cmp);
        let pending_delta = pending_delta(&store, order);
        Self {
            pending_delta,
            store,
            order,
            branch,
            leaf_range: leaf_range.clone(),
            current_leaf_idx: leaf_range.start,
            filter,
            projection,
            current_leaf: None,
            current_leaflet_idx: 0,
            // Don't mark exhausted when leaf_range is empty — overlay-only path
            // may still have ops to emit.
            exhausted: false,
            overlay_ops: empty_overlay_ops(),
            overlay_pos: 0,
            overlay_end: 0,
            leaf_overlay_end: 0,
            to_t: i64::MAX,
            tracker: None,
            range_min: Some(*min_key),
            range_max: Some(*max_key),
            wanted_keys: None,
        }
    }

    /// Create a cursor that scans ALL leaves in the branch.
    pub fn scan_all(
        store: Arc<BinaryIndexStore>,
        order: RunSortOrder,
        branch: Arc<BranchManifest>,
        filter: BinaryFilter,
        projection: ColumnProjection,
    ) -> Self {
        let leaf_count = branch.leaves.len();
        let pending_delta = pending_delta(&store, order);
        Self {
            pending_delta,
            store,
            order,
            branch,
            leaf_range: 0..leaf_count,
            current_leaf_idx: 0,
            filter,
            projection,
            current_leaf: None,
            current_leaflet_idx: 0,
            exhausted: false,
            overlay_ops: empty_overlay_ops(),
            overlay_pos: 0,
            overlay_end: 0,
            leaf_overlay_end: 0,
            to_t: i64::MAX,
            tracker: None,
            range_min: None,
            range_max: None,
            wanted_keys: None,
        }
    }

    /// The number of leaves this cursor routes: those its key range can
    /// reach, each opened as the cursor passes it.
    pub fn leaf_count(&self) -> usize {
        self.leaf_range.len()
    }

    /// Restrict a batched probe to leaflets that can hold one of `keys`
    /// (sorted, deduplicated), by [`crate::format::leaf::LeafletDirEntryV3::may_hold_keys`] under
    /// the filter's predicate. A gap between wanted keys then costs a directory-key
    /// compare per leaflet instead of a decode or cache probe, which keeps
    /// gap-tolerant chunking cheap however fine the leaflets are.
    pub fn set_wanted_keys(&mut self, keys: Arc<[u64]>) {
        debug_assert!(keys.windows(2).all(|w| w[0] < w[1]));
        self.wanted_keys = Some(keys);
    }

    /// Attach a fuel tracker. Charges one index touch
    /// (`schedule::INDEX_TOUCH_MICRO_FUEL`) per leaflet returned by
    /// `next_batch` (regardless of cache hit/miss).
    pub fn with_tracker(mut self, tracker: Tracker) -> Self {
        if tracker.is_enabled() {
            self.tracker = Some(tracker);
        }
        self
    }

    /// Set overlay ops.
    ///
    /// **Contract:** ops must be pre-sorted by this cursor's sort order AND
    /// assert/retract lifecycles must be resolved (at most one op per fact key).
    /// Use [`sort_overlay_ops`] then [`resolve_overlay_ops`] before calling.
    ///
    /// Takes `Arc<[OverlayOp]>` so callers holding cached translated ops share
    /// them across cursors without copying; `Vec<OverlayOp>` converts via
    /// `.into()`.
    pub fn set_overlay_ops(&mut self, ops: Arc<[OverlayOp]>) {
        let len = ops.len();
        self.set_overlay_ops_window(ops, 0, len);
    }

    /// Set overlay ops from a shared, pre-translated slice.
    ///
    /// Alias of [`Self::set_overlay_ops`], kept for callers predating the
    /// signature unification.
    pub fn set_overlay_ops_shared(&mut self, ops: Arc<[OverlayOp]>) {
        self.set_overlay_ops(ops);
    }

    /// Set overlay ops from a shared slice, consuming only `[start, end)`.
    ///
    /// Same contract as [`Self::set_overlay_ops`]. Use with
    /// [`overlay_window_for_range`](crate::read::types::overlay_window_for_range)
    /// so a range-bounded cursor carries only the ops that can intersect its
    /// key range: ops outside the window cost an O(overlay) merge walk per
    /// cursor and defeat leaflet pre-skips.
    pub fn set_overlay_ops_window(&mut self, ops: Arc<[OverlayOp]>, start: usize, end: usize) {
        debug_assert!(start <= end && end <= ops.len());
        debug_assert!(
            ops[start..end]
                .windows(2)
                .all(|w| w[0].fact_key() != w[1].fact_key()),
            "overlay ops contain duplicate fact keys — caller must resolve \
             assert/retract lifecycles via resolve_overlay_ops() before set_overlay_ops()"
        );
        // `merge_overlay_into_batch` compares each base row against overlay ops
        // on the FULL V3 identity (s_id, p_id, o_type, o_key, o_i). A leaflet
        // an op falls in decodes every column (`leaflet_decode_set`), cached or
        // not, so the projection need not carry the identity: a scan that reads
        // no list places decodes none where no novelty merges.
        self.overlay_ops = ops;
        self.overlay_pos = start;
        self.overlay_end = end;
        self.leaf_overlay_end = end; // default: all window ops visible (refined per-leaf)
    }

    /// Set the time bound for overlay ops.
    pub fn set_to_t(&mut self, to_t: i64) {
        self.to_t = to_t;
    }

    /// Whether overlay ops remain for the current leaf.
    fn has_overlay(&self) -> bool {
        self.overlay_pos < self.leaf_overlay_end
    }

    /// Whether time-travel replay is needed (to_t < index_t).
    fn need_replay(&self) -> bool {
        self.to_t < self.store.max_t()
    }

    /// Columns to decode for the current leaflet (projection-aware).
    ///
    /// Trusts the cursor's `projection` (which already carries output + internal
    /// filter/order columns, exactly as the no-cache decode path consumes it),
    /// but widens it defensively so a narrowed decode can never starve a
    /// downstream read:
    /// - `has_ov`: the overlay merge reads every base column → decode ALL.
    /// - non-empty filter: `filter_batch` reads s/p/o_type/o_key (mostly
    ///   `Const`/absent, so free to include), and `o_i` when the filter tests
    ///   it — a leaflet of a property holding lists stores one per row.
    /// - `need_replay`: leaflet replay reads `t`, and `o_i`, matching rows to
    ///   history on the full fact identity.
    ///
    /// For a plain current-time scan this drops `t` (and any other unprojected
    /// column), so its `Block` is neither decoded nor allocated. The leaflet
    /// cache keys on the leaflet alone and widens an entry that lacks a
    /// requested column, so a narrow read shares the entry a wider one fills.
    fn leaflet_decode_set(&self, has_ov: bool) -> ColumnSet {
        if has_ov {
            return ColumnSet::ALL;
        }
        let mut set = self.projection.effective();
        if !self.filter.is_empty() {
            set = set.union(self.filter.columns());
        }
        if self.need_replay() {
            set.insert(ColumnId::T);
            set.insert(ColumnId::OI);
        }
        set
    }

    /// Whether any overlay ops remain globally (for overlay-only path).
    fn has_any_overlay(&self) -> bool {
        self.overlay_pos < self.overlay_end
    }

    /// Slice overlay ops for the leaf at `leaf_idx` using branch manifest keys.
    /// Sets `overlay_pos` and `leaf_overlay_end` for this leaf.
    fn slice_overlay_for_leaf(&mut self, leaf_idx: usize) {
        let ops = &self.overlay_ops[self.overlay_pos..self.overlay_end];
        if ops.is_empty() {
            self.leaf_overlay_end = self.overlay_pos;
            return;
        }

        // overlay_pos already excludes every consumed op. Keep all remaining
        // ops before this leaf too: one may sort into the gap after the
        // preceding leaf's last leaflet and before this leaf's first key.
        // Advancing to first_key would silently discard that novelty row.
        let end = match self.branch.leaves.get(leaf_idx + 1) {
            Some(next) => ops.partition_point(|op| {
                cmp_overlay_vs_record(op, &next.first_key, self.order).is_lt()
            }),
            None => ops.len(),
        };
        self.leaf_overlay_end = self.overlay_pos + end;
    }

    /// After a leaf-open failure in residency mode, record a bounded
    /// read-ahead window of routed leaves (and sidecars, when replaying) that
    /// are not yet resident into the store's miss register, so the retry
    /// frame fetches them in one concurrent round (see
    /// [`crate::read::need_fetch::RetryBudget`]).
    ///
    /// The window is bounded rather than "the whole remaining routed set" for
    /// two reasons. Correctness: a resident tier with a byte budget evicts,
    /// and registering every remaining leaf made each retry round re-fetch a
    /// tail the tier had just evicted — `newly_resident > 0` every round while
    /// the cursor never advanced, a livelock the round cap alone stopped
    /// (thousands of wasted fetches first). Cost: a `LIMIT`-shaped scan that
    /// reads one leaf and stops should not pull the whole predicate run over
    /// the network first — the consumer stops calling `next_batch`, so only
    /// the first window is ever fetched. `RetryBudget::after_error` closes the
    /// residual pathological case (a tier smaller than one window) by gating
    /// progress on the blocking object, so this bound is a read-ahead/latency
    /// knob, not the termination guarantee.
    #[cfg(any(target_arch = "wasm32", feature = "residency"))]
    fn register_remaining_wants(&self, from_leaf_idx: usize) {
        use crate::read::need_fetch::FetchKind;
        // Read-ahead width: enough to amortize round latency at the fetch
        // concurrency (`DEFAULT_FETCH_WIDTH` = 8), bounded so one miss never
        // fetches an unbounded routed run.
        const PREFETCH_WINDOW: usize = 32;
        let Some(cs) = self.store.content_store() else {
            return;
        };
        let Some(register) = cs.miss_register() else {
            return;
        };
        let window_end = from_leaf_idx
            .saturating_add(PREFETCH_WINDOW)
            .min(self.leaf_range.end);
        for entry in &self.branch.leaves[from_leaf_idx..window_end] {
            if !super::need_fetch::is_resident(cs.as_ref(), &entry.leaf_cid) {
                register.record(&entry.leaf_cid, FetchKind::IndexLeaf);
            }
            if self.need_replay() {
                if let Some(sc_cid) = &entry.sidecar_cid {
                    if !super::need_fetch::is_resident(cs.as_ref(), sc_cid) {
                        register.record(sc_cid, FetchKind::HistorySidecar);
                    }
                }
            }
        }
    }

    /// Advance to the next non-empty leaflet and return its `ColumnBatch`.
    ///
    /// Returns `None` when all leaflets in all leaves are exhausted
    /// (and overlay-only ops have been emitted).
    pub fn next_batch(&mut self) -> io::Result<Option<ColumnBatch>> {
        if self.pending_delta.is_some() {
            self.fold_in_delta();
        }
        loop {
            if self.exhausted {
                return Ok(None);
            }

            // If we have an open leaf, try the next leaflet in it.
            // We take the leaf temporarily to avoid borrow conflicts with &mut self.
            if let Some(leaf) = self.current_leaf.take() {
                while self.current_leaflet_idx < leaf.handle.dir().entries.len() {
                    let entry = &leaf.handle.dir().entries[self.current_leaflet_idx];
                    self.current_leaflet_idx += 1;

                    // Pre-skip by directory metadata (only when no overlay —
                    // overlay merge may add rows to otherwise-skippable leaflets).
                    // Overlay rules apply to this leaflet only when the next
                    // unconsumed op sorts at or before its last key; later ops
                    // are handled by later leaflets (or the overlay-only tail),
                    // so the pure-base pre-skips below remain valid here.
                    let has_ov = self.has_overlay() && {
                        let leaflet_last_key: RunRecordV2 =
                            read_ordered_key_v2(self.order, &entry.last_key);
                        cmp_overlay_vs_record(
                            &self.overlay_ops[self.overlay_pos],
                            &leaflet_last_key,
                            self.order,
                        ) != std::cmp::Ordering::Greater
                    };
                    // Range early-break: leaflets are key-ordered, so once a
                    // leaflet starts past `range_max` no later leaflet in this
                    // leaf can match. Only valid when no overlay op is pending
                    // for this leaflet (those must drain through the merge or
                    // the overlay-only tail) and no time-travel replay could
                    // resurrect rows outside the current key bounds.
                    if !has_ov && !self.need_replay() {
                        if let Some(max_key) = &self.range_max {
                            let first = read_ordered_key_v2(self.order, &entry.first_key);
                            if cmp_v2_for_order(self.order)(&first, max_key)
                                == std::cmp::Ordering::Greater
                            {
                                break;
                            }
                        }
                    }
                    let needs_history_replay =
                        entry.replays_history(self.need_replay().then_some(self.to_t));
                    // Replay can restore rows of a type the leaflet's live rows
                    // no longer hold, so the type constant only skips without it.
                    if !has_ov
                        && self.filter.skip_leaflet(
                            entry.p_const,
                            entry.o_type_const_for(needs_history_replay),
                        )
                    {
                        continue;
                    }
                    // An empty-after-retract leaflet (`row_count == 0`) is preserved
                    // by the indexer with its history sidecar segment so time-travel
                    // can recover fully-retracted facts. Don't pre-skip it when we
                    // need replay and the sidecar carries events past `to_t`.
                    if entry.row_count == 0 && !has_ov && !needs_history_replay {
                        continue;
                    }

                    // Key-range pre-skip: drop leaflets whose [first_key, last_key]
                    // provably cannot contain a row matching the filter's bound
                    // order-leading prefix, before paying any decode + per-row
                    // filter. Same safety guards as the metadata skip above
                    // (no overlay merge; no time-travel history replay).
                    if !has_ov
                        && !needs_history_replay
                        && self.filter.leaflet_out_of_range(
                            self.order,
                            &entry.first_key,
                            &entry.last_key,
                        )
                    {
                        continue;
                    }
                    if !has_ov
                        && !needs_history_replay
                        && self.wanted_keys.as_ref().is_some_and(|keys| {
                            !entry.may_hold_keys(self.order, self.filter.p_id, keys)
                        })
                    {
                        continue;
                    }

                    // The leaflet's fallible reads (column load + history
                    // sidecar), isolated so a failure rewinds: the leaflet
                    // index steps back and the leaf is restored, leaving the
                    // cursor re-enterable — the next `next_batch` call retries
                    // this same leaflet (transient I/O, wasm NeedFetch miss)
                    // instead of dropping it and the rest of the leaf.
                    let load_result = (|| -> io::Result<ColumnBatch> {
                        // Load columns via LeafHandle (cached when LeafletCache is available).
                        let mut batch = if entry.row_count > 0 {
                            let leaflet_idx = self.current_leaflet_idx - 1;
                            let decode_set = self.leaflet_decode_set(has_ov);
                            if let Some(cache) = self.store.leaflet_cache() {
                                load_columns_cached_via_handle(
                                    leaf.handle.as_ref(),
                                    cache,
                                    super::column_loader::LeafletDecodeSpec {
                                        leaf_id: leaf.handle.leaf_id(),
                                        leaflet_idx: u32::try_from(leaflet_idx).map_err(|_| {
                                            std::io::Error::other(format!(
                                                "leaflet index {leaflet_idx} exceeds u32::MAX"
                                            ))
                                        })?,
                                        order: self.order,
                                        decode_set,
                                    },
                                )?
                            } else {
                                let proj = ColumnProjection {
                                    output: decode_set,
                                    internal: ColumnSet::EMPTY,
                                };
                                leaf.handle.load_columns(leaflet_idx, &proj, self.order)?
                            }
                        } else {
                            ColumnBatch::empty()
                        };

                        // Row-level filter, before any replay. It tests only what
                        // identifies a fact, which is also what replay matches rows to
                        // history on, so filtering both sides first leaves the rows that
                        // filtering the replayed leaflet would. Replay hashes every row
                        // it is given: without this, a point read below the index `t`
                        // hashes a whole leaflet to return one row.
                        if !self.filter.is_empty() && !batch.is_empty() {
                            batch = filter_batch(&self.filter, &batch, self.order);
                        }

                        // Time-travel replay: if to_t < index_t, reconstruct leaflet state
                        // at to_t using the history sidecar.
                        if self.need_replay() {
                            // Quick-skip: if this leaflet's history doesn't extend past to_t,
                            // and no base rows have t > to_t, replay is unnecessary.
                            let to_t_u32 = u32::try_from(self.to_t).unwrap_or(u32::MAX);
                            let needs_leaflet_replay = entry.history_max_t > to_t_u32
                                || batch_has_rows_above_t(&batch, to_t_u32);

                            if needs_leaflet_replay {
                                // An encoded sidecar segment can contain no events, and a
                                // leaflet can have no segment. Base assertions newer than
                                // `to_t` still need to be undone in either case.
                                let mut history = if entry.history_len > 0 {
                                    leaf.handle
                                        .load_sidecar_segment(self.current_leaflet_idx - 1)?
                                } else {
                                    Vec::new()
                                };
                                if !self.filter.is_empty() {
                                    history.retain(|e| self.filter.matches_event(e));
                                }
                                if let Some(replayed) =
                                    replay_leaflet(&batch, &history, self.to_t, self.order)
                                {
                                    batch = replayed;
                                }
                            }
                        }
                        Ok(batch)
                    })();
                    let batch = match load_result {
                        Ok(batch) => batch,
                        Err(err) => {
                            self.current_leaflet_idx -= 1;
                            self.current_leaf = Some(leaf);
                            return Err(err);
                        }
                    };

                    // Apply overlay merge if we have overlay ops.
                    let batch = if has_ov {
                        // Drain overlay ops only up to this leaflet's key range.
                        // Draining past the leaflet boundary can emit an overlay assert
                        // before the base row appears in a later leaflet, yielding duplicates.
                        let leaflet_last_key: RunRecordV2 =
                            read_ordered_key_v2(self.order, &entry.last_key);
                        self.merge_overlay_into_batch(batch, &leaflet_last_key)
                    } else {
                        batch
                    };

                    if batch.is_empty() {
                        continue;
                    }

                    // Charge one index touch per leaflet returned (per-touch,
                    // regardless of cache state). Caller can downcast the
                    // io::Error to recover the original FuelExceededError.
                    if let Some(tracker) = &self.tracker {
                        if let Err(e) = tracker.consume_fuel(
                            fluree_db_core::tracking::schedule::INDEX_TOUCH_MICRO_FUEL,
                        ) {
                            return Err(io::Error::other(e));
                        }
                    }

                    // Put the leaf back before returning.
                    self.current_leaf = Some(leaf);
                    return Ok(Some(batch));
                }
                // Exhausted all leaflets in this leaf — drop it (already taken).
            }

            // Open the next leaf.
            if self.current_leaf_idx >= self.leaf_range.end {
                // All indexed leaves exhausted. Try overlay-only path.
                // Reset leaf_overlay_end to cover all remaining window ops.
                self.leaf_overlay_end = self.overlay_end;
                if self.has_any_overlay() {
                    let batch = self.emit_overlay_only();
                    self.exhausted = true;
                    if !batch.is_empty() {
                        return Ok(Some(batch));
                    }
                }
                self.exhausted = true;
                return Ok(None);
            }

            let leaf_idx = self.current_leaf_idx;
            let leaf_cid = self.branch.leaves[leaf_idx].leaf_cid.clone();
            let sidecar_cid = self.branch.leaves[leaf_idx].sidecar_cid.clone();

            // Open leaf via LeafHandle (auto-selects local vs range-read path).
            // Fallible — must run BEFORE any cursor-state advance (leaf index,
            // overlay slicing) so a failed open (transient I/O, wasm NeedFetch
            // miss) leaves the cursor re-enterable: the next `next_batch` call
            // retries this same leaf instead of silently skipping it.
            let handle = match self.store.open_leaf_handle(
                &leaf_cid,
                sidecar_cid.as_ref(),
                self.need_replay(),
            ) {
                Ok(handle) => handle,
                Err(err) => {
                    // A residency miss on this leaf means the next routed
                    // leaves are likely missing too: record a bounded
                    // read-ahead window so one retry round fetches several
                    // objects instead of one per round (bound explained on
                    // `register_remaining_wants`).
                    #[cfg(any(target_arch = "wasm32", feature = "residency"))]
                    self.register_remaining_wants(leaf_idx);
                    return Err(err);
                }
            };
            self.current_leaf_idx += 1;

            // Slice overlay ops for this leaf (binary search on branch keys).
            if self.has_any_overlay() {
                self.slice_overlay_for_leaf(leaf_idx);
            }

            // Range seek: skip directory entries wholly before `range_min`
            // instead of walking them one by one. Safe only when no replay
            // could resurrect rows outside current key bounds and no pending
            // overlay op sorts into the skipped span (window ops are >=
            // range_min, and skipped leaflets end below it).
            let mut start_leaflet = 0;
            if !self.need_replay() {
                if let Some(min_key) = &self.range_min {
                    let cmp = cmp_v2_for_order(self.order);
                    start_leaflet = handle.dir().entries.partition_point(|e| {
                        cmp(&read_ordered_key_v2(self.order, &e.last_key), min_key)
                            == std::cmp::Ordering::Less
                    });
                }
            }

            self.current_leaf = Some(OpenLeaf { handle });
            self.current_leaflet_idx = start_leaflet;
        }
    }

    /// Fold the pooled delta's events in this cursor's range, resolved at
    /// `to_t`, under the overlay ops the caller set (newer, so they win).
    fn fold_in_delta(&mut self) {
        let Some(delta) = self.pending_delta.take() else {
            return;
        };
        let (start, end) = match (&self.range_min, &self.range_max) {
            (Some(min), Some(max)) => {
                crate::read::types::overlay_window_for_range(&delta, min, max, self.order)
            }
            _ => (0, delta.len()),
        };
        let mut resolved = crate::read::types::resolve_events_at(&delta[start..end], self.to_t);
        resolved.retain(|op| self.filter.matches_graph(op.g_id));
        if resolved.is_empty() {
            return;
        }
        let combined = crate::read::types::merge_resolved_ops(
            &resolved,
            &self.overlay_ops[self.overlay_pos..self.overlay_end],
            self.order,
        );
        self.overlay_end = combined.len();
        self.overlay_ops = combined.into();
        self.overlay_pos = 0;
        self.leaf_overlay_end = self.overlay_end;
    }

    // ========================================================================
    // Overlay merge
    // ========================================================================

    /// Two-pointer merge of a base batch with overlay ops at the current position.
    ///
    /// Consumes overlay ops that fall within this batch's sort-order range.
    /// Returns a new batch with merged rows.
    fn merge_overlay_into_batch(
        &mut self,
        base: ColumnBatch,
        leaflet_last_key: &RunRecordV2,
    ) -> ColumnBatch {
        let order = self.order;
        let to_t = self.to_t;
        let pooled = order.is_pooled();
        let mut out = OutRows::new(pooled);

        let mut ri = 0usize;
        let row_count = base.row_count;

        let ov_end = self.leaf_overlay_end;

        while ri < row_count || self.overlay_pos < ov_end {
            // Determine which side to advance.
            if ri >= row_count {
                // Rows exhausted — drain overlay asserts that sort within this leaflet's key range.
                if self.overlay_pos >= ov_end {
                    break;
                }
                let ov = &self.overlay_ops[self.overlay_pos];

                // Stop if the overlay op sorts AFTER this leaflet.
                if cmp_overlay_vs_record(ov, leaflet_last_key, order) == std::cmp::Ordering::Greater
                {
                    break;
                }

                if ov.op && ov.t <= to_t && self.filter_overlay(ov) {
                    out.push_overlay(ov);
                }
                self.overlay_pos += 1;
                continue;
            }

            if self.overlay_pos >= ov_end {
                // Overlay exhausted for this leaf — drain remaining rows.
                out.push_row(&base, ri);
                ri += 1;
                continue;
            }

            // Both sides have elements — compare.
            let ov = &self.overlay_ops[self.overlay_pos];
            let r_s = base.s_id.get(ri);
            let r_p = base.p_id.get_or(ri, 0);
            let r_ot = base.o_type.get_or(ri, 0);
            let r_ok = base.o_key.get(ri);
            let r_oi = base.o_i.get_or(ri, LIST_INDEX_NONE);
            // Only the pooled tree has a graph column to compare.
            let r_g = if pooled { base.g_id.get_or(ri, 0) } else { 0 };

            match cmp_row_vs_overlay(r_s, r_p, r_ot, r_ok, r_oi, r_g, ov, order) {
                std::cmp::Ordering::Less => {
                    // Row sorts before overlay → emit row.
                    out.push_row(&base, ri);
                    ri += 1;
                }
                std::cmp::Ordering::Greater => {
                    // Overlay sorts before row → emit assert, skip retract.
                    if ov.op && ov.t <= to_t && self.filter_overlay(ov) {
                        out.push_overlay(ov);
                    }
                    self.overlay_pos += 1;
                }
                std::cmp::Ordering::Equal => {
                    // Same sort position — check full identity (the five fact
                    // fields, plus the graph in the pooled tree).
                    let same_identity = r_s == ov.s_id
                        && r_p == ov.p_id
                        && r_ot == ov.o_type
                        && r_ok == ov.o_key
                        && r_oi == ov.o_i
                        && (!pooled || r_g == ov.g_id);

                    if same_identity {
                        // Same fact: assert → overlay replaces row; retract → omit row.
                        if ov.op && ov.t <= to_t && self.filter_overlay(ov) {
                            out.push_overlay(ov);
                        }
                        // Both consumed.
                        ri += 1;
                        self.overlay_pos += 1;
                    } else {
                        // Sort-position tie but different identity — emit row, retry overlay.
                        out.push_row(&base, ri);
                        ri += 1;
                    }
                }
            }
        }

        out.into_batch()
    }

    /// Emit remaining overlay ops as a batch (overlay-only path).
    ///
    /// Called when all indexed leaves are exhausted but overlay ops remain.
    /// These represent facts that exist only in novelty (e.g., new subjects).
    fn emit_overlay_only(&mut self) -> ColumnBatch {
        let mut out = OutRows::new(self.order.is_pooled());

        while self.overlay_pos < self.overlay_end {
            let ov = &self.overlay_ops[self.overlay_pos];
            self.overlay_pos += 1;

            if !ov.op || ov.t > self.to_t {
                continue;
            }
            if !self.filter_overlay(ov) {
                continue;
            }

            out.push_overlay(ov);
        }

        out.into_batch()
    }

    /// Check if an overlay op passes the current filter.
    #[inline]
    fn filter_overlay(&self, ov: &OverlayOp) -> bool {
        self.filter
            .matches(ov.s_id, ov.p_id, ov.o_type, ov.o_key, ov.o_i)
            && self.filter.matches_graph(ov.g_id)
    }
}

// ============================================================================
// Helpers
// ============================================================================

/// Rows of a merged output batch, column by column. The graph column is kept
/// only for pooled orders.
struct OutRows {
    s_id: Vec<u64>,
    o_key: Vec<u64>,
    p_id: Vec<u32>,
    o_type: Vec<u16>,
    o_i: Vec<u64>,
    t: Vec<u32>,
    g_id: Option<Vec<fluree_db_core::GraphId>>,
}

impl OutRows {
    fn new(pooled: bool) -> Self {
        Self {
            s_id: Vec::new(),
            o_key: Vec::new(),
            p_id: Vec::new(),
            o_type: Vec::new(),
            o_i: Vec::new(),
            t: Vec::new(),
            g_id: pooled.then(Vec::new),
        }
    }

    fn push_row(&mut self, batch: &ColumnBatch, i: usize) {
        self.s_id.push(batch.s_id.get(i));
        self.o_key.push(batch.o_key.get(i));
        self.p_id.push(batch.p_id.get_or(i, 0));
        self.o_type.push(batch.o_type.get_or(i, 0));
        self.o_i.push(batch.o_i.get_or(i, LIST_INDEX_NONE));
        self.t.push(batch.t.get_or(i, 0));
        if let Some(g) = &mut self.g_id {
            g.push(batch.g_id.get_or(i, 0));
        }
    }

    fn push_overlay(&mut self, ov: &OverlayOp) {
        self.s_id.push(ov.s_id);
        self.o_key.push(ov.o_key);
        self.p_id.push(ov.p_id);
        self.o_type.push(ov.o_type);
        self.o_i.push(ov.o_i);
        self.t.push(u32::try_from(ov.t.max(0)).unwrap_or_else(|_| {
            tracing::warn!(overlay_t = ov.t, "overlay t does not fit u32, clamping");
            u32::MAX
        }));
        if let Some(g) = &mut self.g_id {
            g.push(ov.g_id);
        }
    }

    fn into_batch(self) -> ColumnBatch {
        ColumnBatch {
            row_count: self.s_id.len(),
            s_id: ColumnData::Block(self.s_id.into()),
            o_key: ColumnData::Block(self.o_key.into()),
            p_id: ColumnData::Block(self.p_id.into()),
            o_type: ColumnData::Block(self.o_type.into()),
            o_i: ColumnData::Block(self.o_i.into()),
            t: ColumnData::Block(self.t.into()),
            g_id: match self.g_id {
                Some(g) => ColumnData::Block(g.into()),
                None => ColumnData::AbsentDefault,
            },
        }
    }
}

// ============================================================================
// Filtering
// ============================================================================

/// Apply the filter to a batch, returning only matching rows.
/// Returns the batch unchanged if all rows match (avoids copy).
fn filter_batch(filter: &BinaryFilter, batch: &ColumnBatch, order: RunSortOrder) -> ColumnBatch {
    // Within-leaflet seek: leaflet rows are sorted by the order's key, so when
    // the leading sort column is bound to a single value we binary-search its
    // contiguous row range instead of scanning every row. This is the common
    // bound-subject SPOT point read — a large leaflet with ~5 target rows. Rows
    // outside the range have a different leading value, so they can't match a
    // filter that pins it — the output is identical to a full scan.
    let (start, end) = leading_bound_range(filter, batch, order);
    // Only a scan of one pooled graph filters on the graph column.
    let check_graph = filter.g_id.is_some();
    let mut matching: Vec<usize> = Vec::new();
    for i in start..end {
        let s_id = batch.s_id.get(i); // always present
        let o_key = batch.o_key.get(i); // always present
        let p_id = batch.p_id.get_or(i, 0);
        let o_type = batch.o_type.get_or(i, 0);
        let o_i = batch.o_i.get_or(i, LIST_INDEX_NONE);
        if filter.matches(s_id, p_id, o_type, o_key, o_i)
            && (!check_graph || filter.matches_graph(batch.g_id.get_or(i, 0)))
        {
            matching.push(i);
        }
    }

    // Fast path only when nothing was skipped and everything matched.
    if matching.len() == batch.row_count {
        return batch.clone();
    }

    gather_batch(batch, &matching)
}

/// Binary-search the contiguous `[start, end)` row range matching every
/// *prefix* of the order's sort-key columns that the filter binds,
/// cascading: within the rows equal on key column k, rows are sorted by
/// key column k+1, so each bound column narrows by two more
/// `partition_point`s. The cascade stops at the first unbound (or
/// unsearchable) column — rows outside the returned range differ from a
/// bound prefix column, so they can't match the filter; the output is
/// identical to a full scan. This is what keeps point probes (bound
/// subject on SPOT, bound ref object on OPST, bound value on POST)
/// leaflet-size-independent.
fn leading_bound_range(
    filter: &BinaryFilter,
    batch: &ColumnBatch,
    order: RunSortOrder,
) -> (usize, usize) {
    let full = (0usize, batch.row_count);
    match order {
        // GSPO: (g_id, s_id, p_id, o_type, o_key)
        RunSortOrder::Gspo => cascade(full, &batch.g_id, filter.g_id)
            .and_then(|r| cascade(r, &batch.s_id, filter.s_id))
            .and_then(|r| cascade(r, &batch.p_id, filter.p_id))
            .and_then(|r| cascade(r, &batch.o_type, filter.o_type))
            .and_then(|r| cascade(r, &batch.o_key, filter.o_key))
            .into_range(),
        // SPOT: (s_id, p_id, o_type, o_key)
        RunSortOrder::Spot | RunSortOrder::SpotG => cascade(full, &batch.s_id, filter.s_id)
            .and_then(|r| cascade(r, &batch.p_id, filter.p_id))
            .and_then(|r| cascade(r, &batch.o_type, filter.o_type))
            .and_then(|r| cascade(r, &batch.o_key, filter.o_key))
            .into_range(),
        // PSOT: (p_id, s_id, o_type, o_key)
        RunSortOrder::Psot | RunSortOrder::PsotG => cascade(full, &batch.p_id, filter.p_id)
            .and_then(|r| cascade(r, &batch.s_id, filter.s_id))
            .and_then(|r| cascade(r, &batch.o_type, filter.o_type))
            .and_then(|r| cascade(r, &batch.o_key, filter.o_key))
            .into_range(),
        // POST: (p_id, o_type, o_key, o_i, s_id)
        RunSortOrder::Post | RunSortOrder::PostG => cascade(full, &batch.p_id, filter.p_id)
            .and_then(|r| cascade(r, &batch.o_type, filter.o_type))
            .and_then(|r| cascade(r, &batch.o_key, filter.o_key))
            .into_range(),
        // OPST: (o_type, o_key, o_i, p_id, s_id)
        RunSortOrder::Opst | RunSortOrder::OpstG => cascade(full, &batch.o_type, filter.o_type)
            .and_then(|r| cascade(r, &batch.o_key, filter.o_key))
            .into_range(),
    }
}

/// One step of the bound-prefix cascade. `Narrowed(range)` continues to the
/// next key column; `Stop(range)` ends the cascade (unbound column, or a
/// column representation we can't binary-search) with the range found so far.
enum Cascade {
    Narrowed((usize, usize)),
    Stop((usize, usize)),
}

impl Cascade {
    fn and_then(self, f: impl FnOnce((usize, usize)) -> Cascade) -> Cascade {
        match self {
            Cascade::Narrowed(r) => f(r),
            Cascade::Stop(r) => Cascade::Stop(r),
        }
    }

    fn into_range(self) -> (usize, usize) {
        match self {
            Cascade::Narrowed(r) | Cascade::Stop(r) => r,
        }
    }
}

fn cascade<T: Copy + Ord>(range: (usize, usize), col: &ColumnData<T>, bound: Option<T>) -> Cascade {
    let Some(v) = bound else {
        return Cascade::Stop(range);
    };
    match col {
        ColumnData::Block(arr) => {
            let (lo, hi) = range;
            let window = &arr[lo..hi];
            let start = lo + window.partition_point(|&x| x < v);
            let end = lo + window.partition_point(|&x| x <= v);
            Cascade::Narrowed((start, end))
        }
        // A constant column: every row carries the same value, so the range
        // either stays as-is (still sorted by the next key column) or is
        // provably empty.
        ColumnData::Const(c) if *c == v => Cascade::Narrowed(range),
        ColumnData::Const(_) => Cascade::Narrowed((range.0, range.0)),
        ColumnData::AbsentDefault => Cascade::Stop(range),
    }
}

/// Gather rows at the given indices from a batch into a new batch.
fn gather_batch(src: &ColumnBatch, indices: &[usize]) -> ColumnBatch {
    ColumnBatch {
        row_count: indices.len(),
        s_id: gather_column(&src.s_id, indices),
        o_key: gather_column(&src.o_key, indices),
        p_id: gather_column(&src.p_id, indices),
        o_type: gather_column(&src.o_type, indices),
        o_i: gather_column(&src.o_i, indices),
        t: gather_column(&src.t, indices),
        g_id: gather_column(&src.g_id, indices),
    }
}

fn gather_column<T: Copy>(col: &ColumnData<T>, indices: &[usize]) -> ColumnData<T> {
    match col {
        ColumnData::Block(arr) => {
            let gathered: Vec<T> = indices.iter().map(|&i| arr[i]).collect();
            ColumnData::Block(gathered.into())
        }
        ColumnData::Const(v) => ColumnData::Const(*v),
        ColumnData::AbsentDefault => ColumnData::AbsentDefault,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::run_record::RunSortOrder;
    use crate::format::run_record_v2::RunRecordV2;
    use crate::read::types::OverlayOp;
    use fluree_db_core::subject_id::SubjectId;

    fn make_op(s_id: u64, p_id: u32) -> OverlayOp {
        OverlayOp {
            s_id,
            p_id,
            o_type: 0,
            o_key: 0,
            o_i: LIST_INDEX_NONE,
            t: 1,
            op: true,
            g_id: 0,
        }
    }

    fn make_key(s_id: u64, p_id: u32) -> RunRecordV2 {
        RunRecordV2 {
            s_id: SubjectId(s_id),
            o_key: 0,
            p_id,
            t: 0,
            o_i: 0,
            o_type: 0,
            g_id: 0,
        }
    }

    /// An assertion between two leaves was left unconsumed by the first
    /// leaf, then skipped when the next leaf sliced at its first key.
    /// Include before/between/after rows, a missing retraction, and ops on
    /// the next leaf's boundaries to catch both loss and double emission.
    #[test]
    fn overlay_rows_between_leaves_are_emitted_once() {
        use crate::format::branch::{BranchManifest, LeafEntry};
        use crate::format::leaf::LeafWriter;
        use crate::read::binary_index_store::tests::empty_store;
        use fluree_db_core::{ContentKind, ContentStore, MemoryContentStore};

        for order in [
            RunSortOrder::Spot,
            RunSortOrder::Psot,
            RunSortOrder::Post,
            RunSortOrder::Opst,
        ] {
            let mem = MemoryContentStore::new();
            let mut leaves = Vec::new();
            for subjects in [[10, 20], [40, 50]] {
                let mut writer = LeafWriter::new(order, 1, 100_000, 1);
                writer.set_skip_history(true);
                for s in subjects {
                    let mut row = make_key(s, 1);
                    row.o_key = s;
                    row.o_i = LIST_INDEX_NONE;
                    row.t = 1;
                    writer.push_record(row).unwrap();
                }
                let leaf = writer.finish().unwrap().remove(0);
                let cid = crate::read::binary_index_store::run_sync_on_runtime({
                    let mem = mem.clone();
                    let bytes = leaf.leaf_bytes;
                    async move {
                        mem.put(ContentKind::IndexLeaf, &bytes)
                            .await
                            .map_err(|e| io::Error::other(e.to_string()))
                    }
                })
                .unwrap();
                leaves.push(LeafEntry {
                    first_key: leaf.first_key,
                    last_key: leaf.last_key,
                    row_count: leaf.total_rows,
                    leaf_cid: cid,
                    sidecar_cid: None,
                });
            }
            let cs: Arc<dyn ContentStore> = Arc::new(mem);
            let mut cursor = BinaryCursor::scan_all(
                Arc::new(empty_store(cs)),
                order,
                Arc::new(BranchManifest { leaves }),
                BinaryFilter::default(),
                ColumnProjection::all(),
            );
            let ops: Vec<_> = [1, 5, 15, 30, 35, 40, 50, 60, 99]
                .into_iter()
                .map(|s| {
                    let mut op = make_op(s, 1);
                    op.o_key = s;
                    op.op = s != 35 && s != 50;
                    op
                })
                .collect();
            // The two outside ops belong to other cursors sharing this Arc.
            cursor.set_overlay_ops_window(ops.into(), 1, 8);
            let mut subjects = Vec::new();
            while let Some(batch) = cursor.next_batch().unwrap() {
                subjects.extend((0..batch.row_count).map(|i| batch.s_id.get(i)));
            }
            assert_eq!(subjects, [5, 10, 15, 20, 30, 40, 60], "{order:?}");
        }
    }

    /// `emit_overlay_only` must stop at `overlay_end`, not at
    /// `overlay_ops.len()`: the window is the cursor's share of an `Arc`
    /// slice held in common with every other cursor over the same overlay.
    /// Today's callers all narrow via `overlay_window_for_range`, whose
    /// out-of-window ops are filtered anyway, so the tail was cost rather
    /// than wrong rows — O(overlay) per novelty-only point lookup. Nothing
    /// below the api tests pins the window itself.
    #[test]
    fn overlay_only_emits_exactly_the_window() {
        use crate::format::branch::BranchManifest;
        use crate::read::binary_index_store::tests::empty_store;
        use crate::read::column_types::{BinaryFilter, ColumnProjection};
        use fluree_db_core::{ContentStore, MemoryContentStore};

        let cs: Arc<dyn ContentStore> = Arc::new(MemoryContentStore::new());
        let store = Arc::new(empty_store(cs));
        // No leaves: `next_batch` goes straight to the overlay-only path.
        let branch = Arc::new(BranchManifest { leaves: Vec::new() });
        let ops: Arc<[OverlayOp]> = vec![
            make_op(1, 1),
            make_op(2, 1),
            make_op(3, 1),
            make_op(4, 1),
            make_op(5, 1),
        ]
        .into();

        let mut cursor = BinaryCursor::scan_all(
            store,
            RunSortOrder::Spot,
            branch,
            BinaryFilter::default(),
            ColumnProjection::all(),
        );
        cursor.set_overlay_ops_window(Arc::clone(&ops), 1, 3);

        let batch = cursor.next_batch().unwrap().expect("overlay-only batch");
        assert_eq!(batch.row_count, 2, "window is [1, 3), not the whole slice");
        let ColumnData::Block(s_ids) = &batch.s_id else {
            panic!("expected materialized s_id block");
        };
        assert_eq!(
            &s_ids[..],
            &[2, 3],
            "the window's ops, not a prefix of the slice"
        );
        assert!(cursor.next_batch().unwrap().is_none(), "cursor exhausted");
    }

    /// An OPST batch in sort order (o_type, o_key, ...): a filter binding
    /// both must narrow to exactly the matching run, not just the o_type
    /// range (the pre-cascade behavior that linear-scanned every ref row
    /// on a bound-object point probe).
    #[test]
    fn cascaded_range_narrows_opst_o_type_then_o_key() {
        let batch = ColumnBatch {
            row_count: 6,
            s_id: ColumnData::Block(vec![1, 2, 3, 4, 5, 6].into()),
            o_key: ColumnData::Block(vec![10, 10, 20, 20, 20, 5].into()),
            p_id: ColumnData::Const(7),
            o_type: ColumnData::Block(vec![1, 1, 1, 1, 1, 2].into()),
            o_i: ColumnData::AbsentDefault,
            t: ColumnData::AbsentDefault,
            g_id: ColumnData::AbsentDefault,
        };
        let filter = BinaryFilter {
            o_type: Some(1),
            o_key: Some(20),
            ..Default::default()
        };
        let (start, end) = leading_bound_range(&filter, &batch, RunSortOrder::Opst);
        assert_eq!((start, end), (2, 5), "exactly the (o_type=1, o_key=20) run");

        // Unbound o_key: cascade stops after o_type.
        let filter = BinaryFilter {
            o_type: Some(1),
            ..Default::default()
        };
        let (start, end) = leading_bound_range(&filter, &batch, RunSortOrder::Opst);
        assert_eq!((start, end), (0, 5), "o_type range only");
    }

    /// A Const column on the cascade path must pass the range through when
    /// it matches the bound value (rows are still sorted by the next key
    /// column) and empty it when it can't match.
    #[test]
    fn cascaded_range_handles_const_columns() {
        let batch = ColumnBatch {
            row_count: 4,
            s_id: ColumnData::Block(vec![11, 11, 12, 13].into()),
            o_key: ColumnData::Block(vec![1, 2, 1, 1].into()),
            p_id: ColumnData::Const(7),
            o_type: ColumnData::Const(1),
            o_i: ColumnData::AbsentDefault,
            t: ColumnData::AbsentDefault,
            g_id: ColumnData::AbsentDefault,
        };
        // PSOT: (p_id, s_id, ...) — p_id is Const(7) and matches; s_id then
        // narrows to the s_id=11 run.
        let filter = BinaryFilter {
            p_id: Some(7),
            s_id: Some(11),
            ..Default::default()
        };
        let (start, end) = leading_bound_range(&filter, &batch, RunSortOrder::Psot);
        assert_eq!((start, end), (0, 2));

        // Mismatched const: provably empty.
        let filter = BinaryFilter {
            p_id: Some(8),
            ..Default::default()
        };
        let (start, end) = leading_bound_range(&filter, &batch, RunSortOrder::Psot);
        assert_eq!(start, end, "const mismatch yields an empty range");
    }

    /// A batched probe's wanted keys skip every leaflet in the cursor's range
    /// that holds none of them, without losing a wanted row.
    #[test]
    fn wanted_keys_skip_leaflets_without_a_wanted_subject() {
        use crate::format::branch::{BranchManifest, LeafEntry};
        use crate::format::leaf::LeafWriter;
        use crate::read::binary_index_store::tests::empty_store;
        use crate::read::column_types::{BinaryFilter, ColumnProjection};
        use fluree_db_core::content_kind::ContentKind;
        use fluree_db_core::{ContentStore, MemoryContentStore};

        let mut writer = LeafWriter::new(RunSortOrder::Spot, 4, 100_000, 1);
        writer.set_skip_history(true);
        for s in 1..=200u64 {
            let mut rec = make_key(s, 1);
            rec.o_key = s;
            writer.push_record(rec).unwrap();
        }
        let leaf = writer.finish().unwrap().remove(0);
        let mem = MemoryContentStore::new();
        let cid = crate::read::binary_index_store::run_sync_on_runtime({
            let mem = mem.clone();
            let bytes = leaf.leaf_bytes.clone();
            async move {
                mem.put(ContentKind::IndexLeaf, &bytes)
                    .await
                    .map_err(|e| io::Error::other(e.to_string()))
            }
        })
        .unwrap();
        let cs: Arc<dyn ContentStore> = Arc::new(mem);
        let store = Arc::new(empty_store(cs));
        let branch = Arc::new(BranchManifest {
            leaves: vec![LeafEntry {
                first_key: leaf.first_key,
                last_key: leaf.last_key,
                row_count: leaf.total_rows,
                leaf_cid: cid,
                sidecar_cid: None,
            }],
        });
        let scan = |wanted: Option<&[u64]>| {
            let mut cursor = BinaryCursor::new(
                Arc::clone(&store),
                RunSortOrder::Spot,
                Arc::clone(&branch),
                &make_key(1, 0),
                &make_key(200, u32::MAX),
                BinaryFilter::default(),
                ColumnProjection::all(),
            );
            if let Some(keys) = wanted {
                cursor.set_wanted_keys(Arc::from(keys));
            }
            let mut batches = 0;
            let mut s_ids = Vec::new();
            while let Some(batch) = cursor.next_batch().unwrap() {
                batches += 1;
                s_ids.extend((0..batch.row_count).map(|i| batch.s_id.get(i)));
            }
            (batches, s_ids)
        };

        assert_eq!(scan(None).0, 50);
        let (batches, s_ids) = scan(Some(&[10, 150]));
        assert_eq!(batches, 2, "only the two leaflets holding a wanted subject");
        assert_eq!(s_ids, vec![9, 10, 11, 12, 149, 150, 151, 152]);
        let (batches, s_ids) = scan(Some(&[12, 13]));
        assert_eq!(
            batches, 2,
            "a wanted key equal to a leaflet's last or first subject keeps it"
        );
        assert_eq!(s_ids, (9..=16).collect::<Vec<u64>>());
    }

    /// A row's list place is decoded only where it is read: not for a filter
    /// on the other columns, but for a filter on the place itself, and for a
    /// replay, which matches rows to history on the full fact identity.
    #[test]
    fn list_places_decode_only_where_read() {
        use crate::format::branch::{BranchManifest, LeafEntry};
        use crate::format::leaf::LeafWriter;
        use crate::read::binary_index_store::tests::empty_store;
        use crate::read::column_types::{BinaryFilter, ColumnProjection, ColumnSet};
        use fluree_db_core::content_kind::ContentKind;
        use fluree_db_core::{ContentStore, MemoryContentStore};

        let mut writer = LeafWriter::new(RunSortOrder::Spot, 4, 100_000, 1);
        writer.set_skip_history(true);
        for s in 1..=200u64 {
            let mut rec = make_key(s, 1);
            rec.o_key = s;
            rec.o_i = s;
            writer.push_record(rec).unwrap();
        }
        let leaf = writer.finish().unwrap().remove(0);
        let mem = MemoryContentStore::new();
        let cid = crate::read::binary_index_store::run_sync_on_runtime({
            let mem = mem.clone();
            let bytes = leaf.leaf_bytes.clone();
            async move {
                mem.put(ContentKind::IndexLeaf, &bytes)
                    .await
                    .map_err(|e| io::Error::other(e.to_string()))
            }
        })
        .unwrap();
        let cs: Arc<dyn ContentStore> = Arc::new(mem);
        let store = Arc::new(empty_store(cs));
        let branch = Arc::new(BranchManifest {
            leaves: vec![LeafEntry {
                first_key: leaf.first_key,
                last_key: leaf.last_key,
                row_count: leaf.total_rows,
                leaf_cid: cid,
                sidecar_cid: None,
            }],
        });
        let cursor = |filter: BinaryFilter| {
            BinaryCursor::new(
                Arc::clone(&store),
                RunSortOrder::Spot,
                Arc::clone(&branch),
                &make_key(1, 0),
                &make_key(200, u32::MAX),
                filter,
                ColumnProjection {
                    output: ColumnSet::CORE,
                    internal: ColumnSet::EMPTY,
                },
            )
        };
        let on_predicate = BinaryFilter {
            p_id: Some(1),
            ..Default::default()
        };

        let mut values = cursor(on_predicate.clone());
        assert!(!values.leaflet_decode_set(false).contains(ColumnId::OI));
        let batch = values.next_batch().unwrap().expect("a batch");
        assert!(batch.o_i.is_absent(), "no list place decoded");
        assert_eq!(batch.row_count, 4);

        let mut at_place = cursor(BinaryFilter {
            o_i: Some(5),
            ..on_predicate.clone()
        });
        assert!(at_place.leaflet_decode_set(false).contains(ColumnId::OI));
        let mut s_ids = Vec::new();
        while let Some(batch) = at_place.next_batch().unwrap() {
            s_ids.extend((0..batch.row_count).map(|i| batch.s_id.get(i)));
        }
        assert_eq!(s_ids, [5], "the filter tests the decoded place");

        let mut replaying = cursor(on_predicate.clone());
        replaying.set_to_t(0);
        let set = replaying.leaflet_decode_set(false);
        assert!(set.contains(ColumnId::OI) && set.contains(ColumnId::T));

        // A narrow projection, as the batched lookups ask for: a graph
        // filter decodes the graph, which no row would match undecoded.
        let narrow = |filter: BinaryFilter| {
            let mut output = ColumnSet::EMPTY;
            output.insert(ColumnId::SId);
            output.insert(ColumnId::OKey);
            BinaryCursor::new(
                Arc::clone(&store),
                RunSortOrder::Spot,
                Arc::clone(&branch),
                &make_key(1, 0),
                &make_key(200, u32::MAX),
                filter,
                ColumnProjection {
                    output,
                    internal: ColumnSet::EMPTY,
                },
            )
        };
        let in_graph = narrow(BinaryFilter {
            g_id: Some(3),
            ..on_predicate.clone()
        });
        assert!(in_graph.leaflet_decode_set(false).contains(ColumnId::GId));
        let any_graph = narrow(on_predicate);
        assert!(!any_graph.leaflet_decode_set(false).contains(ColumnId::GId));
    }

    /// One fact's events, `(t, asserted)` in `t` order, alternating from an
    /// assertion.
    type Lifecycle = (RunRecordV2, Vec<(u32, bool)>);

    /// Index `facts` at `max_t` in `order`, as a build does: a live fact's
    /// last assertion is its row, and its earlier events go to the sidecar.
    fn index_lifecycles(
        facts: &[Lifecycle],
        order: RunSortOrder,
        leaflet_rows: usize,
        leaf_rows: usize,
        max_t: i64,
    ) -> (
        Arc<BinaryIndexStore>,
        Arc<crate::format::branch::BranchManifest>,
    ) {
        use crate::format::branch::{BranchManifest, LeafEntry};
        use crate::format::leaf::LeafWriter;
        use crate::read::binary_index_store::tests::empty_store_at;
        use fluree_db_core::content_kind::ContentKind;
        use fluree_db_core::{ContentStore, MemoryContentStore};

        let mut facts = facts.to_vec();
        let cmp = cmp_v2_for_order(order);
        facts.sort_by(|a, b| cmp(&a.0, &b.0));
        let mut writer = LeafWriter::new(order, leaflet_rows, leaf_rows, 1);
        for (fact, events) in &facts {
            let at = |t: u32| RunRecordV2 { t, ..*fact };
            let (last_t, live) = *events.last().unwrap();
            let past = events.len() - usize::from(live);
            let transitions: Vec<(RunRecordV2, u8)> = events[..past]
                .iter()
                .map(|&(t, asserted)| (at(t), u8::from(asserted)))
                .collect();
            writer.push_transitions(&transitions);
            if live {
                writer.push_record(at(last_t)).unwrap();
            }
        }
        let mem = MemoryContentStore::new();
        let put = |kind: ContentKind, bytes: Vec<u8>| {
            let mem = mem.clone();
            crate::read::binary_index_store::run_sync_on_runtime(async move {
                mem.put(kind, &bytes)
                    .await
                    .map_err(|e| io::Error::other(e.to_string()))
            })
            .unwrap()
        };
        let leaves = writer
            .finish()
            .unwrap()
            .into_iter()
            .map(|leaf| LeafEntry {
                first_key: leaf.first_key,
                last_key: leaf.last_key,
                row_count: leaf.total_rows,
                leaf_cid: put(ContentKind::IndexLeaf, leaf.leaf_bytes),
                sidecar_cid: leaf
                    .sidecar_bytes
                    .map(|bytes| put(ContentKind::HistorySidecar, bytes)),
            })
            .collect();
        let cs: Arc<dyn ContentStore> = Arc::new(mem);
        (
            Arc::new(empty_store_at(cs, max_t)),
            Arc::new(BranchManifest { leaves }),
        )
    }

    /// A row as a test compares it: `(g_id, s_id, p_id, o_key, o_i, t)`.
    type Row = (u32, u64, u32, u64, u64, u32);

    /// The rows a cursor bound to `filter` reads at `to_t`.
    fn read_at(
        store: &Arc<BinaryIndexStore>,
        branch: &Arc<crate::format::branch::BranchManifest>,
        order: RunSortOrder,
        filter: &BinaryFilter,
        to_t: i64,
    ) -> Vec<Row> {
        let bound = |low: bool| RunRecordV2 {
            s_id: SubjectId(filter.s_id.unwrap_or(if low { 0 } else { u64::MAX })),
            p_id: filter.p_id.unwrap_or(if low { 0 } else { u32::MAX }),
            o_type: filter.o_type.unwrap_or(if low { 0 } else { u16::MAX }),
            o_key: filter.o_key.unwrap_or(if low { 0 } else { u64::MAX }),
            o_i: filter.o_i.unwrap_or(if low { 0 } else { LIST_INDEX_NONE }),
            t: 0,
            g_id: filter.g_id.unwrap_or(if low { 0 } else { u32::MAX }),
        };
        let mut cursor = BinaryCursor::new(
            Arc::clone(store),
            order,
            Arc::clone(branch),
            &bound(true),
            &bound(false),
            filter.clone(),
            ColumnProjection::all(),
        );
        cursor.set_to_t(to_t);
        let mut rows = Vec::new();
        while let Some(batch) = cursor.next_batch().unwrap() {
            rows.extend((0..batch.row_count).map(|i| {
                (
                    batch.g_id.get_or(i, 0),
                    batch.s_id.get(i),
                    batch.p_id.get(i),
                    batch.o_key.get(i),
                    batch.o_i.get_or(i, LIST_INDEX_NONE),
                    batch.t.get(i),
                )
            }));
        }
        rows
    }

    fn fact(s_id: u64, p_id: u32, o_key: u64) -> RunRecordV2 {
        RunRecordV2 {
            o_key,
            o_type: 3,
            o_i: LIST_INDEX_NONE,
            ..make_key(s_id, p_id)
        }
    }

    /// A read below the index `t` replays only the facts its filter can
    /// return, not the leaflet they are in: a join that probes one subject at
    /// a time replayed the whole leaflet for each.
    #[test]
    fn a_point_read_below_the_index_replays_only_its_own_facts() {
        use crate::read::replay::REPLAYED;

        // 1,000 subjects. Since t 1, every second one has gained a property
        // and every tenth one's value has changed.
        let mut facts: Vec<Lifecycle> = Vec::new();
        for s in 1..=1_000u64 {
            if s % 10 == 0 {
                facts.push((fact(s, 1, s), vec![(1, true), (2, false)]));
                facts.push((fact(s, 1, s + 5_000), vec![(2, true)]));
            } else {
                facts.push((fact(s, 1, s), vec![(1, true)]));
            }
            if s % 2 == 0 {
                facts.push((fact(s, 2, 7), vec![(2, true)]));
            }
        }
        let (store, branch) = index_lifecycles(&facts, RunSortOrder::Spot, 10_000, 100_000, 2);

        for (s, at_most) in [(501, 1), (502, 2), (500, 4)] {
            let filter = BinaryFilter {
                s_id: Some(s),
                ..Default::default()
            };
            REPLAYED.with(|n| n.set(0));
            let rows = read_at(&store, &branch, RunSortOrder::Spot, &filter, 1);
            assert_eq!(
                rows,
                [(0, s, 1, s, LIST_INDEX_NONE, 1)],
                "subject {s} as it stood at t 1"
            );
            let replayed = REPLAYED.with(std::cell::Cell::get);
            assert!(
                replayed <= at_most,
                "reading subject {s} replayed {replayed} rows and events, not {at_most}"
            );
        }
    }

    /// Every order, dedicated and pooled, under every filter a read binds, at
    /// every `t` from before the first commit to the index's own: the rows are
    /// the facts that stood at that `t`. Facts are retracted and asserted
    /// again, a property holds several values, and one holds a list that
    /// repeats a value at different places.
    #[test]
    fn filtered_reads_below_the_index_return_the_facts_of_their_t() {
        const MAX_T: u32 = 6;
        const SUBJECTS: u64 = 16;
        const LIST: u32 = 3;
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut draw = |n: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % n
        };
        let mut lifecycles = |graphs: &[u32]| {
            let mut facts: Vec<Lifecycle> = Vec::new();
            for &g_id in graphs {
                for s in 1..=SUBJECTS {
                    for (p, values, places) in [(1, 2, None), (2, 3, None), (LIST, 2, Some(3))] {
                        for o in 1..=values {
                            for o_i in places.map_or(vec![LIST_INDEX_NONE], |n| (0..n).collect()) {
                                let mut events = Vec::new();
                                for t in 1..=MAX_T {
                                    if draw(3) == 0 {
                                        events.push((t, events.len() % 2 == 0));
                                    }
                                }
                                if !events.is_empty() {
                                    let fact = RunRecordV2 {
                                        o_i,
                                        g_id,
                                        ..fact(s, p, o)
                                    };
                                    facts.push((fact, events));
                                }
                            }
                        }
                    }
                }
            }
            facts
        };
        let standing = |facts: &[Lifecycle], filter: &BinaryFilter, to_t: u32| {
            let mut rows: Vec<Row> = facts
                .iter()
                .filter(|(f, _)| {
                    filter.matches(f.s_id.as_u64(), f.p_id, f.o_type, f.o_key, f.o_i)
                        && filter.matches_graph(f.g_id)
                })
                .filter_map(|(f, events)| {
                    let (t, asserted) = *events.iter().rfind(|(t, _)| *t <= to_t)?;
                    asserted.then_some((f.g_id, f.s_id.as_u64(), f.p_id, f.o_key, f.o_i, t))
                })
                .collect();
            rows.sort_unstable();
            rows
        };

        let mut filters = vec![BinaryFilter::default()];
        for s in 1..=SUBJECTS {
            filters.push(BinaryFilter {
                s_id: Some(s),
                ..Default::default()
            });
        }
        for p in 1..=LIST {
            let p_id = Some(p);
            filters.push(BinaryFilter {
                p_id,
                ..Default::default()
            });
            for s in 1..=SUBJECTS {
                filters.push(BinaryFilter {
                    s_id: Some(s),
                    p_id,
                    ..Default::default()
                });
            }
            for o in 1..=4 {
                let (o_type, o_key) = (Some(3), Some(o));
                filters.push(BinaryFilter {
                    o_type,
                    o_key,
                    ..Default::default()
                });
                filters.push(BinaryFilter {
                    p_id,
                    o_type,
                    o_key,
                    ..Default::default()
                });
                for s in 1..=SUBJECTS {
                    filters.push(BinaryFilter {
                        s_id: Some(s),
                        p_id,
                        o_type,
                        o_key,
                        ..Default::default()
                    });
                }
            }
        }
        for o_i in 0..3 {
            filters.push(BinaryFilter {
                p_id: Some(LIST),
                o_i: Some(o_i),
                ..Default::default()
            });
            for s in 1..=SUBJECTS {
                filters.push(BinaryFilter {
                    s_id: Some(s),
                    p_id: Some(LIST),
                    o_type: Some(3),
                    o_key: Some(1),
                    o_i: Some(o_i),
                    ..Default::default()
                });
            }
        }

        let dedicated = lifecycles(&[0]);
        let pooled = lifecycles(&[1, 2]);
        let in_graph = |g_id: Option<u32>| {
            filters
                .iter()
                .map(move |f| BinaryFilter { g_id, ..f.clone() })
        };
        let mut reads = 0usize;
        for order in [
            RunSortOrder::Spot,
            RunSortOrder::Psot,
            RunSortOrder::Post,
            RunSortOrder::Opst,
            RunSortOrder::Gspo,
            RunSortOrder::SpotG,
            RunSortOrder::PsotG,
            RunSortOrder::PostG,
            RunSortOrder::OpstG,
        ] {
            let (facts, filters): (&[Lifecycle], Vec<BinaryFilter>) = if order.is_pooled() {
                let graphs = [None, Some(1), Some(2)].into_iter();
                (&pooled, graphs.flat_map(in_graph).collect())
            } else {
                (&dedicated, filters.clone())
            };
            for (leaflet_rows, leaf_rows) in [(8, 32), (1_000, 10_000)] {
                let (store, branch) =
                    index_lifecycles(facts, order, leaflet_rows, leaf_rows, i64::from(MAX_T));
                for to_t in 0..=MAX_T {
                    for filter in &filters {
                        let mut rows = read_at(&store, &branch, order, filter, i64::from(to_t));
                        rows.sort_unstable();
                        assert_eq!(
                            rows,
                            standing(facts, filter, to_t),
                            "{order:?}, {leaflet_rows} rows a leaflet, t {to_t}, {filter:?}"
                        );
                        reads += 1;
                    }
                }
            }
        }
        assert!(reads > 50_000, "{reads} reads");
    }
}
