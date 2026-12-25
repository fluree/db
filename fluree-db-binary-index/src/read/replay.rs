//! Time-travel replay: reconstruct leaflet state at `t_target` using
//! base columns (latest-state) and history sidecar entries.
//!
//! - **Fact identity**: `(s_id, p_id, o_type, o_key, o_i)`
//! - **History entries**: `HistEntryV2` from FHS1 sidecar
//! - **Input/output**: `ColumnBatch`
//!
//! ## Algorithm
//!
//! 0. Build current-state membership: `FactKeyV3 → t` from base `ColumnBatch`
//! 1. Collect undo events with `t > t_target` from both base rows and history
//! 2. Apply undo events in reverse-chronological order to derive final state
//! 3. Derive exclude/include sets and three-way merge into output `ColumnBatch`

use std::collections::HashMap;
use std::io;
use std::sync::Arc;

use crate::format::history_sidecar::{decode_history_segment, HistEntryV2, HistorySegmentRef};
use crate::format::leaf::LeafletDirEntryV3;
use crate::format::run_record::RunSortOrder;
use crate::format::run_record::LIST_INDEX_NONE;
use crate::format::run_record_v2::{cmp_v2_for_order, RunRecordV2};
use crate::read::column_types::{ColumnBatch, ColumnData};

/// Sentinel for o_i when no list index is present.
const OI_NONE: u64 = LIST_INDEX_NONE;

// ============================================================================
// V3 Fact Key (identity for replay)
// ============================================================================

#[derive(Clone, Hash, Eq, PartialEq)]
struct FactKeyV3 {
    s_id: u64,
    p_id: u32,
    o_type: u16,
    o_key: u64,
    o_i: u64,
    /// The graph, part of a fact's identity in a pooled leaflet (0 elsewhere).
    g_id: fluree_db_core::GraphId,
}

impl FactKeyV3 {
    #[inline]
    fn from_batch(batch: &ColumnBatch, row: usize) -> Self {
        Self {
            s_id: batch.s_id.get(row),
            p_id: batch.p_id.get(row),
            o_type: batch.o_type.get(row),
            o_key: batch.o_key.get(row),
            o_i: batch.o_i.get_or(row, OI_NONE),
            g_id: batch.g_id.get_or(row, 0),
        }
    }

    #[inline]
    fn from_hist(entry: &HistEntryV2) -> Self {
        Self {
            s_id: entry.s_id.as_u64(),
            p_id: entry.p_id,
            o_type: entry.o_type,
            o_key: entry.o_key,
            o_i: entry.o_i,
            g_id: entry.g_id,
        }
    }
}

// ============================================================================
// Undo event
// ============================================================================

struct UndoEvent {
    abs_t: u32,
    is_assert: bool,
    key: FactKeyV3,
    /// Source entry for materialization when undoing a retract (restore the fact).
    source: Option<HistEntryV2>,
}

// ============================================================================
// Replay output state per fact key
// ============================================================================

struct FactState {
    /// Whether the fact should be present at `t_target`.
    present: bool,
    /// Source entry to materialize from (for include/restore).
    include_src: Option<HistEntryV2>,
}

// ============================================================================
// Public API
// ============================================================================

/// Check if any row in the batch has `t > t_target`.
///
/// Used as a quick gate: a leaflet whose history sidecar doesn't extend
/// past `t_target` AND whose base rows are all `<= t_target` needs no
/// replay.
#[inline]
pub fn batch_has_rows_above_t(batch: &ColumnBatch, t_target: u32) -> bool {
    match &batch.t {
        ColumnData::Block(ts) => ts.iter().any(|&t| t > t_target),
        ColumnData::Const(t) => *t > t_target,
        ColumnData::AbsentDefault => false,
    }
}

/// Apply time-travel replay to a freshly-loaded leaflet `batch`.
///
/// This is the helper used by callers that walk leaflet base columns
/// directly (e.g. batched join probes) and need correct historical
/// semantics. It mirrors what [`crate::read::binary_cursor::BinaryCursor`]
/// does internally:
///
/// 1. Quick-skip: if the leaflet's history doesn't extend past `to_t` and
///    no base rows have `t > to_t`, return `Ok(None)` (no replay needed).
/// 2. If `entry.history_len > 0`, decode the sidecar segment from
///    `sidecar_bytes` and call [`replay_leaflet`].
/// 3. If no sidecar but base rows have `t > to_t`, call
///    [`replay_leaflet`] with an empty history slice (filters those rows).
///
/// Returns `Ok(Some(replayed))` when replay produced a different batch,
/// `Ok(None)` when the input batch is correct as-is.
///
/// `sidecar_bytes` may be `None` when the caller knows the leaf has no
/// sidecar; in that case the helper degrades to the empty-history filter
/// path described above.
pub fn replay_leaflet_at_t(
    batch: &ColumnBatch,
    entry: &LeafletDirEntryV3,
    sidecar_bytes: Option<&[u8]>,
    to_t: i64,
    order: RunSortOrder,
) -> io::Result<Option<ColumnBatch>> {
    replay_leaflet_at_t_with(batch, entry, to_t, order, || {
        let sc_bytes = sidecar_bytes.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                "history replay requires sidecar bytes but none were provided",
            )
        })?;
        let seg = HistorySegmentRef {
            offset: entry.history_offset,
            len: entry.history_len,
            min_t: entry.history_min_t,
            max_t: entry.history_max_t,
        };
        decode_history_segment(sc_bytes, &seg)
    })
}

/// [`replay_leaflet_at_t`] with the leaflet's history segment from
/// `load_history`, called only when the leaflet has history and needs
/// replay: a leaf handle's
/// [`load_sidecar_segment`](crate::read::leaf_access::LeafHandle::load_sidecar_segment),
/// which reads just that segment.
pub fn replay_leaflet_at_t_with(
    batch: &ColumnBatch,
    entry: &LeafletDirEntryV3,
    to_t: i64,
    order: RunSortOrder,
    load_history: impl FnOnce() -> io::Result<Vec<HistEntryV2>>,
) -> io::Result<Option<ColumnBatch>> {
    let to_t_u32 = u32::try_from(to_t).unwrap_or(u32::MAX);
    let needs_replay = entry.history_max_t > to_t_u32 || batch_has_rows_above_t(batch, to_t_u32);
    if !needs_replay {
        return Ok(None);
    }
    if entry.history_len > 0 {
        let history = load_history()?;
        return Ok(replay_leaflet(batch, &history, to_t, order));
    }
    // No sidecar, but base rows have t > to_t — filter them out.
    Ok(replay_leaflet(batch, &[], to_t, order))
}

#[cfg(test)]
thread_local! {
    /// Rows and history entries this thread has handed to [`replay_leaflet`].
    pub(crate) static REPLAYED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Replay a V3 leaflet to reconstruct its state at `t_target`.
///
/// Returns `Some(ColumnBatch)` with the reconstructed rows, or `None` if
/// no replay is needed (no events with `t > t_target`).
///
/// # Inputs
///
/// - `batch`: decoded base columns (latest-state) for the leaflet
/// - `history`: decoded history entries from the sidecar segment (sorted by t desc)
/// - `t_target`: the transaction time to reconstruct (query `AS OF`)
/// - `order`: sort order (for maintaining output ordering)
pub fn replay_leaflet(
    batch: &ColumnBatch,
    history: &[HistEntryV2],
    t_target: i64,
    order: RunSortOrder,
) -> Option<ColumnBatch> {
    #[cfg(test)]
    REPLAYED.with(|n| n.set(n.get() + batch.row_count + history.len()));

    // Clamp t_target to u32 range. All on-disk t values are u32.
    // t_target < 0 → "before genesis" → everything is undone → empty batch.
    // t_target > u32::MAX → all t values are ≤ target → no replay needed.
    if t_target > u32::MAX as i64 {
        return None;
    }
    if t_target < 0 {
        // Before any transaction — return empty batch.
        return Some(ColumnBatch::empty());
    }
    let t_target_u32 = t_target as u32;

    // ---- Step 0: Build current-state membership ----
    // Map FactKeyV3 → (t, row_index) for all base rows.
    let mut membership: HashMap<FactKeyV3, (u32, usize)> = HashMap::with_capacity(batch.row_count);
    for i in 0..batch.row_count {
        let key = FactKeyV3::from_batch(batch, i);
        let t = batch.t.get_or(i, 0);
        membership.insert(key, (t, i));
    }

    // ---- Step 1: Collect undo events with t > t_target ----
    let mut events: Vec<UndoEvent> = Vec::new();

    // From history entries.
    for entry in history {
        if entry.t <= t_target_u32 {
            // History is sorted by t descending; once we hit ≤ target, stop.
            break;
        }
        events.push(UndoEvent {
            abs_t: entry.t,
            is_assert: entry.op == 1,
            key: FactKeyV3::from_hist(entry),
            source: Some(*entry),
        });
    }

    // From base rows with t > t_target (synthetic assert events).
    for i in 0..batch.row_count {
        let t = batch.t.get_or(i, 0);
        if t > t_target_u32 {
            events.push(UndoEvent {
                abs_t: t,
                is_assert: true,
                key: FactKeyV3::from_batch(batch, i),
                source: None,
            });
        }
    }

    // Early return if no events need undoing.
    if events.is_empty() {
        return None;
    }

    // ---- Step 2: Apply undo events in reverse-chronological order ----
    // Sort by t descending, then asserts before retracts at same t.
    events.sort_unstable_by(|a, b| {
        b.abs_t
            .cmp(&a.abs_t)
            .then_with(|| b.is_assert.cmp(&a.is_assert))
    });

    // Per-fact state tracker.
    let mut fact_states: HashMap<FactKeyV3, FactState> = HashMap::new();

    for event in &events {
        let state = fact_states.entry(event.key.clone()).or_insert(FactState {
            present: membership.contains_key(&event.key),
            include_src: None,
        });

        if event.is_assert {
            // Undo assert → mark absent.
            state.present = false;
        } else {
            // Undo retract → mark present, remember source for materialization.
            state.present = true;
            if state.include_src.is_none() {
                state.include_src = event.source;
            }
        }
    }

    // ---- Step 3: Derive exclude/include sets ----
    // Exclude: base rows that shouldn't exist at t_target.
    let mut exclude_indices: Vec<usize> = Vec::new();
    // Include: facts to restore from history.
    let mut includes: Vec<RunRecordV2> = Vec::new();

    for (key, state) in &fact_states {
        let base_entry = membership.get(key); // O(1) lookup
        let in_base = base_entry.is_some();

        if in_base && !state.present {
            // Was in base, should be absent → exclude.
            let (_, row_idx) = base_entry.unwrap();
            exclude_indices.push(*row_idx);
        } else if !in_base && state.present {
            // Was NOT in base, should be present → restore from history.
            // Prefer the most recent assert with `t ≤ t_target` so the
            // reconstructed row carries the original assert transaction
            // rather than the retract event's `t`. Downstream consumers
            // (`T(?val)`, history-range bindings) observe this `t`, and
            // a retract `t` here would place the row outside the queried
            // snapshot's `to_t`. Fall back to `state.include_src` only
            // when no prior assert is recorded in this leaflet's sidecar
            // — for example when the assert lives in a different segment.
            if let Some(src) = find_base_assert_at_target(key, history, t_target_u32) {
                includes.push(hist_entry_to_record(&src));
            } else if let Some(src) = &state.include_src {
                includes.push(hist_entry_to_record(src));
            }
        } else if in_base && state.present {
            // Was in base and should remain, but check if base row's t > t_target.
            // If so, we need to swap it with the older version from history.
            let (base_t, row_idx) = base_entry.unwrap();
            if *base_t > t_target_u32 {
                // Exclude the base row (too new).
                exclude_indices.push(*row_idx);
                // Include the older version from history (find the assert with t ≤ t_target).
                if let Some(src) = find_base_assert_at_target(key, history, t_target_u32) {
                    includes.push(hist_entry_to_record(&src));
                } else if let Some(src) = &state.include_src {
                    includes.push(hist_entry_to_record(src));
                }
            }
        }
    }

    // Sort excludes for efficient skip during merge.
    exclude_indices.sort_unstable();
    exclude_indices.dedup();

    // Sort includes by the leaflet's sort order for ordered merge.
    let cmp = cmp_v2_for_order(order);
    includes.sort_unstable_by(cmp);

    // ---- Step 4: Three-way merge ----
    // Merge (base rows minus excludes) with includes, maintaining sort order.
    let exclude_set: std::collections::HashSet<usize> = exclude_indices.iter().copied().collect();

    let mut out_s: Vec<u64> = Vec::new();
    let mut out_p: Vec<u32> = Vec::new();
    let mut out_otype: Vec<u16> = Vec::new();
    let mut out_okey: Vec<u64> = Vec::new();
    let mut out_oi: Vec<u64> = Vec::new();
    let mut out_t: Vec<u32> = Vec::new();
    // Graph of each row; meaningful only for a pooled leaflet.
    let mut out_g: Vec<fluree_db_core::GraphId> = Vec::new();

    let mut bi = 0usize; // base row index
    let mut ii = 0usize; // include index

    // Helper: push a base row to output.
    let push_base = |batch: &ColumnBatch,
                     row: usize,
                     s: &mut Vec<u64>,
                     p: &mut Vec<u32>,
                     ot: &mut Vec<u16>,
                     ok: &mut Vec<u64>,
                     oi: &mut Vec<u64>,
                     t: &mut Vec<u32>,
                     g: &mut Vec<fluree_db_core::GraphId>| {
        s.push(batch.s_id.get(row));
        p.push(batch.p_id.get(row));
        ot.push(batch.o_type.get(row));
        ok.push(batch.o_key.get(row));
        oi.push(batch.o_i.get_or(row, OI_NONE));
        t.push(batch.t.get_or(row, 0));
        g.push(batch.g_id.get_or(row, 0));
    };

    // Helper: push an include record to output.
    let push_include = |rec: &RunRecordV2,
                        s: &mut Vec<u64>,
                        p: &mut Vec<u32>,
                        ot: &mut Vec<u16>,
                        ok: &mut Vec<u64>,
                        oi: &mut Vec<u64>,
                        t: &mut Vec<u32>,
                        g: &mut Vec<fluree_db_core::GraphId>| {
        s.push(rec.s_id.as_u64());
        p.push(rec.p_id);
        ot.push(rec.o_type);
        ok.push(rec.o_key);
        oi.push(rec.o_i);
        t.push(rec.t);
        g.push(rec.g_id);
    };

    // Convert base row to RunRecordV2 for comparison.
    let batch_row_as_rec = |batch: &ColumnBatch, row: usize| -> RunRecordV2 {
        RunRecordV2 {
            s_id: fluree_db_core::subject_id::SubjectId(batch.s_id.get(row)),
            o_key: batch.o_key.get(row),
            p_id: batch.p_id.get(row),
            t: batch.t.get_or(row, 0),
            o_i: batch.o_i.get_or(row, OI_NONE),
            o_type: batch.o_type.get(row),
            g_id: batch.g_id.get_or(row, 0),
        }
    };

    while bi < batch.row_count && ii < includes.len() {
        // Skip excluded base rows.
        if exclude_set.contains(&bi) {
            bi += 1;
            continue;
        }

        let base_rec = batch_row_as_rec(batch, bi);
        let inc = &includes[ii];
        let ord = cmp(&base_rec, inc);

        match ord {
            std::cmp::Ordering::Less => {
                push_base(
                    batch,
                    bi,
                    &mut out_s,
                    &mut out_p,
                    &mut out_otype,
                    &mut out_okey,
                    &mut out_oi,
                    &mut out_t,
                    &mut out_g,
                );
                bi += 1;
            }
            std::cmp::Ordering::Greater => {
                push_include(
                    inc,
                    &mut out_s,
                    &mut out_p,
                    &mut out_otype,
                    &mut out_okey,
                    &mut out_oi,
                    &mut out_t,
                    &mut out_g,
                );
                ii += 1;
            }
            std::cmp::Ordering::Equal => {
                // Same position — prefer include (it's the historically correct version).
                push_include(
                    inc,
                    &mut out_s,
                    &mut out_p,
                    &mut out_otype,
                    &mut out_okey,
                    &mut out_oi,
                    &mut out_t,
                    &mut out_g,
                );
                bi += 1;
                ii += 1;
            }
        }
    }

    // Drain remaining base rows (skipping excludes).
    while bi < batch.row_count {
        if !exclude_set.contains(&bi) {
            push_base(
                batch,
                bi,
                &mut out_s,
                &mut out_p,
                &mut out_otype,
                &mut out_okey,
                &mut out_oi,
                &mut out_t,
                &mut out_g,
            );
        }
        bi += 1;
    }

    // Drain remaining includes.
    while ii < includes.len() {
        push_include(
            &includes[ii],
            &mut out_s,
            &mut out_p,
            &mut out_otype,
            &mut out_okey,
            &mut out_oi,
            &mut out_t,
            &mut out_g,
        );
        ii += 1;
    }

    let row_count = out_s.len();

    // Check if o_i is all sentinel (can use AbsentDefault).
    let has_non_sentinel_oi = out_oi.iter().any(|&v| v != OI_NONE);

    Some(ColumnBatch {
        row_count,
        s_id: ColumnData::Block(Arc::from(out_s)),
        o_key: ColumnData::Block(Arc::from(out_okey)),
        p_id: ColumnData::Block(Arc::from(out_p)),
        o_type: ColumnData::Block(Arc::from(out_otype)),
        o_i: if has_non_sentinel_oi {
            ColumnData::Block(Arc::from(out_oi))
        } else {
            ColumnData::AbsentDefault
        },
        t: ColumnData::Block(Arc::from(out_t)),
        // A pooled order always carries the graph, even when the leaflet held
        // only history and the input batch was empty.
        g_id: if order.is_pooled() {
            ColumnData::Block(Arc::from(out_g))
        } else {
            ColumnData::AbsentDefault
        },
    })
}

// ============================================================================
// Helpers
// ============================================================================

/// Convert a `HistEntryV2` to a `RunRecordV2` for sort comparison and output.
fn hist_entry_to_record(entry: &HistEntryV2) -> RunRecordV2 {
    RunRecordV2 {
        s_id: entry.s_id,
        o_key: entry.o_key,
        p_id: entry.p_id,
        t: entry.t,
        o_i: entry.o_i,
        o_type: entry.o_type,
        g_id: entry.g_id,
    }
}

/// Find the most recent assert entry for `key` with `t ≤ t_target` in history.
///
/// Used for the "base row has `t > t_target` but fact should be present" case:
/// we need to find the version of the fact that was valid at `t_target`.
fn find_base_assert_at_target(
    key: &FactKeyV3,
    history: &[HistEntryV2],
    t_target: u32,
) -> Option<HistEntryV2> {
    // History is sorted by t descending. Find the first assert with t ≤ t_target.
    for entry in history {
        if entry.t <= t_target && entry.op == 1 && FactKeyV3::from_hist(entry) == *key {
            return Some(*entry);
        }
    }
    None
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use fluree_db_core::o_type::OType;
    use fluree_db_core::subject_id::SubjectId;
    use fluree_db_core::value_id::ObjKey;

    fn make_batch(records: &[(u64, u32, i64, u32)]) -> ColumnBatch {
        if records.is_empty() {
            return ColumnBatch::empty();
        }
        let s_ids: Arc<[u64]> = records.iter().map(|r| r.0).collect();
        let p_ids: Arc<[u32]> = records.iter().map(|_| 1u32).collect();
        let o_types: Arc<[u16]> = records
            .iter()
            .map(|_| OType::XSD_INTEGER.as_u16())
            .collect();
        let o_keys: Arc<[u64]> = records
            .iter()
            .map(|r| ObjKey::encode_i64(r.2).as_u64())
            .collect();
        let ts: Arc<[u32]> = records.iter().map(|r| r.3).collect();

        ColumnBatch {
            row_count: records.len(),
            s_id: ColumnData::Block(s_ids),
            o_key: ColumnData::Block(o_keys),
            p_id: ColumnData::Block(p_ids),
            o_type: ColumnData::Block(o_types),
            o_i: ColumnData::AbsentDefault,
            t: ColumnData::Block(ts),
            g_id: ColumnData::AbsentDefault,
        }
    }

    fn make_hist(s_id: u64, val: i64, t: u32, op: u8) -> HistEntryV2 {
        HistEntryV2 {
            s_id: SubjectId(s_id),
            p_id: 1,
            o_type: OType::XSD_INTEGER.as_u16(),
            o_key: ObjKey::encode_i64(val).as_u64(),
            o_i: OI_NONE,
            t,
            op,
            g_id: 0,
        }
    }

    /// The same fact in two graphs of a pooled leaflet: undoing graph 9's
    /// retraction restores it in graph 9, while graph 4's copy is untouched.
    #[test]
    fn pooled_replay_restores_a_fact_in_its_own_graph() {
        let base = make_batch(&[(1, 1, 10, 1)]);
        let batch = ColumnBatch {
            g_id: ColumnData::Block(vec![4u32].into()),
            ..base
        };
        let in_graph = |g_id, t, op| HistEntryV2 {
            g_id,
            ..make_hist(1, 10, t, op)
        };
        let history = vec![in_graph(9, 5, 0), in_graph(9, 2, 1)];
        let replayed = replay_leaflet(&batch, &history, 3, RunSortOrder::Gspo).unwrap();
        let rows: Vec<(fluree_db_core::GraphId, u64, u32)> = (0..replayed.row_count)
            .map(|i| {
                (
                    replayed.g_id.get(i),
                    replayed.s_id.get(i),
                    replayed.t.get(i),
                )
            })
            .collect();
        assert_eq!(rows, vec![(4, 1, 1), (9, 1, 2)]);
    }

    /// A history-only pooled leaflet (every fact retracted) restores its
    /// facts with their graph.
    #[test]
    fn a_history_only_pooled_leaflet_keeps_the_graph() {
        let in_graph = |t, op| HistEntryV2 {
            g_id: 9,
            ..make_hist(1, 10, t, op)
        };
        let history = vec![in_graph(5, 0), in_graph(2, 1)];
        let replayed =
            replay_leaflet(&ColumnBatch::empty(), &history, 3, RunSortOrder::Gspo).unwrap();
        assert_eq!(replayed.row_count, 1);
        assert_eq!(replayed.g_id.get(0), 9);
    }

    #[test]
    fn no_replay_needed() {
        // All rows have t ≤ t_target, no history events above target.
        let batch = make_batch(&[(1, 1, 10, 1), (2, 1, 20, 1)]);
        let result = replay_leaflet(&batch, &[], 5, RunSortOrder::Spot);
        assert!(result.is_none(), "no replay needed when all t ≤ t_target");
    }

    #[test]
    fn exclude_row_above_target() {
        // Row at t=5 should be excluded when t_target=3.
        let batch = make_batch(&[(1, 1, 10, 1), (2, 1, 20, 5)]);
        let result = replay_leaflet(&batch, &[], 3, RunSortOrder::Spot);
        assert!(result.is_some());
        let replayed = result.unwrap();
        assert_eq!(replayed.row_count, 1);
        assert_eq!(replayed.s_id.get(0), 1);
    }

    #[test]
    fn restore_retracted_fact() {
        // Base has s=1 at t=3. History shows s=2 was retracted at t=5.
        // At t_target=4, s=2 should be restored.
        let batch = make_batch(&[(1, 1, 10, 3)]);
        let history = vec![
            make_hist(2, 20, 5, 0), // retract s=2 at t=5
            make_hist(2, 20, 2, 1), // assert s=2 at t=2
        ];
        let result = replay_leaflet(&batch, &history, 4, RunSortOrder::Spot);
        assert!(result.is_some());
        let replayed = result.unwrap();
        assert_eq!(replayed.row_count, 2);
        // Should have both s=1 and s=2 (restored).
        let rows: Vec<(u64, u32)> = (0..replayed.row_count)
            .map(|i| (replayed.s_id.get(i), replayed.t.get_or(i, 0)))
            .collect();
        assert!(rows.contains(&(1, 3)), "s=1 retains base t=3");
        // The restored fact must carry its assert t (=2), not the retract t (=5).
        assert!(
            rows.contains(&(2, 2)),
            "s=2 must be restored with the assert t=2, got rows {rows:?}"
        );
    }

    #[test]
    fn swap_newer_base_row_with_older_version() {
        // Base has s=1 with val=20 at t=5. History has assert of val=10 at t=2.
        // At t_target=3, s=1 should have val=10 (the older version).
        let batch = make_batch(&[(1, 1, 20, 5)]);
        let history = vec![
            make_hist(1, 20, 5, 1), // assert val=20 at t=5
            make_hist(1, 10, 5, 0), // retract val=10 at t=5
            make_hist(1, 10, 2, 1), // assert val=10 at t=2
        ];
        let result = replay_leaflet(&batch, &history, 3, RunSortOrder::Spot);
        assert!(result.is_some());
        let replayed = result.unwrap();
        assert_eq!(replayed.row_count, 1);
        assert_eq!(replayed.s_id.get(0), 1);
        // The value should be val=10 (the older version).
        assert_eq!(
            replayed.o_key.get(0),
            ObjKey::encode_i64(10).as_u64(),
            "should have older value at t_target"
        );
    }

    #[test]
    fn negative_t_target_returns_empty() {
        let batch = make_batch(&[(1, 1, 10, 1), (2, 1, 20, 2)]);
        let result = replay_leaflet(&batch, &[], -1, RunSortOrder::Spot);
        assert!(result.is_some());
        assert_eq!(
            result.unwrap().row_count,
            0,
            "t_target < 0 means before genesis"
        );
    }

    #[test]
    fn huge_t_target_returns_none() {
        let batch = make_batch(&[(1, 1, 10, 1)]);
        let result = replay_leaflet(&batch, &[], i64::MAX, RunSortOrder::Spot);
        assert!(
            result.is_none(),
            "t_target > u32::MAX means no replay needed"
        );
    }

    /// Empty-after-retract leaflet: base columns are empty (`row_count == 0`)
    /// because every fact in the leaflet was retracted. The history sidecar
    /// still carries the original asserts, so time-travel to a `t` before
    /// the retract must reconstruct the leaflet from history alone.
    ///
    /// This locks in the contract that `replay_leaflet_at_t` callers
    /// (e.g. batched join probes) must NOT pre-skip leaflets with
    /// `row_count == 0` when their sidecar carries events past `to_t`.
    #[test]
    fn replay_at_t_reconstructs_empty_after_retract_leaflet() {
        use crate::format::history_sidecar::HistSidecarBuilder;
        use crate::format::leaf::LeafletDirEntryV3;

        // Build a sidecar segment containing one assert at t=2 and the
        // matching retract at t=5, mirroring what the indexer writes when
        // an entire leaflet is retracted.
        let mut builder = HistSidecarBuilder::new();
        builder.start_leaflet();
        builder.push_entry(make_hist(1, 10, 2, 1)); // assert at t=2
        builder.push_entry(make_hist(1, 10, 5, 0)); // retract at t=5
        let (sidecar_bytes, segs) = builder.build();
        assert_eq!(segs.len(), 1);
        let seg = &segs[0];

        // Synthesize the directory entry the indexer would write for the
        // empty-after-retract leaflet (`row_count == 0` but `history_*`
        // populated; key range and `p_const` preserved for routing).
        let entry = LeafletDirEntryV3 {
            row_count: 0,
            lead_group_count: 0,
            first_key: [0u8; crate::format::run_record_v2::ORDERED_KEY_V2_SIZE],
            last_key: [0u8; crate::format::run_record_v2::ORDERED_KEY_V2_SIZE],
            live_edges: crate::format::leaf::LiveEdges::Empty,
            p_const: Some(1),
            o_type_const: None,
            flags: 0,
            payload_offset: 0,
            payload_len: 0,
            column_refs: Vec::new(),
            history_offset: seg.offset,
            history_len: seg.len,
            history_min_t: seg.min_t,
            history_max_t: seg.max_t,
        };

        // At t_target=3 the retract has not yet happened: the assert from
        // t=2 must be restored.
        let result = replay_leaflet_at_t(
            &ColumnBatch::empty(),
            &entry,
            Some(&sidecar_bytes),
            3,
            RunSortOrder::Spot,
        )
        .expect("replay should succeed");
        let replayed = result.expect("history past to_t must produce replay");
        assert_eq!(replayed.row_count, 1, "the retracted assert is restored");
        assert_eq!(replayed.s_id.get(0), 1);
        assert_eq!(replayed.o_key.get(0), ObjKey::encode_i64(10).as_u64());
        // The reconstructed row's `t` must be the original assert
        // transaction (t=2), not the retract transaction (t=5).
        // Downstream consumers — `T(?val)` in queries, history-range
        // bindings, etc. — observe this `t`, and a value of 5 would
        // place the row outside the queried snapshot's `to_t == 3`.
        assert_eq!(
            replayed.t.get(0),
            2,
            "restored row must carry the assert transaction t, not the retract t"
        );

        // At t_target=5 the retract is in effect: nothing to restore.
        let result = replay_leaflet_at_t(
            &ColumnBatch::empty(),
            &entry,
            Some(&sidecar_bytes),
            5,
            RunSortOrder::Spot,
        )
        .expect("replay should succeed");
        // Either Ok(None) (history.max_t == to_t, quick-skip) or an empty
        // batch — both reflect "nothing live at t=5". The quick-skip path
        // returns None because `entry.history_max_t == to_t_u32` is not
        // strictly greater.
        assert!(
            result.as_ref().is_none_or(|b| b.row_count == 0),
            "at to_t == retract_t no rows should be restored"
        );
    }
}
