//! Initializing an entry's integer summary from the base index.
//!
//! An incremental build can only move a summary it already has: an entry the
//! store holds without one stays unknown under ordinary deltas. When such an
//! entry grows to the keeping threshold, the build reads its live values from
//! the base index's POST leaves, seeds the summary from them, and lets this
//! window's records move it as they move every other summary, so each window
//! change counts once.
//!
//! Each build spends a bounded budget on this, counted in leaves (a storage
//! request each) and rows (bytes decoded), both known from the leaf manifest
//! before a read. An entry that does not fit stays unknown and is tried again
//! by a later build.

use fluree_db_binary_index::format::column_block::ColumnId;
use fluree_db_binary_index::format::run_record::RunSortOrder;
use fluree_db_binary_index::format::run_record::LIST_INDEX_NONE;
use fluree_db_binary_index::format::run_record_v2::{cmp_v2_for_order, RunRecordV2};
use fluree_db_binary_index::format::stats_store::StatsKey;
use fluree_db_binary_index::read::binary_index_store::BinaryIndexStore;
use fluree_db_binary_index::{ColumnProjection, ColumnSet};
use fluree_db_core::integer_summary::IntegerSummary;
use fluree_db_core::subject_id::SubjectId;

/// What one build may read to initialize summaries. Provisional: the
/// `FLUREE_STATS_INTEGER_INIT_LEAVES` and `FLUREE_STATS_INTEGER_INIT_ROWS`
/// environment variables override it for measurement.
#[derive(Debug, Clone, Copy)]
pub struct IntegerInitBudget {
    pub leaves: usize,
    pub rows: u64,
}

impl Default for IntegerInitBudget {
    fn default() -> Self {
        static BUDGET: std::sync::OnceLock<IntegerInitBudget> = std::sync::OnceLock::new();
        *BUDGET.get_or_init(|| {
            let var = |name: &str| std::env::var(name).ok().and_then(|v| v.parse::<u64>().ok());
            Self {
                leaves: var("FLUREE_STATS_INTEGER_INIT_LEAVES").map_or(256, |v| v as usize),
                rows: var("FLUREE_STATS_INTEGER_INIT_ROWS").unwrap_or(4_000_000),
            }
        })
    }
}

/// The live integer summary of `key` in `store`, when its graph has a tree
/// of its own and its POST leaves fit what is left of `budget`, which the
/// read then spends. `None` leaves the entry unknown.
pub fn scan_base_integers(
    store: &BinaryIndexStore,
    key: &StatsKey,
    budget: &mut IntegerInitBudget,
) -> std::io::Result<Option<IntegerSummary>> {
    let Some(branch) = store.dedicated_branch(key.g_id, RunSortOrder::Post) else {
        return Ok(None);
    };
    let bound = |low: bool| RunRecordV2 {
        s_id: SubjectId(if low { 0 } else { u64::MAX }),
        o_key: if low { 0 } else { u64::MAX },
        p_id: key.p_id,
        t: if low { 0 } else { u32::MAX },
        o_i: if low { 0 } else { LIST_INDEX_NONE },
        o_type: if low { 0 } else { u16::MAX },
        g_id: key.g_id,
    };
    let range = branch.find_leaves_in_range(
        &bound(true),
        &bound(false),
        cmp_v2_for_order(RunSortOrder::Post),
    );
    let leaves = &branch.leaves[range];
    // An upper bound: a boundary leaf also holds its neighbours' rows.
    let rows: u64 = leaves.iter().map(|l| l.row_count).sum();
    if leaves.len() > budget.leaves || rows > budget.rows {
        return Ok(None);
    }
    budget.leaves -= leaves.len();
    budget.rows -= rows;

    let mut columns = ColumnSet::EMPTY;
    columns.insert(ColumnId::OType);
    columns.insert(ColumnId::OKey);
    let projection = ColumnProjection {
        output: ColumnSet::EMPTY,
        internal: columns,
    };
    let mut summary = IntegerSummary::EMPTY;
    for leaf in leaves {
        let handle = store.open_leaf_handle(&leaf.leaf_cid, leaf.sidecar_cid.as_ref(), false)?;
        for (i, entry) in handle.dir().entries.iter().enumerate() {
            if entry.row_count == 0 || entry.p_const != Some(key.p_id) {
                continue;
            }
            let batch = handle.load_columns(i, &projection, RunSortOrder::Post)?;
            for row in 0..batch.row_count {
                let o_type = entry
                    .o_type_const
                    .unwrap_or_else(|| batch.o_type.get_or(row, 0));
                let integer = super::id_hook::integer_value(o_type, batch.o_key.get(row));
                let Some(next) = summary.apply(1, integer) else {
                    return Ok(None);
                };
                summary = next;
            }
        }
    }
    Ok(Some(summary))
}
