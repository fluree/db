//! Initializing an entry's integer summary and value frequencies from the
//! base index.
//!
//! An incremental build can only move a summary or table it already has: an
//! entry the store holds without one stays unknown under ordinary deltas.
//! When such an entry grows to the keeping threshold, the build reads its
//! live values from the base index's POST leaves, seeds both from them, and
//! lets this window's records move them as they move every other entry, so
//! each window change counts once.
//!
//! The read touches only the root (already in hand), the graph's POST branch
//! manifest and the leaves that hold the property: no dictionary, arena or
//! other graph is loaded. Each build spends a bounded budget on it, counted
//! in storage requests (a branch or a leaf each) and rows (bytes decoded),
//! both known before the request is made. An entry that does not fit stays
//! unknown and is tried again by a later build, as is an entry of a pooled
//! graph, which has no tree of its own to read.

use fluree_db_binary_index::format::branch::{read_branch_from_bytes, BranchManifest};
use fluree_db_binary_index::format::column_block::ColumnId;
use fluree_db_binary_index::format::index_root::IndexRoot;
use fluree_db_binary_index::format::run_record::RunSortOrder;
use fluree_db_binary_index::format::run_record::LIST_INDEX_NONE;
use fluree_db_binary_index::format::run_record_v2::{cmp_v2_for_order, RunRecordV2};
use fluree_db_binary_index::format::stats_store::StatsKey;
use fluree_db_binary_index::read::leaf_access::{FullBlobLeafHandle, LeafHandle};
use fluree_db_binary_index::{ColumnProjection, ColumnSet};
use fluree_db_core::integer_summary::IntegerSummary;
use fluree_db_core::subject_id::SubjectId;
use fluree_db_core::value_counts::{ValueCounts, ValueCountsEnd, ValueState};
use fluree_db_core::{ContentStore, GraphId};
use std::collections::HashMap;
use std::sync::Arc;

/// What one build may read to initialize summaries. Provisional: the
/// `FLUREE_STATS_INTEGER_INIT_REQUESTS` and `FLUREE_STATS_INTEGER_INIT_ROWS`
/// environment variables override it for measurement.
#[derive(Debug, Clone, Copy)]
pub struct IntegerInitBudget {
    /// Storage requests: a branch manifest or a leaf each.
    pub requests: usize,
    pub rows: u64,
}

impl Default for IntegerInitBudget {
    fn default() -> Self {
        static BUDGET: std::sync::OnceLock<IntegerInitBudget> = std::sync::OnceLock::new();
        *BUDGET.get_or_init(|| {
            let var = |name: &str| std::env::var(name).ok().and_then(|v| v.parse::<u64>().ok());
            Self {
                requests: var("FLUREE_STATS_INTEGER_INIT_REQUESTS").map_or(256, |v| v as usize),
                rows: var("FLUREE_STATS_INTEGER_INIT_ROWS").unwrap_or(4_000_000),
            }
        })
    }
}

/// Reads live integer summaries out of one base root within one budget,
/// fetching each graph's POST branch at most once.
pub struct BaseIntegerScan<'a> {
    cs: &'a dyn ContentStore,
    root: &'a IndexRoot,
    budget: IntegerInitBudget,
    branches: HashMap<GraphId, Option<Arc<BranchManifest>>>,
}

impl<'a> BaseIntegerScan<'a> {
    pub fn new(cs: &'a dyn ContentStore, root: &'a IndexRoot, budget: IntegerInitBudget) -> Self {
        Self {
            cs,
            root,
            budget,
            branches: HashMap::new(),
        }
    }

    /// Whether `g_id` has a POST tree of its own in the root. Costs nothing.
    pub fn readable(&self, g_id: GraphId) -> bool {
        if g_id == 0 {
            return self
                .root
                .default_graph_orders
                .iter()
                .any(|o| o.order == RunSortOrder::Post);
        }
        self.named_post_branch(g_id).is_some()
    }

    fn named_post_branch(&self, g_id: GraphId) -> Option<&fluree_db_core::ContentId> {
        let i = self
            .root
            .named_graphs
            .binary_search_by_key(&g_id, |ng| ng.g_id)
            .ok()?;
        self.root.named_graphs[i]
            .orders
            .iter()
            .find(|(order, _)| *order == RunSortOrder::Post)
            .map(|(_, cid)| cid)
    }

    async fn branch(&mut self, g_id: GraphId) -> std::io::Result<Option<Arc<BranchManifest>>> {
        if let Some(branch) = self.branches.get(&g_id) {
            return Ok(branch.clone());
        }
        let branch = if g_id == 0 {
            self.root
                .default_graph_orders
                .iter()
                .find(|o| o.order == RunSortOrder::Post)
                .map(|o| {
                    Arc::new(BranchManifest {
                        leaves: o.leaves.clone(),
                    })
                })
        } else {
            let Some(cid) = self.named_post_branch(g_id).cloned() else {
                return Ok(None);
            };
            if self.budget.requests == 0 {
                // Not cached: a later entry of the same graph finds it unread.
                return Ok(None);
            }
            self.budget.requests -= 1;
            let bytes = self.cs.get(&cid).await.map_err(std::io::Error::other)?;
            Some(Arc::new(read_branch_from_bytes(&bytes)?))
        };
        self.branches.insert(g_id, branch.clone());
        Ok(branch)
    }

    /// The live integer summary and value frequencies of `key`, when its
    /// graph has a tree of its own and its POST leaves fit what is left of
    /// the budget, which the read then spends. `None` leaves the entry
    /// unknown.
    pub async fn scan(&mut self, key: &StatsKey) -> std::io::Result<Option<BaseEntry>> {
        if !self.readable(key.g_id) {
            return Ok(None);
        }
        let Some(branch) = self.branch(key.g_id).await? else {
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
        if leaves.len() > self.budget.requests || rows > self.budget.rows {
            return Ok(None);
        }
        self.budget.requests -= leaves.len();
        self.budget.rows -= rows;

        let mut columns = ColumnSet::EMPTY;
        columns.insert(ColumnId::OType);
        columns.insert(ColumnId::OKey);
        let projection = ColumnProjection {
            output: ColumnSet::EMPTY,
            internal: columns,
        };
        let mut summary = Some(IntegerSummary::EMPTY);
        let cap = super::value_counts_cap();
        let mut values: Result<ValueCounts, ValueCountsEnd> = Ok(ValueCounts::default());
        for leaf in leaves {
            let bytes = self
                .cs
                .get(&leaf.leaf_cid)
                .await
                .map_err(std::io::Error::other)?;
            let handle = FullBlobLeafHandle::new(bytes, None, 0)?;
            for (i, entry) in handle.dir().entries.iter().enumerate() {
                if entry.row_count == 0 || entry.p_const != Some(key.p_id) {
                    continue;
                }
                let batch = handle.load_columns(i, &projection, RunSortOrder::Post)?;
                for row in 0..batch.row_count {
                    let o_type = entry
                        .o_type_const
                        .unwrap_or_else(|| batch.o_type.get_or(row, 0));
                    let o_key = batch.o_key.get(row);
                    let integer = super::id_hook::integer_value(o_type, o_key);
                    summary = summary.and_then(|s| s.apply(1, integer));
                    if let Ok(table) = &mut values {
                        if let Err(end) = table.apply(o_type, o_key, 1, cap) {
                            values = Err(end);
                        }
                    }
                }
            }
        }
        Ok(Some(BaseEntry {
            integers: summary,
            values: values.map_or_else(ValueState::ended, |t| ValueState::Exact(Arc::new(t))),
        }))
    }
}

/// An entry's live state read from the base index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BaseEntry {
    /// `None` past the summary's bounds.
    pub integers: Option<IntegerSummary>,
    pub values: ValueState,
}
