//! An incremental build over class tables its base keeps in the statistics
//! store's class family.
//!
//! The build reads the tables of the graphs its window touches, and of the
//! graphs it purges, attributes the window to those alone, and writes back
//! what changed: each changed record, and a tombstone for each class a graph
//! no longer has, into the hot object. The ledger-wide union moves by
//! difference, less the touched graphs' old tables and plus their new ones,
//! so no build reads a graph it did not touch. Past the hot threshold the
//! hot object folds into the segments its keys fall in, which compaction
//! rewrites while every other segment stays as it was.
//!
//! A window that changes no class record keeps the base's objects: the same
//! references, nothing written.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use fluree_db_binary_index::format::class_store::{
    ClassKey, ClassObject, ClassRecord, UNION_GRAPH,
};
use fluree_db_binary_index::format::stats_store::StoreObjectKind;
use fluree_db_binary_index::read::class_tables::ClassTables;
use fluree_db_binary_index::{ClassSegmentRef, ClassStoreRefs};
use fluree_db_core::index_stats::{
    sort_classes, subtract_class_tables, union_class_stat_slices, ClassPlacement, ClassStatEntry,
};
use fluree_db_core::{ContentStore, GraphId};

use super::class_store_io::{encode, encode_segments, inline_bytes, put, Caps};
use crate::config::StatsCompactionPolicy;
use crate::error::{IndexerError, Result};

/// What an incremental build read of its base's class family.
pub(crate) struct ClassBase {
    refs: ClassStoreRefs,
    placement: ClassPlacement,
    tables: ClassTables,
    /// The graphs read, ascending: the window's and the purged ones.
    read: Vec<GraphId>,
}

/// What an incremental build writes of the class family.
pub(crate) struct ClassUpdate {
    pub refs: ClassStoreRefs,
    pub placement: ClassPlacement,
    /// The ledger-wide union, which the root keeps unless `placement` puts
    /// it in the store; `None` when unknown.
    pub union: Option<Vec<ClassStatEntry>>,
    /// Records written to the hot object this build.
    pub records_changed: usize,
    pub objects_read: usize,
    pub bytes_written: usize,
    pub compacted_segments: usize,
}

impl ClassBase {
    /// Read the base tables of `g_ids` and, when the store keeps it, the
    /// union.
    pub(crate) async fn read(
        cs: &dyn ContentStore,
        refs: &ClassStoreRefs,
        placement: ClassPlacement,
        g_ids: impl IntoIterator<Item = GraphId>,
    ) -> Result<Self> {
        let mut read: Vec<GraphId> = g_ids.into_iter().collect();
        read.sort_unstable();
        read.dedup();
        let tables = ClassTables::new(Some(refs.clone()));
        let mut wanted = read.clone();
        if placement == ClassPlacement::AllInStore {
            wanted.push(UNION_GRAPH);
        }
        tables
            .load(cs, None, &wanted, &HashMap::new())
            .await
            .map_err(|e| IndexerError::IncrementalAbort(format!("class store read: {e}")))?;
        Ok(Self {
            refs: refs.clone(),
            placement,
            tables,
            read,
        })
    }

    /// Graph `g_id`'s base table, if it was read; empty for a graph with no
    /// classes.
    pub(crate) fn table(&self, g_id: GraphId) -> Option<Vec<ClassStatEntry>> {
        self.read.binary_search(&g_id).ok().map(|_| {
            self.tables
                .cached(g_id)
                .map(|t| t.to_vec())
                .unwrap_or_default()
        })
    }

    /// The graphs read, ascending.
    pub(crate) fn graphs(&self) -> impl Iterator<Item = GraphId> + '_ {
        self.read.iter().copied()
    }

    /// The union the store keeps; `None` when the root keeps it.
    fn stored_union(&self) -> Option<Vec<ClassStatEntry>> {
        (self.placement == ClassPlacement::AllInStore)
            .then(|| self.tables.cached(UNION_GRAPH).map(|t| t.to_vec()))
            .flatten()
    }
}

/// Write what changed between the base's tables and `new_tables`, the
/// attributed tables of the graphs `base` read (a graph absent from them has
/// no classes now). `root_union` is the union the base root keeps inline,
/// when it does.
pub(crate) async fn update_class_store(
    cs: &dyn ContentStore,
    base: ClassBase,
    root_union: Option<Vec<ClassStatEntry>>,
    mut new_tables: HashMap<GraphId, Vec<ClassStatEntry>>,
    policy: &StatsCompactionPolicy,
) -> Result<ClassUpdate> {
    let mut changed: Vec<ClassRecord> = Vec::new();
    let mut old: Vec<Vec<ClassStatEntry>> = Vec::with_capacity(base.read.len());
    let mut new: Vec<Vec<ClassStatEntry>> = Vec::with_capacity(base.read.len());
    for &g_id in &base.read {
        let mut was = base.table(g_id).unwrap_or_default();
        let mut is = new_tables.remove(&g_id).unwrap_or_default();
        sort_classes(&mut was);
        sort_classes(&mut is);
        diff(g_id, &was, &is, &mut changed);
        old.push(was);
        new.push(is);
    }

    // The union, by difference: less the read graphs' old tables, plus
    // their new ones.
    let base_union = match base.placement {
        ClassPlacement::AllInStore => base.stored_union(),
        _ => root_union,
    };
    let union = base_union.map(|mut union| {
        let old: Vec<&[ClassStatEntry]> = old.iter().map(Vec::as_slice).collect();
        subtract_class_tables(&mut union, &old);
        let mut slices: Vec<&[ClassStatEntry]> = vec![&union];
        slices.extend(new.iter().map(Vec::as_slice));
        union_class_stat_slices(&slices).unwrap_or_default()
    });
    // A union past its budget moves to the store, and stays.
    let mut placement = base.placement;
    if placement == ClassPlacement::DetailInStore {
        if let Some(union) = &union {
            if inline_bytes(&[(UNION_GRAPH, union)]) > policy.class_union_inline_bytes {
                placement = ClassPlacement::AllInStore;
            }
        }
    }
    if placement == ClassPlacement::AllInStore {
        let was = match base.placement {
            ClassPlacement::AllInStore => base.stored_union().unwrap_or_default(),
            _ => Vec::new(),
        };
        if let Some(union) = &union {
            diff(UNION_GRAPH, &was, union, &mut changed);
        }
    }

    let records_changed = changed.len();
    let mut update = ClassUpdate {
        refs: base.refs.clone(),
        placement,
        union,
        records_changed,
        objects_read: 0,
        bytes_written: 0,
        compacted_segments: 0,
    };
    if changed.is_empty() {
        return Ok(update);
    }

    // The hot object: the base's records, shadowed by this build's.
    let mut hot: BTreeMap<ClassKey, ClassRecord> = base
        .tables
        .hot_records()
        .map(|records| records.iter().map(|r| (r.key(), r.clone())).collect())
        .unwrap_or_default();
    for record in changed {
        hot.insert(record.key(), record);
    }
    let hot: Vec<ClassRecord> = hot.into_values().collect();
    let caps = Caps::default();
    let mut segments = base.refs.segments.clone();
    if hot.len() <= policy.hot_threshold_entries {
        if let Some(bytes) = encode(StoreObjectKind::Hot, &hot, caps.body)? {
            if bytes.len() <= caps.object {
                update.bytes_written = bytes.len();
                update.refs.hot = Some(put(cs, &bytes).await?);
                return Ok(update);
            }
        }
    }
    let compaction = compact(cs, &mut segments, hot, policy, caps).await?;
    update.refs = ClassStoreRefs {
        hot: None,
        segments,
    };
    update.objects_read = compaction.0;
    update.bytes_written = compaction.1;
    update.compacted_segments = compaction.2;
    Ok(update)
}

/// The records that take graph `g_id`'s table from `was` to `is`, both in
/// canonical order: each class whose entry changed, and a tombstone for each
/// it no longer has.
fn diff(g_id: GraphId, was: &[ClassStatEntry], is: &[ClassStatEntry], out: &mut Vec<ClassRecord>) {
    let (mut i, mut j) = (0, 0);
    while i < was.len() || j < is.len() {
        let order = match (was.get(i), is.get(j)) {
            (Some(a), Some(b)) => a.class_sid.cmp(&b.class_sid),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, _) => std::cmp::Ordering::Greater,
        };
        match order {
            std::cmp::Ordering::Less => {
                out.push(ClassRecord::tombstone(g_id, was[i].class_sid.clone()));
                i += 1;
            }
            std::cmp::Ordering::Greater => {
                out.push(live(g_id, &is[j]));
                j += 1;
            }
            std::cmp::Ordering::Equal => {
                if was[i] != is[j] {
                    out.push(live(g_id, &is[j]));
                }
                i += 1;
                j += 1;
            }
        }
    }
}

/// A live record for `entry`: one that reads as a tombstone (no instances,
/// no properties) would say the class is gone, which is what it says.
fn live(g_id: GraphId, entry: &ClassStatEntry) -> ClassRecord {
    ClassRecord {
        g_id,
        entry: entry.clone(),
    }
}

/// Fold `hot` (in key order) into the segments its keys fall in: read them,
/// apply the hot records over theirs, drop tombstones, and write the result
/// as new segments in their place. A segment no hot record falls in stays.
/// Returns objects read, bytes written and segments rewritten.
async fn compact(
    cs: &dyn ContentStore,
    segments: &mut Vec<ClassSegmentRef>,
    hot: Vec<ClassRecord>,
    policy: &StatsCompactionPolicy,
    caps: Caps,
) -> Result<(usize, usize, usize)> {
    let hot_graphs: BTreeSet<GraphId> = hot.iter().map(|r| r.g_id).collect();
    let (affected, kept): (Vec<ClassSegmentRef>, Vec<ClassSegmentRef>) =
        std::mem::take(segments).into_iter().partition(|seg| {
            hot_graphs
                .range(seg.first.g_id..=seg.last.g_id)
                .next()
                .is_some()
        });

    let mut merged: BTreeMap<ClassKey, ClassRecord> = BTreeMap::new();
    let mut objects_read = 0;
    for seg in &affected {
        let bytes = cs
            .get(&seg.cid)
            .await
            .map_err(|e| IndexerError::StorageRead(format!("class segment {}: {e}", seg.cid)))?;
        let object = ClassObject::decode(&bytes)
            .map_err(|e| IndexerError::StorageRead(format!("class segment {}: {e}", seg.cid)))?;
        objects_read += 1;
        merged.extend(object.records.into_iter().map(|r| (r.key(), r)));
    }
    for record in hot {
        if record.is_tombstone() {
            merged.remove(&record.key());
        } else {
            merged.insert(record.key(), record);
        }
    }

    // Runs between the kept segments, the union apart from the detail, so
    // every segment keeps a key range of its own.
    let boundaries: Vec<ClassKey> = kept.iter().map(|s| s.first.clone()).collect();
    let mut runs: BTreeMap<(usize, bool), Vec<ClassRecord>> = BTreeMap::new();
    for (key, record) in merged {
        let run = boundaries.partition_point(|first| *first <= key);
        runs.entry((run, record.g_id == UNION_GRAPH))
            .or_default()
            .push(record);
    }
    let mut written = 0;
    let mut out = kept;
    let target = policy.segment_target_entries.max(1);
    for records in runs.into_values() {
        for chunk in records.chunks(target) {
            for (bytes, first, last, n) in encode_segments(chunk, caps)? {
                written += bytes.len();
                let cid = put(cs, &bytes).await?;
                out.push(ClassSegmentRef {
                    first,
                    last,
                    records: n,
                    cid,
                });
            }
        }
    }
    out.sort_by(|a, b| a.first.cmp(&b.first));
    *segments = out;
    Ok((objects_read, written, affected.len()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use fluree_db_core::index_stats::ClassPropertyUsage;
    use fluree_db_core::{MemoryContentStore, Sid};

    fn class(name: &str, count: u64) -> ClassStatEntry {
        ClassStatEntry {
            class_sid: Sid::new(100, name),
            count,
            properties: vec![ClassPropertyUsage {
                property_sid: Sid::new(100, "p"),
                datatypes: vec![(1, count)],
                langs: Vec::new(),
                ref_classes: Vec::new(),
            }],
        }
    }

    fn record(g_id: GraphId, name: &str, count: u64) -> ClassRecord {
        ClassRecord {
            g_id,
            entry: class(name, count),
        }
    }

    #[test]
    fn a_diff_writes_changed_and_new_classes_and_tombstones_gone_ones() {
        let was = vec![class("A", 1), class("B", 2), class("C", 3)];
        let is = vec![class("B", 2), class("C", 4), class("D", 1)];
        let mut out = Vec::new();
        diff(7, &was, &is, &mut out);
        assert_eq!(
            out,
            vec![
                ClassRecord::tombstone(7, Sid::new(100, "A")),
                record(7, "C", 4),
                record(7, "D", 1),
            ]
        );
    }

    /// Compaction rewrites only the segments the hot keys fall in, applies
    /// tombstones, keeps the union in segments of its own, and leaves the
    /// segments in key order.
    #[tokio::test]
    async fn compaction_rewrites_only_the_segments_its_keys_fall_in() {
        let cs = MemoryContentStore::new();
        let policy = StatsCompactionPolicy {
            segment_target_entries: 2,
            ..StatsCompactionPolicy::default()
        };
        let base: Vec<ClassRecord> = vec![
            record(1, "A", 1),
            record(1, "B", 1),
            record(2, "A", 1),
            record(2, "B", 1),
            record(5, "A", 1),
            record(5, "B", 1),
            record(UNION_GRAPH, "A", 3),
            record(UNION_GRAPH, "B", 3),
        ];
        let (refs, _) = super::super::class_store_io::put_class_records(&cs, &base, &policy)
            .await
            .unwrap();
        assert_eq!(refs.segments.len(), 4);
        let untouched = refs.segments[1].cid.clone();
        let hot = vec![
            record(1, "C", 2),
            ClassRecord::tombstone(1, Sid::new(100, "A")),
            record(3, "A", 1),
            record(UNION_GRAPH, "C", 2),
        ];
        let mut hot = hot;
        hot.sort_by_key(ClassRecord::key);
        let mut segments = refs.segments.clone();
        let (read, _, rewritten) = compact(&cs, &mut segments, hot, &policy, Caps::default())
            .await
            .unwrap();
        assert_eq!((read, rewritten), (2, 2), "graph 1's and the union's");
        assert!(
            segments.iter().any(|s| s.cid == untouched),
            "graph 2's stays"
        );
        assert!(segments.windows(2).all(|w| w[0].last < w[1].first));
        let mut all = Vec::new();
        for seg in &segments {
            let records = ClassObject::decode(&cs.get(&seg.cid).await.unwrap())
                .unwrap()
                .records;
            assert!(
                records.iter().all(|r| r.g_id == UNION_GRAPH)
                    || records.iter().all(|r| r.g_id != UNION_GRAPH)
            );
            all.extend(records);
        }
        let keys: Vec<(GraphId, String)> = all
            .iter()
            .map(|r| (r.g_id, r.entry.class_sid.name.to_string()))
            .collect();
        let expected: Vec<(GraphId, String)> = [
            (1, "B"),
            (1, "C"),
            (2, "A"),
            (2, "B"),
            (3, "A"),
            (5, "A"),
            (5, "B"),
            (UNION_GRAPH, "A"),
            (UNION_GRAPH, "B"),
            (UNION_GRAPH, "C"),
        ]
        .into_iter()
        .map(|(g, n)| (g, n.to_string()))
        .collect();
        assert_eq!(keys, expected);
    }
}
