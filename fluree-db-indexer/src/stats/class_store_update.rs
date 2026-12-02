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

use std::collections::{BTreeMap, HashMap};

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
    /// Class objects read so far.
    objects_read: usize,
}

/// What a build writes of the class family.
#[derive(Debug)]
pub struct ClassUpdate {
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
    /// Read the base tables of `g_ids`. The union waits until a class
    /// record changes ([`Self::stored_union`]).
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
        let loaded = tables
            .load(cs, None, &read, &HashMap::new())
            .await
            .map_err(|e| IndexerError::IncrementalAbort(format!("class store read: {e}")))?;
        Ok(Self {
            refs: refs.clone(),
            placement,
            tables,
            read,
            objects_read: loaded.objects_read,
        })
    }

    /// Graph `g_id`'s base table, if it was read; empty for a graph with no
    /// classes.
    pub(crate) fn table(&self, g_id: GraphId) -> Option<Vec<ClassStatEntry>> {
        self.read.binary_search(&g_id).ok().map(|_| {
            self.tables
                .cached(g_id, &HashMap::new())
                .map(|t| t.to_vec())
                .unwrap_or_default()
        })
    }

    /// The graphs read, ascending.
    pub(crate) fn graphs(&self) -> impl Iterator<Item = GraphId> + '_ {
        self.read.iter().copied()
    }

    /// The union the store keeps, read now.
    async fn stored_union(&mut self, cs: &dyn ContentStore) -> Result<Vec<ClassStatEntry>> {
        let loaded = self
            .tables
            .load(cs, None, &[UNION_GRAPH], &HashMap::new())
            .await
            .map_err(|e| IndexerError::IncrementalAbort(format!("class union read: {e}")))?;
        self.objects_read += loaded.objects_read;
        Ok(self
            .tables
            .cached(UNION_GRAPH, &HashMap::new())
            .map(|t| t.to_vec())
            .unwrap_or_default())
    }
}

/// Write what changed between the base's tables and `new_tables`, the
/// attributed tables of the graphs `base` read (a graph absent from them has
/// no classes now). `root_union` is the union the base root keeps inline,
/// when it does.
pub(crate) async fn update_class_store(
    cs: &dyn ContentStore,
    mut base: ClassBase,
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
    let mut update = ClassUpdate {
        refs: base.refs.clone(),
        placement: base.placement,
        union: None,
        records_changed: 0,
        objects_read: 0,
        bytes_written: 0,
        compacted_segments: 0,
    };
    // No table changed: nor did the union, which is not read.
    if changed.is_empty() {
        update.union = root_union;
        update.objects_read = base.objects_read;
        return Ok(update);
    }

    // The union, by difference: less the read graphs' old tables, plus
    // their new ones.
    let stored_union = match base.placement {
        ClassPlacement::AllInStore => Some(base.stored_union(cs).await?),
        _ => None,
    };
    let base_union = stored_union.clone().or(root_union);
    let union = base_union.map(|mut union| {
        let old: Vec<&[ClassStatEntry]> = old.iter().map(Vec::as_slice).collect();
        subtract_class_tables(&mut union, &old);
        let mut slices: Vec<&[ClassStatEntry]> = vec![&union];
        slices.extend(new.iter().map(Vec::as_slice));
        union_class_stat_slices(&slices).unwrap_or_default()
    });
    // A union past its budget moves to the store, and stays.
    if update.placement == ClassPlacement::DetailInStore {
        if let Some(union) = &union {
            if inline_bytes(&[(UNION_GRAPH, union)]) > policy.class_union_inline_bytes {
                update.placement = ClassPlacement::AllInStore;
            }
        }
    }
    if update.placement == ClassPlacement::AllInStore {
        if let Some(union) = &union {
            diff(
                UNION_GRAPH,
                stored_union.as_deref().unwrap_or_default(),
                union,
                &mut changed,
            );
        }
    }
    update.union = union;
    update.records_changed = changed.len();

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
    let compaction = compact(cs, &mut segments, hot, policy, caps).await?;
    update.objects_read = base.objects_read + compaction.objects_read;
    update.bytes_written = compaction.bytes_written;
    update.compacted_segments = compaction.segments_folded;
    update.refs = ClassStoreRefs {
        hot: match compaction.hot {
            Some(bytes) => {
                update.bytes_written += bytes.len();
                Some(put(cs, &bytes).await?)
            }
            None => None,
        },
        segments,
    };
    Ok(update)
}

/// Put graph `g_id`'s class table, `classes`, in a class family that keeps
/// the per-graph tables, in place of whatever it held for the graph: what a
/// graph import adds. `root_union` is the union the root keeps, when it
/// does. The union moves by difference, and to the store past its budget.
pub async fn put_graph_class_table(
    cs: &dyn ContentStore,
    refs: &ClassStoreRefs,
    placement: ClassPlacement,
    root_union: Option<Vec<ClassStatEntry>>,
    g_id: GraphId,
    classes: Vec<ClassStatEntry>,
    policy: &StatsCompactionPolicy,
) -> Result<ClassUpdate> {
    let base = ClassBase::read(cs, refs, placement, [g_id]).await?;
    update_class_store(cs, base, root_union, [(g_id, classes)].into(), policy).await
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

/// What compacting the hot object did.
struct Compaction {
    /// The hot object left, encoded; `None` when nothing is left.
    hot: Option<Vec<u8>>,
    objects_read: usize,
    bytes_written: usize,
    segments_folded: usize,
}

/// Compact `hot` (in key order) into `segments` in steps, as the property
/// family does: none while it is within the hot threshold and a hot
/// object's bytes; past the threshold, [`StatsCompactionPolicy::normal_steps`]
/// a publish; past the ceiling, or past a hot object's bytes, as many as
/// bring it back within them.
///
/// A step folds the hot records one segment owns into it: the segment owns
/// the keys from its first to the next segment's first, the union's and the
/// per-graph detail's apart, so a step reads and rewrites that one segment.
/// Records no segment of their kind owns become segments of their own.
async fn compact(
    cs: &dyn ContentStore,
    segments: &mut Vec<ClassSegmentRef>,
    mut hot: Vec<ClassRecord>,
    policy: &StatsCompactionPolicy,
    caps: Caps,
) -> Result<Compaction> {
    let mut done = Compaction {
        hot: None,
        objects_read: 0,
        bytes_written: 0,
        segments_folded: 0,
    };
    let mut steps = 0;
    loop {
        if hot.is_empty() {
            return Ok(done);
        }
        let fits = |hot: &[ClassRecord]| -> Result<Option<Vec<u8>>> {
            Ok(encode(StoreObjectKind::Hot, hot, caps.body)?
                .filter(|bytes| bytes.len() <= caps.object))
        };
        let within = hot.len() <= policy.hot_threshold_entries
            || (steps >= policy.normal_steps && hot.len() <= policy.hot_ceiling_entries);
        if within {
            if let Some(bytes) = fits(&hot)? {
                done.hot = Some(bytes);
                return Ok(done);
            }
        }
        steps += 1;

        // The owner of each hot record, among segments of its kind.
        let owner = |record: &ClassRecord| -> Option<usize> {
            let key = record.key();
            let union = record.g_id == UNION_GRAPH;
            let kind: Vec<usize> = (0..segments.len())
                .filter(|&i| (segments[i].first.g_id == UNION_GRAPH) == union)
                .collect();
            let first = *kind.first()?;
            Some(
                kind.iter()
                    .copied()
                    .take_while(|&i| segments[i].first <= key)
                    .last()
                    .unwrap_or(first),
            )
        };
        let owners: Vec<Option<usize>> = hot.iter().map(owner).collect();
        let mut counts: BTreeMap<Option<usize>, usize> = BTreeMap::new();
        for o in &owners {
            *counts.entry(*o).or_default() += 1;
        }
        let (&chosen, _) = counts
            .iter()
            .max_by_key(|(o, n)| (**n, std::cmp::Reverse(**o)))
            .expect("hot is not empty");
        let mut folded: Vec<ClassRecord> = Vec::new();
        let mut kept = Vec::with_capacity(hot.len());
        for (record, o) in hot.into_iter().zip(owners) {
            if o == chosen {
                folded.push(record);
            } else {
                kept.push(record);
            }
        }
        hot = kept;

        let mut merged: BTreeMap<ClassKey, ClassRecord> = BTreeMap::new();
        if let Some(i) = chosen {
            let seg = &segments[i];
            let bytes = cs.get(&seg.cid).await.map_err(|e| {
                IndexerError::StorageRead(format!("class segment {}: {e}", seg.cid))
            })?;
            let object = ClassObject::decode(&bytes).map_err(|e| {
                IndexerError::StorageRead(format!("class segment {}: {e}", seg.cid))
            })?;
            done.objects_read += 1;
            done.segments_folded += 1;
            merged.extend(object.records.into_iter().map(|r| (r.key(), r)));
        }
        for record in folded {
            if record.is_tombstone() {
                merged.remove(&record.key());
            } else {
                merged.insert(record.key(), record);
            }
        }
        let merged: Vec<ClassRecord> = merged.into_values().collect();
        let mut written = Vec::new();
        let (detail, union) = merged.split_at(merged.partition_point(|r| r.g_id != UNION_GRAPH));
        let target = policy.segment_target_entries.max(1);
        for chunk in detail.chunks(target).chain(union.chunks(target)) {
            for (bytes, first, last, n) in encode_segments(chunk, caps)? {
                done.bytes_written += bytes.len();
                let cid = put(cs, &bytes).await?;
                written.push(ClassSegmentRef {
                    first,
                    last,
                    records: n,
                    cid,
                });
            }
        }
        if let Some(i) = chosen {
            segments.splice(i..=i, written);
        } else {
            segments.extend(written);
            segments.sort_by(|a, b| a.first.cmp(&b.first));
        }
    }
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

    async fn records(
        cs: &MemoryContentStore,
        segments: &[ClassSegmentRef],
    ) -> Vec<(GraphId, String)> {
        let mut all = Vec::new();
        for seg in segments {
            let records = ClassObject::decode(&cs.get(&seg.cid).await.unwrap())
                .unwrap()
                .records;
            assert!(
                records.iter().all(|r| r.g_id == UNION_GRAPH)
                    || records.iter().all(|r| r.g_id != UNION_GRAPH),
                "the union in segments of its own"
            );
            all.extend(records);
        }
        assert!(all.windows(2).all(|w| w[0].key() < w[1].key()), "key order");
        all.iter()
            .map(|r| (r.g_id, r.entry.class_sid.name.to_string()))
            .collect()
    }

    /// A compaction step folds the hot records one segment owns into it,
    /// the segment owning the most first; past the ceiling, steps continue
    /// until the hot object is empty. The union's records fold only into
    /// union segments.
    #[tokio::test]
    async fn compaction_folds_into_the_segments_that_own_the_keys() {
        let cs = MemoryContentStore::new();
        let policy = |ceiling| StatsCompactionPolicy {
            hot_threshold_entries: 0,
            hot_ceiling_entries: ceiling,
            normal_steps: 1,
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
        let (refs, _) = super::super::class_store_io::put_class_records(&cs, &base, &policy(100))
            .await
            .unwrap();
        assert_eq!(refs.segments.len(), 4);
        let mut hot = vec![
            record(1, "C", 2),
            ClassRecord::tombstone(1, Sid::new(100, "A")),
            record(3, "A", 1),
            record(UNION_GRAPH, "C", 2),
        ];
        hot.sort_by_key(ClassRecord::key);

        // One step: graph 1's segment, which owns two of them.
        let mut segments = refs.segments.clone();
        let done = compact(
            &cs,
            &mut segments,
            hot.clone(),
            &policy(100),
            Caps::default(),
        )
        .await
        .unwrap();
        assert_eq!((done.objects_read, done.segments_folded), (1, 1));
        assert_eq!(segments[1..], refs.segments[1..], "the rest as they were");
        let left = ClassObject::decode(&done.hot.unwrap()).unwrap().records;
        assert_eq!(left, vec![record(3, "A", 1), record(UNION_GRAPH, "C", 2)]);

        // Past the ceiling: every owner, until nothing is left.
        let mut segments = refs.segments.clone();
        let done = compact(&cs, &mut segments, hot, &policy(0), Caps::default())
            .await
            .unwrap();
        assert!(done.hot.is_none());
        assert_eq!(done.segments_folded, 3);
        assert!(segments.contains(&refs.segments[2]), "graph 5's untouched");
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
        assert_eq!(records(&cs, &segments).await, expected);
    }

    /// An update that changes no table reads no union; one that changes a
    /// table reads it to move it.
    #[tokio::test]
    async fn the_union_is_read_only_when_a_table_changes() {
        let cs = MemoryContentStore::new();
        let policy = StatsCompactionPolicy {
            segment_target_entries: 2,
            ..StatsCompactionPolicy::default()
        };
        let base: Vec<ClassRecord> = vec![
            record(1, "A", 1),
            record(2, "A", 1),
            record(UNION_GRAPH, "A", 2),
        ];
        let (refs, _) = super::super::class_store_io::put_class_records(&cs, &base, &policy)
            .await
            .unwrap();
        let read = || ClassBase::read(&cs, &refs, ClassPlacement::AllInStore, [1]);

        let unchanged = read().await.unwrap();
        let before = unchanged.objects_read;
        assert_eq!(before, 1, "graph 1's segment alone");
        let tables: HashMap<GraphId, Vec<ClassStatEntry>> = [(1, vec![class("A", 1)])].into();
        let update = update_class_store(&cs, unchanged, None, tables, &policy)
            .await
            .unwrap();
        assert_eq!(update.records_changed, 0);
        assert_eq!(update.objects_read, before, "no union read");
        assert_eq!(update.refs, refs);

        let changed = read().await.unwrap();
        let before = changed.objects_read;
        let tables: HashMap<GraphId, Vec<ClassStatEntry>> = [(1, vec![class("A", 2)])].into();
        let update = update_class_store(&cs, changed, None, tables, &policy)
            .await
            .unwrap();
        assert!(update.objects_read > before, "the union read");
        let union = update.union.unwrap();
        assert_eq!(union, vec![class("A", 3)]);
    }
}
