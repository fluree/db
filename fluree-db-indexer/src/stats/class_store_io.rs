//! The statistics store's class family: where a build puts the per-graph
//! class tables and their ledger-wide union once they outgrow the index root
//! (see [`fluree_db_binary_index::format::class_store`]).
//!
//! A table set stays inline while its encoding in the root's stats section
//! fits its budget ([`StatsCompactionPolicy::class_detail_inline_bytes`],
//! [`StatsCompactionPolicy::class_union_inline_bytes`]). Past it, the tables
//! move to the class family, and stay there until a full rebuild decides
//! again.

use fluree_db_binary_index::format::class_store::{
    encode_records, ClassKey, ClassRecord, UNION_GRAPH,
};
use fluree_db_binary_index::format::stats_store::StoreObjectKind;
use fluree_db_binary_index::{ClassSegmentRef, ClassStoreRefs};
use fluree_db_core::index_stats::{ClassPlacement, ClassStatEntry, IndexStats};
use fluree_db_core::{ContentKind, ContentStore, GraphId};

use crate::config::StatsCompactionPolicy;
use crate::error::{IndexerError, Result};

/// zstd level for class objects: hot objects are rewritten every publish,
/// segments only by compaction.
const HOT_ZSTD_LEVEL: i32 = 1;
const SEGMENT_ZSTD_LEVEL: i32 = 3;
/// A class segment splits past this many compressed bytes while it holds more
/// than one record, as the property family's do.
const SEGMENT_MAX_BYTES: usize = 1 << 20;

/// What `tables` take in a root's stats section: their class tail.
pub(crate) fn inline_bytes(tables: &[(GraphId, &[ClassStatEntry])]) -> usize {
    if tables.is_empty() {
        return 0;
    }
    let mut buf = Vec::new();
    fluree_db_core::stats_wire::encode_class_tail(&mut buf, tables);
    buf.len()
}

/// Every per-graph class table in `stats` as class records, in key order.
fn detail_records(stats: &IndexStats) -> Vec<ClassRecord> {
    let mut records: Vec<ClassRecord> = stats
        .per_graph_classes()
        .flat_map(|(g_id, classes)| {
            classes.iter().map(move |entry| ClassRecord {
                g_id,
                entry: entry.clone(),
            })
        })
        .collect();
    records.sort_by_key(ClassRecord::key);
    records
}

/// The ledger-wide union in `stats` as class records under [`UNION_GRAPH`].
fn union_records(stats: &IndexStats) -> Vec<ClassRecord> {
    let mut records: Vec<ClassRecord> = stats
        .classes
        .iter()
        .flatten()
        .map(|entry| ClassRecord {
            g_id: UNION_GRAPH,
            entry: entry.clone(),
        })
        .collect();
    records.sort_by_key(ClassRecord::key);
    records
}

/// Remove every per-graph class table from `stats`, keeping whether its
/// per-graph property stats are held apart (see `IndexStats::graphs_unfilled`).
fn strip_detail(stats: &mut IndexStats) {
    for graph in stats.graphs.iter_mut().flatten() {
        graph.classes = None;
    }
    if let Some(held) = stats.graph_classes.as_mut() {
        held.clear();
    }
}

/// Decide where a full build keeps the class tables in `stats` (placed
/// inline as built) and move them: past its budget, the per-graph detail
/// goes to the class family, and so, past its own budget, does the union.
/// Returns the class family's references and the bytes written, or `None`
/// when everything stays inline.
pub async fn place_class_tables(
    cs: &dyn ContentStore,
    stats: &mut IndexStats,
    policy: &StatsCompactionPolicy,
) -> Result<Option<(ClassStoreRefs, usize)>> {
    debug_assert_eq!(stats.class_placement, ClassPlacement::Inline);
    let detail: Vec<(GraphId, &[ClassStatEntry])> = stats.per_graph_classes().collect();
    let detail_bytes = inline_bytes(&detail);
    if detail_bytes <= policy.class_detail_inline_bytes {
        return Ok(None);
    }
    let union_bytes = stats
        .classes
        .as_deref()
        .map_or(0, |union| inline_bytes(&[(UNION_GRAPH, union)]));
    let union_in_store = union_bytes > policy.class_union_inline_bytes;
    let mut records = detail_records(stats);
    if union_in_store {
        records.extend(union_records(stats));
    }
    tracing::debug!(
        detail_bytes,
        union_bytes,
        union_in_store,
        records = records.len(),
        "class tables move to the statistics store"
    );
    strip_detail(stats);
    if union_in_store {
        // As decoding the root gives it: read from the store on attach.
        stats.classes = None;
        stats.class_placement = ClassPlacement::AllInStore;
    } else {
        stats.class_placement = ClassPlacement::DetailInStore;
    }
    put_class_records(cs, &records, policy).await.map(Some)
}

/// Store `records` (in key order) as the whole class family: one hot object
/// while they number no more than the hot threshold and encode to no more
/// than a segment's bytes, else base segments of at most the segment target
/// each. Union records always get segments of their own, so reading the union
/// cold never reads per-graph detail. Returns the references and the bytes
/// written.
pub(crate) async fn put_class_records(
    cs: &dyn ContentStore,
    records: &[ClassRecord],
    policy: &StatsCompactionPolicy,
) -> Result<(ClassStoreRefs, usize)> {
    put_class_records_capped(cs, records, policy, SEGMENT_MAX_BYTES).await
}

async fn put_class_records_capped(
    cs: &dyn ContentStore,
    records: &[ClassRecord],
    policy: &StatsCompactionPolicy,
    max_bytes: usize,
) -> Result<(ClassStoreRefs, usize)> {
    let mut refs = ClassStoreRefs::default();
    if records.is_empty() {
        return Ok((refs, 0));
    }
    let (detail, union) = records.split_at(records.partition_point(|r| r.g_id != UNION_GRAPH));
    if union.is_empty() && detail.len() <= policy.hot_threshold_entries {
        let bytes = encode(StoreObjectKind::Hot, detail)?;
        if bytes.len() <= max_bytes {
            let cid = put(cs, &bytes).await?;
            refs.hot = Some(cid);
            return Ok((refs, bytes.len()));
        }
    }
    let mut written = 0;
    let target = policy.segment_target_entries.max(1);
    for chunk in detail.chunks(target).chain(union.chunks(target)) {
        for (bytes, first, last, n) in encode_segments(chunk, max_bytes)? {
            written += bytes.len();
            let cid = put(cs, &bytes).await?;
            refs.segments.push(ClassSegmentRef {
                first,
                last,
                records: n,
                cid,
            });
        }
    }
    Ok((refs, written))
}

/// An encoded segment: its bytes, first and last keys, and record count.
type EncodedClassSegment = (Vec<u8>, ClassKey, ClassKey, u32);

/// `records` as one segment, or as pieces under `max_bytes` each (a single
/// record past it stays one segment).
fn encode_segments(records: &[ClassRecord], max_bytes: usize) -> Result<Vec<EncodedClassSegment>> {
    let bytes = encode(StoreObjectKind::Segment, records)?;
    if bytes.len() > max_bytes && records.len() > 1 {
        let pieces = (bytes.len() * 4)
            .div_ceil(max_bytes * 3)
            .clamp(2, records.len());
        let mut out = Vec::new();
        for piece in records.chunks(records.len().div_ceil(pieces)) {
            out.extend(encode_segments(piece, max_bytes)?);
        }
        return Ok(out);
    }
    let first = records[0].key();
    let last = records[records.len() - 1].key();
    Ok(vec![(bytes, first, last, records.len() as u32)])
}

fn encode(kind: StoreObjectKind, records: &[ClassRecord]) -> Result<Vec<u8>> {
    let level = match kind {
        StoreObjectKind::Hot => HOT_ZSTD_LEVEL,
        StoreObjectKind::Segment => SEGMENT_ZSTD_LEVEL,
    };
    encode_records(kind, records, level)
        .map_err(|e| IndexerError::StorageWrite(format!("class store object: {e}")))
}

async fn put(cs: &dyn ContentStore, bytes: &[u8]) -> Result<fluree_db_core::ContentId> {
    cs.put(ContentKind::StatsSketch, bytes)
        .await
        .map_err(|e| IndexerError::StorageWrite(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use fluree_db_binary_index::format::class_store::ClassObject;
    use fluree_db_core::index_stats::{ClassPropertyUsage, GraphStatsEntry};
    use fluree_db_core::{MemoryContentStore, Sid};

    fn class(name: &str, count: u64) -> ClassStatEntry {
        ClassStatEntry {
            class_sid: Sid::new(100, name),
            count,
            properties: vec![ClassPropertyUsage {
                property_sid: Sid::new(100, "name"),
                datatypes: vec![(1, count)],
                langs: Vec::new(),
                ref_classes: Vec::new(),
            }],
        }
    }

    /// Ten graphs of two classes each, inline per graph, with their union.
    fn stats() -> IndexStats {
        let graphs: Vec<GraphStatsEntry> = (1..=10)
            .map(|g_id| GraphStatsEntry {
                g_id,
                flakes: 4,
                size: 0,
                properties: Default::default(),
                classes: Some(vec![class("Doc", 1), class("Note", 1)].into()),
            })
            .collect();
        IndexStats {
            classes: Some(vec![class("Doc", 10), class("Note", 10)]),
            graphs: Some(graphs),
            ..Default::default()
        }
    }

    fn policy(detail: usize, union: usize, hot: usize) -> StatsCompactionPolicy {
        StatsCompactionPolicy {
            hot_threshold_entries: hot,
            segment_target_entries: 7,
            class_detail_inline_bytes: detail,
            class_union_inline_bytes: union,
            ..StatsCompactionPolicy::default()
        }
    }

    async fn stored(cs: &MemoryContentStore, refs: &ClassStoreRefs) -> Vec<ClassRecord> {
        let mut out = Vec::new();
        for cid in refs.cids() {
            out.extend(
                ClassObject::decode(&cs.get(cid).await.unwrap())
                    .unwrap()
                    .records,
            );
        }
        out
    }

    #[tokio::test]
    async fn class_tables_within_budget_stay_inline() {
        let cs = MemoryContentStore::new();
        let mut s = stats();
        let placed = place_class_tables(&cs, &mut s, &policy(1 << 20, 1 << 20, 5_000))
            .await
            .unwrap();
        assert!(placed.is_none());
        assert_eq!(s.class_placement, ClassPlacement::Inline);
        assert_eq!(s.per_graph_classes().count(), 10);
    }

    #[tokio::test]
    async fn per_graph_tables_past_budget_move_and_the_union_stays() {
        let cs = MemoryContentStore::new();
        let mut s = stats();
        let union = s.classes.clone();
        let (refs, written) = place_class_tables(&cs, &mut s, &policy(16, 1 << 20, 5_000))
            .await
            .unwrap()
            .expect("moved");
        assert!(written > 0);
        assert_eq!(s.class_placement, ClassPlacement::DetailInStore);
        assert_eq!(s.per_graph_classes().count(), 0);
        assert_eq!(s.classes, union);
        assert!(refs.hot.is_some() && refs.segments.is_empty());
        let records = stored(&cs, &refs).await;
        assert_eq!(records.len(), 20);
        assert!(records.iter().all(|r| r.g_id != UNION_GRAPH));
    }

    #[tokio::test]
    async fn past_both_budgets_detail_and_union_move_as_segments() {
        let cs = MemoryContentStore::new();
        let mut s = stats();
        let (refs, _) = place_class_tables(&cs, &mut s, &policy(16, 16, 5))
            .await
            .unwrap()
            .expect("moved");
        assert_eq!(s.class_placement, ClassPlacement::AllInStore);
        assert!(s.classes.is_none());
        assert!(refs.hot.is_none());
        // 20 detail records at 7 per segment, then the union's 2 in a
        // segment of their own; contiguous, in key order.
        assert_eq!(refs.segments.len(), 4);
        assert!(refs.segments.windows(2).all(|w| w[0].last < w[1].first));
        assert_eq!(refs.segments[3].first.g_id, UNION_GRAPH);
        assert_eq!(refs.segments[2].last.g_id, 10);
        let records = stored(&cs, &refs).await;
        assert_eq!(records.len(), 22);
        assert!(records.windows(2).all(|w| w[0].key() < w[1].key()));
        let union: Vec<&ClassRecord> = records.iter().filter(|r| r.g_id == UNION_GRAPH).collect();
        assert_eq!(union.len(), 2);
        assert_eq!(union[0].entry, class("Doc", 10));
    }

    /// A few classes wide enough to pass the byte cap go to segments, not a
    /// hot object, though their count is under the hot threshold.
    #[tokio::test]
    async fn wide_classes_past_the_byte_cap_go_to_segments() {
        let cs = MemoryContentStore::new();
        let wide = |g_id: GraphId, name: &str| {
            let mut properties: Vec<ClassPropertyUsage> = (0..400)
                .map(|i| ClassPropertyUsage {
                    property_sid: Sid::new(100, format!("{name}-p{i}")),
                    datatypes: vec![(1, i + 1)],
                    langs: Vec::new(),
                    ref_classes: Vec::new(),
                })
                .collect();
            properties.sort_by(|a, b| a.property_sid.cmp(&b.property_sid));
            ClassRecord {
                g_id,
                entry: ClassStatEntry {
                    class_sid: Sid::new(100, name),
                    count: 1,
                    properties,
                },
            }
        };
        let records = vec![wide(1, "A"), wide(1, "B"), wide(2, "C")];
        let (refs, _) = put_class_records_capped(&cs, &records, &policy(0, 0, 5_000), 2_000)
            .await
            .unwrap();
        assert!(refs.hot.is_none());
        assert_eq!(refs.segments.len(), 3, "one per wide class");
        assert_eq!(stored(&cs, &refs).await, records);
    }
}
