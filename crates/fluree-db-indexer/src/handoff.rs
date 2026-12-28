//! What a build hands a query server in the same process, so installing the
//! index it built reads none of it back.

use fluree_db_binary_index::dict::branch::{BRANCH_MAGIC, SCHEMED_BRANCH_MAGIC};
pub use fluree_db_binary_index::read::written::IndexHandoff;
use fluree_db_core::ContentKind;

/// What one build can hold for a reader beyond the root, at most.
pub(crate) const WRITTEN_CAP_BYTES: usize = 64 << 20;

/// Whether an install reads objects of `kind` with these `bytes` whole:
/// branch manifests, dictionary branches and statistics store objects, less
/// the class objects of per-graph detail, which queries read on demand.
/// Leaves are left to the read cache the build warms.
pub(crate) fn install_reads(kind: ContentKind, bytes: &[u8]) -> bool {
    use fluree_db_binary_index::format::class_store;
    match kind {
        ContentKind::IndexBranch => true,
        ContentKind::StatsSketch => {
            !class_store::is_class_object(bytes) || class_store::holds_union(bytes)
        }
        ContentKind::DictBlob { .. } => bytes.get(..4).is_some_and(|magic| {
            magic == BRANCH_MAGIC.as_slice() || magic == SCHEMED_BRANCH_MAGIC.as_slice()
        }),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fluree_db_binary_index::format::class_store::{encode_records, ClassRecord, UNION_GRAPH};
    use fluree_db_binary_index::format::stats_store::StoreObjectKind;
    use fluree_db_core::index_stats::ClassStatEntry;
    use fluree_db_core::Sid;

    fn class_object(g_id: u32) -> Vec<u8> {
        let record = ClassRecord {
            g_id,
            entry: ClassStatEntry {
                class_sid: Sid::new(100, "Person"),
                count: 1,
                properties: Vec::new(),
            },
        };
        encode_records(StoreObjectKind::Segment, &[record], 1).unwrap()
    }

    /// An install reads a class union, never per-graph detail, so only the
    /// union takes room in the handoff.
    #[test]
    fn the_handoff_holds_class_unions_and_not_class_detail() {
        assert!(install_reads(
            ContentKind::StatsSketch,
            &class_object(UNION_GRAPH)
        ));
        assert!(!install_reads(ContentKind::StatsSketch, &class_object(3)));
        assert!(install_reads(ContentKind::StatsSketch, b"FSS2...."));
    }
}
