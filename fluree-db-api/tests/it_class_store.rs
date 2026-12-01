//! Class tables that outgrow the index root move to the statistics store's
//! class family: a full rebuild past each budget writes them there, and they
//! read back exactly as the inline build's.

use fluree_db_api::{Fluree, FlureeBuilder, ReindexOptions};
use fluree_db_binary_index::format::class_store::{ClassObject, ClassRecord, UNION_GRAPH};
use fluree_db_binary_index::IndexRoot;
use fluree_db_core::index_stats::{ClassPlacement, ClassStatEntry};
use fluree_db_core::{ContentStore as _, GraphId};
use fluree_db_indexer::{IndexerConfig, StatsCompactionPolicy};

const LEDGER: &str = "it/class-store:main";

/// Six named graphs of typed documents and people, in one TriG file.
fn trig() -> String {
    let mut out = String::from("@prefix ex: <http://example.org/> .\n");
    for g in 0..6 {
        out.push_str(&format!("ex:g{g} {{\n"));
        for d in 0..5 {
            out.push_str(&format!(
                "  ex:d{g}-{d} a ex:Document ; ex:title \"t{d}\" ; ex:author ex:p{g}-{d} .\n  \
                 ex:p{g}-{d} a ex:Person ; ex:name \"n{d}\"@en .\n"
            ));
        }
        out.push_str("}\n");
    }
    out
}

async fn root(fluree: &Fluree) -> IndexRoot {
    let record = fluree.nameservice().lookup(LEDGER).await.unwrap().unwrap();
    let cs = fluree.branched_content_store(LEDGER).await.unwrap();
    IndexRoot::decode(
        &cs.get(record.index_head_id.as_ref().unwrap())
            .await
            .unwrap(),
    )
    .unwrap()
}

async fn stored_records(fluree: &Fluree, root: &IndexRoot) -> Vec<ClassRecord> {
    let cs = fluree.branched_content_store(LEDGER).await.unwrap();
    let mut out = Vec::new();
    for cid in root.class_store.as_ref().expect("a class store").cids() {
        out.extend(
            ClassObject::decode(&cs.get(cid).await.unwrap())
                .unwrap()
                .records,
        );
    }
    out.sort_by_key(ClassRecord::key);
    out
}

async fn reindex(fluree: &Fluree, detail: usize, union: usize) -> IndexRoot {
    let config = IndexerConfig::default().with_stats_compaction(StatsCompactionPolicy {
        class_detail_inline_bytes: detail,
        class_union_inline_bytes: union,
        ..StatsCompactionPolicy::default()
    });
    fluree
        .reindex(
            LEDGER,
            ReindexOptions::default().with_indexer_config(config),
        )
        .await
        .unwrap();
    root(fluree).await
}

#[tokio::test]
async fn class_tables_past_their_budgets_move_to_the_store_and_read_back() {
    let dir = tempfile::tempdir().unwrap();
    let src = tempfile::tempdir().unwrap();
    std::fs::write(src.path().join("docs.trig"), trig()).unwrap();
    let fluree = FlureeBuilder::file(dir.path().to_string_lossy().to_string())
        .without_indexing()
        .build()
        .unwrap();
    fluree
        .create(LEDGER)
        .import(src.path())
        .execute()
        .await
        .unwrap();

    // Inline, as every ledger under the budgets: the per-graph tables and
    // the union in the root.
    let inline = reindex(&fluree, 1 << 20, 1 << 20).await;
    let stats = inline.stats.clone().unwrap();
    assert_eq!(stats.class_placement, ClassPlacement::Inline);
    assert!(inline.class_store.is_none());
    let union = stats.classes.clone().expect("a union");
    let mut detail: Vec<(GraphId, Vec<ClassStatEntry>)> = stats
        .per_graph_classes()
        .map(|(g_id, classes)| (g_id, classes.to_vec()))
        .collect();
    detail.sort_by_key(|(g_id, _)| *g_id);
    assert!(detail.len() >= 6, "{detail:?}");
    let detail_records: Vec<ClassRecord> = detail
        .iter()
        .flat_map(|(g_id, classes)| {
            classes.iter().map(|entry| ClassRecord {
                g_id: *g_id,
                entry: entry.clone(),
            })
        })
        .collect();

    // Per-graph tables past their budget: in the store, the union inline.
    let spilled = reindex(&fluree, 1, 1 << 20).await;
    let stats = spilled.stats.clone().unwrap();
    assert_eq!(stats.class_placement, ClassPlacement::DetailInStore);
    assert_eq!(stats.per_graph_classes().count(), 0);
    assert_eq!(stats.classes.as_ref(), Some(&union));
    assert_eq!(stored_records(&fluree, &spilled).await, detail_records);
    assert!(spilled.all_cas_ids().iter().any(|cid| spilled
        .class_store
        .as_ref()
        .unwrap()
        .cids()
        .any(|c| c == cid)));

    // The union past its own budget too: both in the store.
    let all = reindex(&fluree, 1, 1).await;
    let stats = all.stats.clone().unwrap();
    assert_eq!(stats.class_placement, ClassPlacement::AllInStore);
    assert!(stats.classes.is_none());
    let records = stored_records(&fluree, &all).await;
    let (stored_detail, stored_union): (Vec<_>, Vec<_>) =
        records.into_iter().partition(|r| r.g_id != UNION_GRAPH);
    assert_eq!(stored_detail, detail_records);
    let stored_union: Vec<ClassStatEntry> = stored_union.into_iter().map(|r| r.entry).collect();
    assert_eq!(stored_union, union);

    // A rebuild within the budgets again brings them back inline.
    let back = reindex(&fluree, 1 << 20, 1 << 20).await;
    assert_eq!(back.stats.unwrap().class_placement, ClassPlacement::Inline);
    assert!(back.class_store.is_none());
}
