//! An incremental build initializes the integer summary and value
//! frequencies of an entry that reaches the keeping threshold, within its
//! budget, from the base index.
//!
//! Without it an entry the store holds without a summary stays unknown under
//! ordinary deltas, so any property that grows past the threshold one window
//! at a time would never get one before a full rebuild. The build reads the
//! entry's live values from the base and then applies the window, so the
//! window that crossed the threshold counts once.
//!
//! Own test binary: the threshold (50), the budget (one leaf a build) and the
//! frequency cap (60 values) are set once per process with
//! `override_thresholds`.

#![cfg(feature = "native")]

use fluree_db_api::admin::ReindexOptions;
use fluree_db_api::tx::IndexingMode;
use fluree_db_api::{Fluree, IndexConfig, IndexerConfig, NameServiceMode, TriggerIndexOptions};
use fluree_db_binary_index::format::index_root::IndexRoot;
use fluree_db_binary_index::read::stats_store_view::root_stats_with_graphs;
use fluree_db_connection::config::ConnectionConfig;
use fluree_db_core::integer_summary::IntegerSummary;
use fluree_db_core::{ContentId, ContentStore, MemoryStorage, StorageBackend};
use fluree_db_nameservice::memory::MemoryNameService;
use std::sync::Arc;
use tokio::task::LocalSet;

mod support;

const EX: &str = "http://example.org/ns/";

fn configure() {
    use fluree_db_indexer::stats::{integer_init::IntegerInitBudget, StatsThresholds};
    fluree_db_indexer::stats::override_thresholds(StatsThresholds {
        integer_min_values: 50,
        value_counts_cap: 60,
        integer_init: IntegerInitBudget {
            requests: 1,
            ..StatsThresholds::RELEASE.integer_init
        },
    });
}

fn indexer_config() -> IndexerConfig {
    IndexerConfig::small()
        .with_incremental_enabled(true)
        .with_incremental_max_commits(10_000)
}

fn start(storage: &MemoryStorage, nameservice: &MemoryNameService) -> Fluree {
    let mut fluree = Fluree::new(
        ConnectionConfig::memory(),
        storage.clone(),
        NameServiceMode::ReadWrite(Arc::new(nameservice.clone())),
    );
    let (worker, handle) = fluree_db_api::BackgroundIndexerWorker::new(
        StorageBackend::Managed(Arc::new(storage.clone())),
        Arc::new(nameservice.clone()),
        indexer_config(),
    );
    tokio::task::spawn_local(worker.run());
    fluree.set_indexing_mode(IndexingMode::Background(handle));
    fluree
}

async fn update(fluree: &Fluree, id: &str, sparql: &str) {
    fluree
        .graph(id)
        .transact()
        .sparql_update(&format!("PREFIX ex: <{EX}>\n{sparql}"))
        .index_config(IndexConfig {
            reindex_min_bytes: usize::MAX,
            reindex_max_bytes: usize::MAX,
        })
        .commit()
        .await
        .unwrap_or_else(|e| panic!("update: {e}"));
}

/// `INSERT DATA` of `ex:{prop}` on one subject per value.
fn insert(prop: &str, values: std::ops::RangeInclusive<i64>) -> String {
    let triples: Vec<String> = values
        .map(|v| format!("ex:{prop}{v} ex:{prop} {v} ."))
        .collect();
    format!("INSERT DATA {{ {} }}", triples.join(" "))
}

fn delete(prop: &str, values: std::ops::RangeInclusive<i64>) -> String {
    let triples: Vec<String> = values
        .map(|v| format!("ex:{prop}{v} ex:{prop} {v} ."))
        .collect();
    format!("DELETE DATA {{ {} }}", triples.join(" "))
}

async fn load_root(fluree: &Fluree, id: &str, root_id: &ContentId) -> IndexRoot {
    let cs = fluree.content_store(&fluree.storage_namespace(id).await.unwrap());
    let mut root = IndexRoot::decode(&cs.get(root_id).await.unwrap()).unwrap();
    root.stats = root_stats_with_graphs(cs.as_ref(), &root).await.unwrap();
    root
}

async fn index(fluree: &Fluree, id: &str) -> IndexRoot {
    let res = fluree
        .trigger_index(id, TriggerIndexOptions::default())
        .await
        .expect("trigger_index");
    load_root(fluree, id, &res.root_id.expect("root")).await
}

/// The default graph's entry for `ex:{local}`.
fn entry<'a>(
    root: &'a IndexRoot,
    local: &str,
) -> Option<&'a fluree_db_core::GraphPropertyStatEntry> {
    let (&ns, _) = root
        .namespace_codes
        .iter()
        .find(|(_, prefix)| prefix.as_str() == EX)
        .expect("namespace");
    let p_id = root
        .predicate_sids
        .iter()
        .position(|(code, name)| *code == ns && name == local)
        .expect("predicate") as u32;
    let graphs = root.stats.as_ref().unwrap().graphs.as_ref().unwrap();
    let graph = graphs.iter().find(|g| g.g_id == 0).unwrap();
    graph.properties.iter().find(|p| p.p_id == p_id)
}

/// The default graph's summary for `ex:{local}`.
fn summary(root: &IndexRoot, local: &str) -> Option<IntegerSummary> {
    entry(root, local).and_then(|p| p.integers.as_deref().copied())
}

/// The integer values of the default graph's table for `ex:{local}`, each
/// on one subject.
fn table(root: &IndexRoot, local: &str) -> Option<Vec<i64>> {
    let t = entry(root, local)?.values.as_ref()?;
    assert!(t.counts.values().iter().all(|v| v.count == 1));
    Some(
        t.counts
            .values()
            .iter()
            .map(|v| fluree_db_core::value_id::ObjKey::from_u64(v.o_key).decode_i64())
            .collect(),
    )
}

fn values(range: std::ops::RangeInclusive<i64>) -> Option<Vec<i64>> {
    Some(range.collect())
}

fn integers(values: std::ops::RangeInclusive<i64>) -> Option<IntegerSummary> {
    let n = values.clone().count() as u64;
    Some(IntegerSummary {
        integers: n,
        others: 0,
        sum: values.map(i128::from).sum(),
    })
}

#[tokio::test(flavor = "current_thread")]
async fn a_crossing_entry_is_initialized_within_the_budget_and_counted_once() {
    configure();
    let local = LocalSet::new();
    local
        .run_until(async {
            let storage = MemoryStorage::new();
            let nameservice = MemoryNameService::new();
            let fluree = start(&storage, &nameservice);
            let id = "intsum-init:main";
            fluree.create_ledger(id).await.unwrap();

            // Below the threshold: the store holds both without summaries.
            update(&fluree, id, &insert("n", 1..=10)).await;
            update(&fluree, id, &insert("m", 101..=110)).await;
            let root = index(&fluree, id).await;
            assert_eq!(summary(&root, "n"), None);
            assert_eq!(summary(&root, "m"), None);

            // One window takes both to 50. The budget covers one base read.
            update(&fluree, id, &insert("n", 11..=50)).await;
            update(&fluree, id, &insert("m", 111..=150)).await;
            let root = index(&fluree, id).await;
            let (n, m) = (summary(&root, "n"), summary(&root, "m"));
            let known = [n, m].iter().filter(|s| s.is_some()).count();
            assert_eq!(known, 1, "one initialized, one deferred: n={n:?} m={m:?}");
            assert!(
                n == integers(1..=50) || m == integers(101..=150),
                "the initialized one counts its base and its window once: n={n:?} m={m:?}"
            );

            // The next window initializes the deferred one.
            update(
                &fluree,
                id,
                &format!("{} ; {}", insert("n", 51..=51), insert("m", 151..=151)),
            )
            .await;
            let root = index(&fluree, id).await;
            assert_eq!(summary(&root, "n"), integers(1..=51));
            assert_eq!(summary(&root, "m"), integers(101..=151));
            assert_eq!(table(&root, "n"), values(1..=51));
            assert_eq!(table(&root, "m"), values(101..=151));
            let rebuilt = fluree
                .reindex(
                    id,
                    ReindexOptions::default().with_indexer_config(indexer_config()),
                )
                .await
                .unwrap();
            let rebuilt = load_root(&fluree, id, &rebuilt.root_id).await;
            assert_eq!(summary(&rebuilt, "n"), integers(1..=51));
            assert_eq!(summary(&rebuilt, "m"), integers(101..=151));
            assert_eq!(table(&rebuilt, "n"), values(1..=51));

            // Kept down to half the threshold, then dropped.
            update(&fluree, id, &delete("n", 1..=26)).await;
            let root = index(&fluree, id).await;
            assert_eq!(summary(&root, "n"), integers(27..=51), "25 values: kept");
            update(&fluree, id, &delete("n", 27..=27)).await;
            let root = index(&fluree, id).await;
            assert_eq!(summary(&root, "n"), None, "24 values: dropped");
            assert_eq!(table(&root, "n"), None, "24 values: dropped");
        })
        .await;
}

/// An entry past the cap is declined, and stays declined as it shrinks
/// below it again: only a full rebuild, which sees the whole population,
/// counts it afresh. Its integer summary is independent of the cap.
#[tokio::test(flavor = "current_thread")]
async fn an_entry_past_the_cap_stays_declined_until_a_rebuild() {
    configure();
    let local = LocalSet::new();
    local
        .run_until(async {
            let storage = MemoryStorage::new();
            let nameservice = MemoryNameService::new();
            let fluree = start(&storage, &nameservice);
            let id = "values-cap:main";
            fluree.create_ledger(id).await.unwrap();
            update(&fluree, id, &insert("n", 1..=60)).await;
            let root = index(&fluree, id).await;
            assert_eq!(table(&root, "n"), values(1..=60), "at the cap");

            update(&fluree, id, &insert("n", 61..=61)).await;
            let root = index(&fluree, id).await;
            assert_eq!(table(&root, "n"), None, "one past it");
            assert_eq!(summary(&root, "n"), integers(1..=61));

            update(&fluree, id, &delete("n", 1..=5)).await;
            let root = index(&fluree, id).await;
            assert_eq!(table(&root, "n"), None, "below the cap, still declined");
            assert_eq!(summary(&root, "n"), integers(6..=61));
            // A base below the cap now: still declined, not read again.
            update(&fluree, id, &insert("n", 62..=62)).await;
            let root = index(&fluree, id).await;
            assert_eq!(table(&root, "n"), None, "a later window, still declined");

            let rebuilt = fluree
                .reindex(
                    id,
                    ReindexOptions::default().with_indexer_config(indexer_config()),
                )
                .await
                .unwrap();
            let rebuilt = load_root(&fluree, id, &rebuilt.root_id).await;
            assert_eq!(table(&rebuilt, "n"), values(6..=62), "counted afresh");
        })
        .await;
}
