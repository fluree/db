//! Each stats entry's integer summary and value frequencies are exact after
//! every kind of build.
//!
//! An incremental build moves a summary by the live-state change each record
//! makes, a full rebuild counts the deduplicated live facts, and an import
//! counts its SPOT merge's unique facts. All three must agree with each other
//! and with the data; these tests compare an incremental build's summaries to
//! a full rebuild's of the same ledger at every step, and pin hand-computed
//! values for the entries the steps change.
//!
//! The steps cover what a summary cannot learn from an op's sign:
//! reasserting a present fact, retracting an absent one, a value changing
//! type, deleting a property's last non-integer value, values at the i64
//! extremes, and a graph dropped and written afresh in one commit. A tiny
//! compaction policy runs the store through compaction and segment splits,
//! and a restart makes the next build read everything back from storage.
//!
//! Own test binary: every test keeps a summary for every entry, which the
//! threshold set once per process with `override_thresholds` decides.

#![cfg(feature = "native")]

use fluree_db_api::admin::ReindexOptions;
use fluree_db_api::tx::IndexingMode;
use fluree_db_api::{
    Fluree, FlureeBuilder, IndexConfig, IndexerConfig, NameServiceMode, TriggerIndexOptions,
};
use fluree_db_binary_index::format::index_root::IndexRoot;
use fluree_db_binary_index::read::stats_store_view::root_stats_with_graphs;
use fluree_db_connection::config::ConnectionConfig;
use fluree_db_core::integer_summary::IntegerSummary;
use fluree_db_core::{ContentId, ContentStore, GraphId, MemoryStorage, StorageBackend};
use fluree_db_indexer::StatsCompactionPolicy;
use fluree_db_nameservice::memory::MemoryNameService;
use std::collections::BTreeMap;
use std::sync::Arc;
use tokio::task::LocalSet;

mod support;

const EX: &str = "http://example.org/ns/";
const G1: &str = "http://example.org/ns/g1";

fn collect_everywhere() {
    fluree_db_indexer::stats::override_thresholds(fluree_db_indexer::stats::StatsThresholds {
        integer_min_values: 0,
        ..fluree_db_indexer::stats::StatsThresholds::RELEASE
    });
}

fn indexer_config() -> IndexerConfig {
    IndexerConfig::small()
        .with_leaflet_rows(10)
        .with_leaf_rows(20)
        .with_incremental_enabled(true)
        .with_incremental_max_commits(10_000)
        .with_stats_compaction(StatsCompactionPolicy {
            hot_threshold_entries: 2,
            hot_ceiling_entries: 4,
            normal_steps: 1,
            segment_target_entries: 3,
            ..fluree_db_indexer::StatsCompactionPolicy::default()
        })
}

fn no_auto_index() -> IndexConfig {
    IndexConfig {
        reindex_min_bytes: usize::MAX,
        reindex_max_bytes: usize::MAX,
    }
}

type Storage = MemoryStorage;

fn start(storage: &Storage, nameservice: &MemoryNameService) -> Fluree {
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

async fn update(fluree: &Fluree, ledger_id: &str, sparql: &str) {
    fluree
        .graph(ledger_id)
        .transact()
        .sparql_update(&format!("PREFIX ex: <{EX}>\n{sparql}"))
        .index_config(no_auto_index())
        .commit()
        .await
        .unwrap_or_else(|e| panic!("update {sparql}: {e}"));
}

async fn load_root(fluree: &Fluree, ledger_id: &str, root_id: &ContentId) -> IndexRoot {
    let cs = fluree.content_store(&fluree.storage_namespace(ledger_id).await.unwrap());
    let bytes = cs.get(root_id).await.expect("root bytes");
    let mut root = IndexRoot::decode(&bytes).expect("decode root");
    root.stats = root_stats_with_graphs(cs.as_ref(), &root)
        .await
        .expect("statistics store");
    root
}

async fn index(fluree: &Fluree, ledger_id: &str) -> IndexRoot {
    let res = fluree
        .trigger_index(ledger_id, TriggerIndexOptions::default())
        .await
        .expect("trigger_index");
    load_root(fluree, ledger_id, &res.root_id.expect("root id")).await
}

async fn reindex(fluree: &Fluree, ledger_id: &str) -> IndexRoot {
    let res = fluree
        .reindex(
            ledger_id,
            ReindexOptions::default().with_indexer_config(indexer_config()),
        )
        .await
        .expect("reindex");
    load_root(fluree, ledger_id, &res.root_id).await
}

type Summaries = BTreeMap<(GraphId, u32), Option<IntegerSummary>>;

fn summaries(root: &IndexRoot) -> Summaries {
    root.stats
        .as_ref()
        .and_then(|s| s.graphs.as_ref())
        .expect("per-graph stats")
        .iter()
        .flat_map(|g| {
            g.properties
                .iter()
                .map(move |p| ((g.g_id, p.p_id), p.integers.as_deref().copied()))
        })
        .collect()
}

/// An entry's frequency table, comparable across rebuilds: an inline value
/// keeps its key, a dictionary handle (which a full rebuild assigns afresh)
/// only its type and count. `None` is unknown or declined.
type Table = Option<Vec<(u16, Option<u64>, u64)>>;

fn table_of(p: &fluree_db_core::GraphPropertyStatEntry) -> Table {
    use fluree_db_core::o_type::{DecodeKind, OType};
    let t = p.values.as_ref()?;
    assert!(t.exact, "a root's table is exact");
    let mut out: Vec<_> = t
        .counts
        .values()
        .iter()
        .map(|v| {
            let handle = matches!(
                OType::from_u16(v.o_type).decode_kind(),
                DecodeKind::IriRef | DecodeKind::StringDict | DecodeKind::TripleTermDict
            );
            (v.o_type, (!handle).then_some(v.o_key), v.count)
        })
        .collect();
    out.sort_unstable();
    Some(out)
}

fn tables(root: &IndexRoot) -> BTreeMap<(GraphId, u32), Table> {
    root.stats
        .as_ref()
        .and_then(|s| s.graphs.as_ref())
        .expect("per-graph stats")
        .iter()
        .flat_map(|g| {
            g.properties
                .iter()
                .map(move |p| ((g.g_id, p.p_id), table_of(p)))
        })
        .collect()
}

/// An entry's distinct-value count.
fn ndv(root: &IndexRoot, key: (GraphId, u32)) -> u64 {
    root.stats
        .as_ref()
        .and_then(|s| s.graph_property(key.0, key.1))
        .expect("entry")
        .ndv_values
}

/// The table of inline integers `(value, count)`.
fn ints(values: &[(i64, u64)]) -> Table {
    let int = fluree_db_core::o_type::OType::XSD_INTEGER.as_u16();
    let mut out: Vec<_> = values
        .iter()
        .map(|&(v, n)| {
            (
                int,
                Some(fluree_db_core::value_id::ObjKey::encode_i64(v).as_u64()),
                n,
            )
        })
        .collect();
    out.sort_unstable();
    Some(out)
}

/// [`summaries`] of the user graphs, keyed by graph IRI and predicate local
/// name: a full rebuild assigns its own ids and namespace splits.
///
/// The txn-meta graph is left out: a full rebuild re-derives each commit's
/// `db:asserts` from the default graph's ops alone, so its commit metadata can
/// differ from what the commits recorded (a divergence in the data, which the
/// summaries faithfully describe on both sides).
fn user_summaries(root: &IndexRoot) -> BTreeMap<(String, String), (Option<IntegerSummary>, Table)> {
    let graph = |g_id: GraphId| match g_id {
        0 => Some("default".to_string()),
        g => {
            Some(root.graph_iris[g as usize - 1].clone()).filter(|iri| !iri.ends_with("#txn-meta"))
        }
    };
    let local = |p_id: u32| {
        let name = &root.predicate_sids[p_id as usize].1;
        name.rsplit(['/', '#']).next().unwrap_or(name).to_string()
    };
    let tables = tables(root);
    summaries(root)
        .into_iter()
        .filter_map(|(key @ (g_id, p_id), s)| {
            Some(((graph(g_id)?, local(p_id)), (s, tables[&key].clone())))
        })
        .collect()
}

fn p_id(root: &IndexRoot, local: &str) -> u32 {
    let (&ns, _) = root
        .namespace_codes
        .iter()
        .find(|(_, prefix)| prefix.as_str() == EX)
        .expect("example namespace");
    root.predicate_sids
        .iter()
        .position(|(code, name)| *code == ns && name == local)
        .unwrap_or_else(|| panic!("predicate {local}")) as u32
}

fn g_id(root: &IndexRoot, iri: &str) -> GraphId {
    root.graph_iris
        .iter()
        .position(|g| g == iri)
        .map(|slot| slot as GraphId + 1)
        .unwrap_or_else(|| panic!("graph {iri}"))
}

fn summary(integers: u64, others: u64, sum: i128) -> Option<IntegerSummary> {
    Some(IntegerSummary {
        integers,
        others,
        sum,
    })
}

/// The ledger a full rebuild of each step is taken from: it receives every
/// update [`update_both`] makes, and only ever full rebuilds, so the ledger
/// under test keeps a purely incremental history through every step.
const REFERENCE: &str = "intsum-reference:main";

async fn update_both(fluree: &Fluree, ledger_id: &str, sparql: &str) {
    update(fluree, ledger_id, sparql).await;
    update(fluree, REFERENCE, sparql).await;
}

/// The incremental root's summaries equal a full rebuild's of the same
/// history, and every entry has one: with the threshold at 0 an unknown
/// entry is a collection bug.
async fn assert_matches_rebuild(fluree: &Fluree, incremental: &IndexRoot, step: &str) {
    let got = summaries(incremental);
    let unknown: Vec<_> = got.iter().filter(|(_, s)| s.is_none()).collect();
    assert!(
        unknown.is_empty(),
        "{step}: entries without a summary: {unknown:?}"
    );
    let unknown: Vec<_> = tables(incremental)
        .into_iter()
        .filter(|(_, t)| t.is_none())
        .collect();
    assert!(
        unknown.is_empty(),
        "{step}: entries without a table: {unknown:?}"
    );
    let rebuilt = reindex(fluree, REFERENCE).await;
    assert_eq!(
        user_summaries(incremental),
        user_summaries(&rebuilt),
        "{step}: incremental vs full rebuild"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn incremental_summaries_match_a_full_rebuild_through_every_kind_of_change() {
    collect_everywhere();
    let local = LocalSet::new();
    local
        .run_until(async {
            let storage = Storage::new();
            let nameservice = MemoryNameService::new();
            let fluree = start(&storage, &nameservice);
            let id = "intsum:main";
            fluree.create_ledger(id).await.expect("create");
            fluree.create_ledger(REFERENCE).await.expect("create");

            update_both(
                &fluree,
                id,
                &format!(
                    "INSERT DATA {{
                       ex:s0 ex:n 0 . ex:s1 ex:n 1 . ex:s2 ex:n 2 . ex:s3 ex:n 3 . ex:s4 ex:n 4 .
                       ex:m1 ex:mix 1 . ex:m2 ex:mix 2 . ex:m3 ex:mix \"a\" .
                       ex:b1 ex:big {max} . ex:b2 ex:big {max} . ex:b3 ex:big {min} .
                       GRAPH <{G1}> {{ ex:t1 ex:n 100 . ex:t2 ex:n 200 }}
                     }}",
                    max = i64::MAX,
                    min = i64::MIN,
                ),
            )
            .await;
            let root = index(&fluree, id).await;
            let (n, mix, big) = (p_id(&root, "n"), p_id(&root, "mix"), p_id(&root, "big"));
            let g1 = g_id(&root, G1);
            let s = summaries(&root);
            assert_eq!(s[&(0, n)], summary(5, 0, 10));
            assert_eq!(s[&(0, mix)], summary(2, 1, 3));
            // MAX + MAX + MIN.
            assert_eq!(s[&(0, big)], summary(3, 0, i128::from(i64::MAX) - 1));
            assert_eq!(s[&(g1, n)], summary(2, 0, 300));
            let t = tables(&root);
            assert_eq!(t[&(0, n)], ints(&[(0, 1), (1, 1), (2, 1), (3, 1), (4, 1)]));
            assert_eq!(t[&(0, big)], ints(&[(i64::MAX, 2), (i64::MIN, 1)]));
            assert_matches_rebuild(&fluree, &root, "first build").await;

            // Reassert a present fact and retract an absent one: no change.
            // Retract one value, change another's type, and delete the last
            // non-integer of `ex:mix`. Drop g1 and write it afresh.
            update_both(
                &fluree,
                id,
                &format!(
                    "INSERT DATA {{ ex:s1 ex:n 1 }} ;
                     DELETE DATA {{ ex:s1 ex:n 999 }} ;
                     DELETE DATA {{ ex:s2 ex:n 2 }} ;
                     DELETE DATA {{ ex:s3 ex:n 3 }} ; INSERT DATA {{ ex:s3 ex:n \"three\" }} ;
                     DELETE DATA {{ ex:m3 ex:mix \"a\" }} ;
                     DROP GRAPH <{G1}> ;
                     INSERT DATA {{ GRAPH <{G1}> {{ ex:t9 ex:n 7 }} }}"
                ),
            )
            .await;
            let root = index(&fluree, id).await;
            let s = summaries(&root);
            assert_eq!(s[&(0, n)], summary(3, 1, 5), "0, 1, 4 and \"three\"");
            assert_eq!(s[&(0, mix)], summary(2, 0, 3), "eligible again");
            assert_eq!(s[&(g1, n)], summary(1, 0, 7), "the recreated graph only");
            let t = tables(&root);
            assert_eq!(
                ndv(&root, (0, n)),
                4,
                "exact: 0, 1, 4 and \"three\", below the five values ever seen"
            );
            assert_eq!(
                t[&(0, mix)],
                ints(&[(1, 1), (2, 1)]),
                "a deleted string leaves the table"
            );
            assert_eq!(t[&(g1, n)], ints(&[(7, 1)]), "the recreated graph only");
            assert_matches_rebuild(&fluree, &root, "changes").await;

            // Many entries across graphs, so the store compacts and splits.
            let mut many = String::from("INSERT DATA {");
            for i in 0..12 {
                many.push_str(&format!(
                    " ex:w{i} ex:p{i} {i} . ex:w{i} ex:q{i} \"v{i}\" ."
                ));
            }
            many.push_str(&format!(" GRAPH <{G1}> {{ ex:t9 ex:n -7 }} }}"));
            update_both(&fluree, id, &many).await;
            let root = index(&fluree, id).await;
            assert_eq!(summaries(&root)[&(g1, n)], summary(2, 0, 0));
            assert_matches_rebuild(&fluree, &root, "compaction").await;

            // After a restart the next build reads every summary from storage.
            drop(fluree);
            let fluree = start(&storage, &nameservice);
            update_both(
                &fluree,
                id,
                "DELETE DATA { ex:b1 ex:big 9223372036854775807 }",
            )
            .await;
            let root = index(&fluree, id).await;
            assert_eq!(summaries(&root)[&(0, big)], summary(2, 0, -1));
            assert_eq!(
                tables(&root)[&(0, big)],
                ints(&[(i64::MAX, 1), (i64::MIN, 1)])
            );
            assert_matches_rebuild(&fluree, &root, "restart").await;
        })
        .await;
}

/// An import's summaries come from its deduplicated SPOT merge: a statement
/// repeated across chunks counts once, and a full rebuild of the imported
/// ledger agrees.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_import_counts_each_duplicated_statement_once() {
    use std::fmt::Write as _;
    collect_everywhere();
    let dir = tempfile::tempdir().expect("tmpdir");
    let mut ttl = format!("@prefix ex: <{EX}> .\n");
    let dups = "ex:d1 ex:n 5 .\nex:d2 ex:n -3 .\n";
    ttl.push_str(dups);
    for i in 0..12_000 {
        let _ = writeln!(
            ttl,
            "ex:f{i} ex:desc \"padding that pushes the trailing duplicates into a later import chunk\" ."
        );
    }
    ttl.push_str(dups);
    ttl.push_str("ex:d3 ex:n \"text\" .\n");
    assert!(ttl.len() > 1024 * 1024, "fixture must exceed one chunk");
    let data = dir.path().join("data.ttl");
    std::fs::write(&data, ttl).expect("write data");

    let fluree = FlureeBuilder::file(dir.path().join("db").to_string_lossy().to_string())
        .build()
        .expect("build Fluree");
    let id = "intsum-import:main";
    let result = fluree
        .create(id)
        .import(&data)
        .threads(2)
        .chunk_size_mb(1)
        .memory_budget_mb(256)
        .collect_id_stats(true)
        .execute()
        .await
        .expect("import");
    assert!(
        result.t > 1,
        "vacuous unless the file was split: {} chunk(s)",
        result.t
    );
    assert_eq!(result.duplicates_removed, 2, "two duplicated statements");

    let ledger = fluree.ledger(id).await.expect("load");
    let root_id = ledger.snapshot.index_root_id().expect("indexed").clone();
    let root = load_root(&fluree, id, &root_id).await;
    let imported = summaries(&root);
    let imported_user = user_summaries(&root);
    assert_eq!(
        imported[&(0, p_id(&root, "n"))],
        summary(2, 1, 2),
        "each copy of a duplicated statement counts once"
    );
    assert_eq!(imported[&(0, p_id(&root, "desc"))], summary(0, 12_000, 0));
    let t = tables(&root);
    let n = t[&(0, p_id(&root, "n"))]
        .as_ref()
        .expect("a table for ex:n");
    assert_eq!(
        n.iter().map(|&(_, _, c)| c).sum::<u64>(),
        3,
        "each copy of a duplicated statement counts once"
    );
    assert_eq!(
        t[&(0, p_id(&root, "desc"))].as_ref().map(Vec::len),
        Some(1),
        "one repeated string"
    );

    let rebuilt = fluree
        .reindex(id, ReindexOptions::default())
        .await
        .expect("reindex");
    let rebuilt = load_root(&fluree, id, &rebuilt.root_id).await;
    assert_eq!(
        imported_user,
        user_summaries(&rebuilt),
        "import vs full rebuild"
    );
}

/// The planner estimates a constant object from its value's live rows: a
/// skewed property ranks its common and rare values apart, through the
/// index's decoded IRIs and literals, where its mean would rank them alike.
#[tokio::test(flavor = "current_thread")]
async fn a_constant_object_is_estimated_from_its_value_count() {
    collect_everywhere();
    let local = LocalSet::new();
    local
        .run_until(async {
            let storage = Storage::new();
            let nameservice = MemoryNameService::new();
            let fluree = start(&storage, &nameservice);
            let id = "values-plan:main";
            fluree.create_ledger(id).await.expect("create");
            let mut data = String::from("INSERT DATA {");
            for i in 0..40 {
                data.push_str(&format!(" ex:p{i} ex:country ex:US ; ex:size 9 ."));
            }
            for i in 0..2 {
                data.push_str(&format!(" ex:q{i} ex:country ex:DE ; ex:size 1 ."));
            }
            data.push_str(" }");
            update(&fluree, id, &data).await;
            index(&fluree, id).await;

            let db = fluree.db(id).await.expect("db");
            let estimate = |o: &'static str| {
                let fluree = &fluree;
                let db = &db;
                async move {
                    let q = format!("PREFIX ex: <{EX}> SELECT ?s WHERE {{ ?s {o} }}");
                    let explained = fluree.explain_sparql(db, &q).await.expect("explain");
                    explained["plan"]["logical"][0]["estimate"]["row-count"].clone()
                }
            };
            assert_eq!(estimate("ex:country ex:US").await, serde_json::json!(40));
            assert_eq!(estimate("ex:country ex:DE").await, serde_json::json!(2));
            assert_eq!(estimate("ex:size 9").await, serde_json::json!(40));
            assert_eq!(
                estimate("ex:country ex:FR").await,
                serde_json::json!(1),
                "a value the table lacks"
            );
        })
        .await;
}
