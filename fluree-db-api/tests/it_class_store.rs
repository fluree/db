//! Class tables that outgrow the index root move to the statistics store's
//! class family: a full rebuild past each budget writes them there, and they
//! read back exactly as the inline build's.

use crate::support::span_capture;
use fluree_db_api::{Fluree, FlureeBuilder, ReindexOptions};
use fluree_db_binary_index::format::class_store::{ClassObject, ClassRecord, UNION_GRAPH};
use fluree_db_binary_index::IndexRoot;
use fluree_db_core::index_stats::{ClassPlacement, ClassStatEntry};
use fluree_db_core::{ContentStore as _, GraphId};
use fluree_db_indexer::{IndexerConfig, StatsCompactionPolicy};

const LEDGER: &str = "it/class-store:main";
/// The same data, its class tables always inline.
const INLINE: &str = "it/class-store-inline:main";

/// Six named graphs of typed documents and people, and four documents in
/// the default graph, in one TriG file.
fn trig() -> String {
    let mut out = String::from("@prefix ex: <http://example.org/> .\n");
    for d in 0..4 {
        out.push_str(&format!(
            "ex:root-{d} a ex:Document ; ex:title \"r{d}\" ; ex:author ex:p0-0 .\n"
        ));
    }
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

async fn root_of(fluree: &Fluree, ledger: &str) -> IndexRoot {
    let record = fluree.nameservice().lookup(ledger).await.unwrap().unwrap();
    let cs = fluree.branched_content_store(ledger).await.unwrap();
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
    reindex_ledger(fluree, LEDGER, detail, union).await
}

async fn reindex_ledger(fluree: &Fluree, ledger: &str, detail: usize, union: usize) -> IndexRoot {
    let config = IndexerConfig::default().with_stats_compaction(StatsCompactionPolicy {
        class_detail_inline_bytes: detail,
        class_union_inline_bytes: union,
        ..StatsCompactionPolicy::default()
    });
    fluree
        .reindex(
            ledger,
            ReindexOptions::default().with_indexer_config(config),
        )
        .await
        .unwrap();
    root_of(fluree, ledger).await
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

/// `COUNT(*)` of document titles in the default graph: the class-property
/// count lane, answered from the graph's class table.
const COUNT_TITLES: &str = "PREFIX ex: <http://example.org/> \
     SELECT (COUNT(*) AS ?c) WHERE { ?s a ex:Document . ?s ex:title ?t }";
const CLASS_COUNT_SITE: &str = "COUNT class-property";

/// The title count, and whether the class-table lane answered it.
async fn count_titles(fluree: &Fluree) -> (serde_json::Value, bool) {
    let (rows, fired, _) = run_traced(fluree, COUNT_TITLES, CLASS_COUNT_SITE).await;
    (rows, fired)
}

/// `query`'s rows, whether fast-path `site` answered it, and how many times
/// a store read class tables for it.
async fn run_traced(fluree: &Fluree, query: &str, site: &str) -> (serde_json::Value, bool, usize) {
    let (spans, guard) = span_capture::init_test_tracing();
    let db = fluree.db(LEDGER).await.unwrap();
    let rows = fluree
        .query(&db, query)
        .await
        .unwrap()
        .to_jsonld(&db.snapshot)
        .unwrap();
    let fired = spans.find_events("fast-path outcome").iter().any(|e| {
        e.fields.get("site").map(String::as_str) == Some(site)
            && e.fields.get("outcome").map(String::as_str) == Some("proceed")
    });
    let class_reads = spans
        .find_events("class tables read from the statistics store")
        .len();
    drop(guard);
    (rows, fired, class_reads)
}

/// The default graph's class section of ledger-info, merged with novelty
/// by the fast merge and by the full one.
async fn default_graph_classes(fluree: &Fluree) -> [serde_json::Value; 2] {
    default_graph_classes_of(fluree, LEDGER).await
}

async fn default_graph_classes_of(fluree: &Fluree, ledger: &str) -> [serde_json::Value; 2] {
    let mut out = [serde_json::Value::Null, serde_json::Value::Null];
    for (i, realtime) in [false, true].into_iter().enumerate() {
        let info = fluree
            .ledger_info(ledger)
            .with_realtime_property_details(realtime)
            .execute()
            .await
            .unwrap();
        out[i] = info["stats"]["classes"].clone();
    }
    out
}

async fn insert_document(fluree: &Fluree, ledger: &str) {
    let handle = fluree.ledger_cached(ledger).await.unwrap();
    fluree
        .stage(&handle)
        .sparql_update(
            "PREFIX ex: <http://example.org/> \
             INSERT DATA { ex:new a ex:Document ; ex:title \"n\"@en ; ex:author ex:p0-0 }",
        )
        .execute()
        .await
        .unwrap();
}

#[tokio::test]
async fn class_tables_in_the_store_serve_queries_ledger_info_and_installs() {
    let dir = tempfile::tempdir().unwrap();
    let src = tempfile::tempdir().unwrap();
    std::fs::write(src.path().join("docs.trig"), trig()).unwrap();
    let path = dir.path().to_string_lossy().to_string();
    let fluree = FlureeBuilder::file(path.clone())
        .without_indexing()
        .build()
        .unwrap();
    for ledger in [LEDGER, INLINE] {
        fluree
            .create(ledger)
            .import(src.path())
            .execute()
            .await
            .unwrap();
    }

    reindex(&fluree, 1 << 20, 1 << 20).await;
    let (count, fired) = count_titles(&fluree).await;
    assert!(fired, "the class-table lane answers inline");
    let classes = default_graph_classes(&fluree).await;
    assert!(
        classes[0]["http://example.org/Document"].is_object(),
        "{classes:?}"
    );

    // Per-graph tables in the store: the lane reads the default graph's
    // table from there, and ledger-info shows what it showed inline.
    reindex(&fluree, 1, 1 << 20).await;
    assert_eq!(count_titles(&fluree).await, (count.clone(), true));
    assert_eq!(default_graph_classes(&fluree).await, classes);

    // Novelty onto a table in the store merges as onto one inline, and the
    // reconciled fast merge to what indexing it gives. (The full merge
    // attributes a subject typed in the window twice, inline or not.)
    insert_document(&fluree, LEDGER).await;
    insert_document(&fluree, INLINE).await;
    let merged = default_graph_classes(&fluree).await;
    assert_ne!(merged, classes, "the new document counts");
    assert_eq!(merged, default_graph_classes_of(&fluree, INLINE).await);
    reindex(&fluree, 1 << 20, 1 << 20).await;
    let indexed = default_graph_classes(&fluree).await;
    assert_eq!(merged[0], indexed[0]);
    let (count, _) = count_titles(&fluree).await;
    let union = |fluree: &Fluree| {
        let fluree = fluree.clone();
        async move {
            let ledger = fluree.ledger(LEDGER).await.unwrap();
            let stats = ledger.snapshot.stats.clone().unwrap();
            (stats.class_placement, stats.classes.clone())
        }
    };
    let (_, inline_union) = union(&fluree).await;
    assert!(inline_union.is_some());

    // Everything in the store: the install that follows the build, and a
    // cold one, read the union back from there, and the lane still answers.
    reindex(&fluree, 1, 1).await;
    assert_eq!(
        union(&fluree).await,
        (ClassPlacement::AllInStore, inline_union.clone())
    );
    drop(fluree);
    let cold = FlureeBuilder::file(path)
        .without_indexing()
        .build()
        .unwrap();
    assert_eq!(
        union(&cold).await,
        (ClassPlacement::AllInStore, inline_union)
    );
    assert_eq!(count_titles(&cold).await, (count, true));
    assert_eq!(default_graph_classes(&cold).await, indexed);
}

/// A bulk import past both budgets publishes its class tables in the store,
/// exactly as an import within them keeps them inline.
#[tokio::test]
async fn a_bulk_import_past_its_budgets_publishes_class_tables_in_the_store() {
    let dir = tempfile::tempdir().unwrap();
    let src = tempfile::tempdir().unwrap();
    std::fs::write(src.path().join("docs.trig"), trig()).unwrap();
    let fluree = FlureeBuilder::file(dir.path().to_string_lossy().to_string())
        .without_indexing()
        .build()
        .unwrap();
    fluree
        .create(INLINE)
        .import(src.path())
        .execute()
        .await
        .unwrap();
    fluree
        .create(LEDGER)
        .import(src.path())
        .stats_compaction(StatsCompactionPolicy {
            class_detail_inline_bytes: 1,
            class_union_inline_bytes: 1,
            ..StatsCompactionPolicy::default()
        })
        .execute()
        .await
        .unwrap();

    let inline = root_of(&fluree, INLINE).await;
    let inline_stats = inline.stats.clone().unwrap();
    assert_eq!(inline_stats.class_placement, ClassPlacement::Inline);
    let mut expected: Vec<ClassRecord> = inline_stats
        .per_graph_classes()
        .flat_map(|(g_id, classes)| {
            classes.iter().map(move |entry| ClassRecord {
                g_id,
                entry: entry.clone(),
            })
        })
        .collect();
    expected.extend(
        inline_stats
            .classes
            .clone()
            .unwrap()
            .into_iter()
            .map(|entry| ClassRecord {
                g_id: UNION_GRAPH,
                entry,
            }),
    );
    expected.sort_by_key(ClassRecord::key);

    let spilled = root_of(&fluree, LEDGER).await;
    let stats = spilled.stats.clone().unwrap();
    assert_eq!(stats.class_placement, ClassPlacement::AllInStore);
    assert!(stats.classes.is_none());
    assert_eq!(stats.per_graph_classes().count(), 0);
    assert_eq!(stored_records(&fluree, &spilled).await, expected);

    // And it serves as the inline one does.
    assert!(count_titles(&fluree).await.1);
    assert_eq!(
        default_graph_classes(&fluree).await,
        default_graph_classes_of(&fluree, INLINE).await
    );
}

/// A lane that never reads a class table reads none from the store, though
/// it shares its operator with one that does.
#[tokio::test]
async fn lanes_that_read_no_class_table_read_none_from_the_store() {
    let dir = tempfile::tempdir().unwrap();
    let src = tempfile::tempdir().unwrap();
    std::fs::write(src.path().join("docs.trig"), trig()).unwrap();
    let path = dir.path().to_string_lossy().to_string();
    let fluree = FlureeBuilder::file(path.clone())
        .without_indexing()
        .build()
        .unwrap();
    fluree
        .create(LEDGER)
        .import(src.path())
        .execute()
        .await
        .unwrap();
    reindex(&fluree, 1, 1 << 20).await;
    drop(fluree);

    let cold = FlureeBuilder::file(path)
        .without_indexing()
        .build()
        .unwrap();
    // A star of two ordinary predicates: the count planner, no rdf:type leg.
    let (rows, fired, reads) = run_traced(
        &cold,
        "PREFIX ex: <http://example.org/> \
         SELECT (COUNT(*) AS ?n) WHERE { ?s ex:title ?t . ?s ex:author ?a }",
        "count-plan",
    )
    .await;
    assert!(fired, "{rows}");
    assert_eq!(reads, 0);
    // Whole-graph aggregates anchored on every subject, not a class.
    let (rows, fired, reads) = run_traced(
        &cold,
        "PREFIX ex: <http://example.org/> \
         SELECT (COUNT(?e) AS ?n) (COUNT(?t) AS ?m) \
         WHERE { { SELECT DISTINCT ?e WHERE { ?e ?p ?o } } OPTIONAL { ?e ex:title ?t } }",
        "whole-graph scalar aggregates",
    )
    .await;
    assert!(fired, "{rows}");
    assert_eq!(reads, 0);
    // The class-property count does read it.
    let (_, fired, reads) = run_traced(&cold, COUNT_TITLES, CLASS_COUNT_SITE).await;
    assert!(fired);
    assert_eq!(reads, 1);
}

const G1: &str = "http://example.org/g1";

/// Class A in one named graph, B in another, and C in both.
fn two_graphs() -> String {
    format!(
        "@prefix ex: <http://example.org/> .\n\
         <{G1}> {{ ex:a1 a ex:A ; ex:v 1 . ex:c1 a ex:C ; ex:v 2 . }}\n\
         ex:g2 {{ ex:b1 a ex:B ; ex:v 3 . ex:c2 a ex:C ; ex:v 4 . ex:c3 a ex:C . }}\n"
    )
}

/// A ledger past both budgets and its inline twin, from [`two_graphs`].
async fn twins(path: &str) -> Fluree {
    twins_with(path, 1, 1).await
}

/// [`twins`] under the budgets `detail` and `union`.
async fn twins_with(path: &str, detail: usize, union: usize) -> Fluree {
    let src = tempfile::tempdir().unwrap();
    std::fs::write(src.path().join("graphs.trig"), two_graphs()).unwrap();
    let fluree = FlureeBuilder::file(path.to_string())
        .without_indexing()
        .build()
        .unwrap();
    for ledger in [LEDGER, INLINE] {
        fluree
            .create(ledger)
            .import(src.path())
            .execute()
            .await
            .unwrap();
    }
    reindex(&fluree, detail, union).await;
    fluree
}

async fn head_t(fluree: &Fluree, ledger: &str) -> i64 {
    fluree
        .ledger_cached(ledger)
        .await
        .unwrap()
        .clone_state()
        .await
        .t()
}

async fn union_at(fluree: &Fluree, ledger: &str, t: i64) -> Option<Vec<ClassStatEntry>> {
    let db = fluree.db_at_t(ledger, t).await.unwrap();
    let union = db.snapshot.stats.as_ref().unwrap().classes.clone();
    // The public view a query view is built from reads the same.
    let view = fluree.ledger_view_at(ledger, t).await.unwrap();
    let from_view = fluree_db_api::GraphDb::from_historical(&view);
    assert_eq!(from_view.snapshot.stats.as_ref().unwrap().classes, union);
    union
}

/// The ledger-wide union as the cached head's snapshot holds it, and merged
/// with novelty.
async fn unions(fluree: &Fluree, ledger: &str) -> [Option<Vec<ClassStatEntry>>; 2] {
    let state = fluree
        .ledger_cached(ledger)
        .await
        .unwrap()
        .clone_state()
        .await;
    let indexed = state.snapshot.stats.clone().unwrap();
    let merged = fluree_db_novelty::assemble_fast_stats(
        &indexed,
        &state.snapshot,
        state.novelty.as_ref(),
        state.t(),
        None,
    );
    [indexed.classes.clone(), merged.classes]
}

async fn update(fluree: &Fluree, ledger: &str, sparql: &str) {
    let handle = fluree.ledger_cached(ledger).await.unwrap();
    fluree
        .stage(&handle)
        .sparql_update(sparql)
        .execute()
        .await
        .unwrap();
}

/// Dropping a graph takes its classes out of a union the store keeps as
/// out of one kept inline: at the drop, when the graph is written again
/// before the next index, and on a cold load replaying the drop.
#[tokio::test]
async fn a_dropped_graph_leaves_the_union_whichever_way_it_is_kept() {
    let dir = tempfile::tempdir().unwrap();
    let src = tempfile::tempdir().unwrap();
    std::fs::write(src.path().join("graphs.trig"), two_graphs()).unwrap();
    let path = dir.path().to_string_lossy().to_string();
    let fluree = FlureeBuilder::file(path.clone())
        .without_indexing()
        .build()
        .unwrap();
    for ledger in [LEDGER, INLINE] {
        fluree
            .create(ledger)
            .import(src.path())
            .execute()
            .await
            .unwrap();
    }
    reindex(&fluree, 1, 1 << 20).await;
    assert_eq!(
        root_of(&fluree, LEDGER)
            .await
            .stats
            .unwrap()
            .class_placement,
        ClassPlacement::DetailInStore
    );
    let before = unions(&fluree, INLINE).await;
    assert_eq!(unions(&fluree, LEDGER).await, before);

    for ledger in [LEDGER, INLINE] {
        update(&fluree, ledger, &format!("DROP GRAPH <{G1}>")).await;
        update(
            &fluree,
            ledger,
            "PREFIX ex: <http://example.org/> INSERT DATA { ex:x ex:w 1 }",
        )
        .await;
    }
    let dropped = unions(&fluree, INLINE).await;
    assert_ne!(dropped, before);
    let has = |u: &Option<Vec<ClassStatEntry>>, name: &str| {
        u.iter()
            .flatten()
            .any(|c| c.class_sid.name.as_ref() == name)
    };
    assert!(
        !has(&dropped[1], "A") && has(&dropped[1], "C"),
        "{dropped:?}"
    );
    assert_eq!(unions(&fluree, LEDGER).await, dropped);
    // The planner's types-per-edge ratios, derived graph by graph after a
    // drop, read the same with the tables in the store.
    let ratios = |ledger: &'static str| {
        let fluree = fluree.clone();
        async move {
            let state = fluree
                .ledger_cached(ledger)
                .await
                .unwrap()
                .clone_state()
                .await;
            let store = state
                .binary_store
                .as_ref()
                .and_then(|te| {
                    std::sync::Arc::clone(&te.0)
                        .downcast::<fluree_db_binary_index::BinaryIndexStore>()
                        .ok()
                })
                .unwrap();
            let ratios = fluree_db_core::stats_view::derive_types_per_subject_edge_by_graph(
                state.snapshot.stats.as_ref().unwrap(),
                store.p_sid_table(),
            );
            let mut ratios: Vec<_> = ratios
                .into_iter()
                .map(|(sid, r)| (sid.name.to_string(), r))
                .collect();
            ratios.sort_by(|a, b| a.0.cmp(&b.0));
            ratios
        }
    };
    let inline_ratios = ratios(INLINE).await;
    assert!(
        inline_ratios.iter().any(|(name, _)| name == "v"),
        "{inline_ratios:?}"
    );
    assert_eq!(ratios(LEDGER).await, inline_ratios);

    for ledger in [LEDGER, INLINE] {
        update(
            &fluree,
            ledger,
            &format!(
                "PREFIX ex: <http://example.org/> \
                 INSERT DATA {{ GRAPH <{G1}> {{ ex:a2 a ex:A ; ex:v 5 }} }}"
            ),
        )
        .await;
    }
    let recreated = unions(&fluree, INLINE).await;
    assert!(has(&recreated[1], "A"));
    assert_eq!(unions(&fluree, LEDGER).await, recreated);

    drop(fluree);
    let cold = FlureeBuilder::file(path)
        .without_indexing()
        .build()
        .unwrap();
    assert_eq!(unions(&cold, LEDGER).await, unions(&cold, INLINE).await);
    assert_eq!(unions(&cold, LEDGER).await[1], recreated[1]);
}

/// The commits of `ledger` after `base`, for a push or a pull.
async fn transfer(
    fluree: &Fluree,
    ledger: &str,
    base: Option<&fluree_db_core::ContentId>,
) -> fluree_db_api::PushCommitsRequest {
    let store = fluree.branched_content_store(ledger).await.unwrap();
    let head = fluree.ledger(ledger).await.unwrap().head_commit_id.unwrap();
    let plan = fluree_db_core::plan_commit_transfer(store.as_ref(), &head, base)
        .await
        .unwrap()
        .unwrap();
    let mut commits = Vec::new();
    for cid in &plan.lineage {
        commits.push(fluree_db_api::Base64Bytes(
            store.get(cid).await.unwrap().into_vec(),
        ));
    }
    fluree_db_api::PushCommitsRequest {
        commits,
        commit_ids: plan.lineage.clone(),
        ..Default::default()
    }
}

/// A drop a receiver takes by push or by pull takes the graph's classes out
/// of a union whose per-graph tables its index keeps in the store, as the
/// writer's inline union loses them.
#[tokio::test]
async fn a_pushed_or_pulled_drop_leaves_the_union() {
    const PUSHED: &str = "it/class-store-pushed:main";
    const PULLED: &str = "it/class-store-pulled:main";
    let dir = tempfile::tempdir().unwrap();
    let src = tempfile::tempdir().unwrap();
    std::fs::write(src.path().join("graphs.trig"), two_graphs()).unwrap();
    let fluree = FlureeBuilder::file(dir.path().to_string_lossy().to_string())
        .without_indexing()
        .build()
        .unwrap();
    fluree
        .create(INLINE)
        .import(src.path())
        .execute()
        .await
        .unwrap();
    let governance = fluree_db_api::GovernanceOptions::default();
    let index_config = fluree_db_api::IndexConfig {
        reindex_min_bytes: 100_000,
        reindex_max_bytes: 1_000_000_000,
    };
    let imported = transfer(&fluree, INLINE, None).await;
    for receiver in [PUSHED, PULLED] {
        fluree.create_ledger(receiver).await.unwrap();
    }
    fluree
        .push_commits(PUSHED, imported.clone(), &governance, &index_config)
        .await
        .expect("push");
    fluree
        .import_commits_incremental(PULLED, imported)
        .await
        .expect("pull");
    for receiver in [PUSHED, PULLED] {
        let root = reindex_ledger(&fluree, receiver, 1, 1 << 20).await;
        assert_eq!(
            root.stats.unwrap().class_placement,
            ClassPlacement::DetailInStore
        );
    }
    let before = unions(&fluree, INLINE).await;
    assert_eq!(unions(&fluree, PUSHED).await[1], before[1]);

    let base = fluree.ledger(INLINE).await.unwrap().head_commit_id.unwrap();
    update(&fluree, INLINE, &format!("DROP GRAPH <{G1}>")).await;
    let dropped = transfer(&fluree, INLINE, Some(&base)).await;
    fluree
        .push_commits(PUSHED, dropped.clone(), &governance, &index_config)
        .await
        .expect("push the drop");
    fluree
        .import_commits_incremental(PULLED, dropped)
        .await
        .expect("pull the drop");

    let want = unions(&fluree, INLINE).await[1].clone();
    assert_ne!(want, before[1]);
    for receiver in [PUSHED, PULLED] {
        assert_eq!(unions(&fluree, receiver).await[1], want, "{receiver}");
    }
}

/// The labels Cypher's `db.labels()` lists for `ledger`'s head.
async fn labels(fluree: &Fluree, ledger: &str) -> fluree_db_api::Result<Vec<String>> {
    let db = fluree.db(ledger).await?;
    let rows = fluree
        .query_cypher(&db, "CALL db.labels()")
        .await?
        .to_jsonld_async(db.as_graph_db_ref())
        .await?;
    Ok(rows
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row[0].as_str().unwrap().to_string())
        .collect())
}

/// A union the index keeps in its store that cannot be read when the ledger
/// loads stays unknown: `db.labels()` refuses rather than listing none. A
/// later query reads it again once storage has it.
#[tokio::test]
async fn an_unreadable_union_is_read_again_once_storage_has_it() {
    let dir = tempfile::tempdir().unwrap();
    let fluree = twins(&dir.path().to_string_lossy()).await;
    let want = labels(&fluree, INLINE).await.unwrap();
    assert!(!want.is_empty());
    assert_eq!(labels(&fluree, LEDGER).await.unwrap(), want);

    let root = root_of(&fluree, LEDGER).await;
    let cs = fluree.branched_content_store(LEDGER).await.unwrap();
    let mut union_objects = Vec::new();
    for cid in root.class_store.as_ref().unwrap().cids() {
        let object = ClassObject::decode(&cs.get(cid).await.unwrap()).unwrap();
        if object.records.iter().any(|r| r.g_id == UNION_GRAPH) {
            union_objects.push(cid.address_digest());
        }
    }
    assert!(!union_objects.is_empty());
    drop(fluree);
    let mut moved = Vec::new();
    let mut pending = vec![dir.path().to_path_buf()];
    while let Some(at) = pending.pop() {
        for entry in std::fs::read_dir(&at).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_string_lossy().to_string();
            if path.is_dir() {
                pending.push(path);
            } else if union_objects.iter().any(|cid| name.contains(cid.as_str())) {
                let aside = path.with_extension("aside");
                std::fs::rename(&path, &aside).unwrap();
                moved.push((path, aside));
            }
        }
    }
    assert_eq!(moved.len(), union_objects.len(), "{union_objects:?}");

    let cold = FlureeBuilder::file(dir.path().to_string_lossy().to_string())
        .without_indexing()
        .build()
        .unwrap();
    let refused = labels(&cold, LEDGER).await;
    assert!(refused.is_err(), "{refused:?}");
    // A GraphQL schema derived meanwhile has no types, and is not kept.
    #[cfg(feature = "graphql")]
    {
        let typeless = fluree_db_api::graphql::schema_sdl(&cold.db(LEDGER).await.unwrap()).await;
        assert!(
            typeless
                .as_ref()
                .map_or(true, |sdl| !sdl.contains("type A")),
            "{typeless:?}"
        );
    }

    for (path, aside) in moved {
        std::fs::rename(aside, path).unwrap();
    }
    assert_eq!(labels(&cold, LEDGER).await.unwrap(), want);
    #[cfg(feature = "graphql")]
    {
        let sdl = fluree_db_api::graphql::schema_sdl(&cold.db(LEDGER).await.unwrap())
            .await
            .unwrap();
        assert!(sdl.contains("type A"), "{sdl}");
    }
}

/// A view as of an earlier `t` reads the class stats an index keeps in its
/// store as the head does: the union filled, and a graph dropped after the
/// index taken out of it.
#[tokio::test]
async fn a_historical_view_reads_class_stats_kept_in_the_store() {
    let dir = tempfile::tempdir().unwrap();
    let fluree = twins(&dir.path().to_string_lossy()).await;
    assert_eq!(
        root_of(&fluree, LEDGER)
            .await
            .stats
            .unwrap()
            .class_placement,
        ClassPlacement::AllInStore
    );
    let indexed_t = head_t(&fluree, LEDGER).await;
    let write = "PREFIX ex: <http://example.org/> INSERT DATA { ex:x ex:w 1 }";
    for ledger in [LEDGER, INLINE] {
        update(&fluree, ledger, write).await;
    }
    let at_index = union_at(&fluree, INLINE, indexed_t).await;
    assert!(at_index.is_some());
    assert_eq!(union_at(&fluree, LEDGER, indexed_t).await, at_index);

    for ledger in [LEDGER, INLINE] {
        update(&fluree, ledger, &format!("DROP GRAPH <{G1}>")).await;
    }
    let dropped_t = head_t(&fluree, LEDGER).await;
    for ledger in [LEDGER, INLINE] {
        update(&fluree, ledger, write).await;
    }
    let after_drop = union_at(&fluree, INLINE, dropped_t).await;
    assert_ne!(after_drop, at_index);
    assert_eq!(union_at(&fluree, LEDGER, dropped_t).await, after_drop);
}

/// A class policy over an index whose class union could not be read from
/// its store refuses rather than covering only `@id` and `rdf:type`.
#[tokio::test]
async fn a_class_policy_refuses_an_unreadable_class_union() {
    use fluree_db_api::{policy_builder, GovernanceOptions};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_string_lossy().to_string();
    let fluree = twins(&path).await;
    let root = root_of(&fluree, LEDGER).await;
    let union_segment = root
        .class_store
        .as_ref()
        .unwrap()
        .segments
        .iter()
        .find(|s| s.first.g_id == UNION_GRAPH)
        .unwrap()
        .cid
        .address_digest();
    drop(fluree);
    let mut removed = 0;
    let mut dirs = vec![dir.path().to_path_buf()];
    while let Some(d) = dirs.pop() {
        for entry in std::fs::read_dir(d).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else if path.to_string_lossy().contains(&union_segment) {
                std::fs::remove_file(path).unwrap();
                removed += 1;
            }
        }
    }
    assert_eq!(removed, 1);

    let cold = FlureeBuilder::file(path)
        .without_indexing()
        .build()
        .unwrap();
    let state = cold
        .ledger_cached(LEDGER)
        .await
        .unwrap()
        .clone_state()
        .await;
    assert!(state.snapshot.needs_class_union());
    let policy = |on: serde_json::Value| GovernanceOptions {
        policy: Some(serde_json::json!([on])),
        default_allow: Some(true),
        ..Default::default()
    };
    let build = |opts: GovernanceOptions| {
        let state = &state;
        async move {
            policy_builder::build_policy_context_from_opts(
                &state.snapshot,
                state.novelty.as_ref(),
                Some(state.novelty.as_ref()),
                state.t(),
                &opts,
                &[0],
            )
            .await
        }
    };
    let on_class = policy(serde_json::json!({
        "@id": "ex:hidden",
        "f:onClass": [{"@id": "http://example.org/A"}],
        "f:action": [{"@id": "f:view"}],
        "f:allow": false
    }));
    assert!(build(on_class).await.is_err());
    let on_property = policy(serde_json::json!({
        "@id": "ex:hidden",
        "f:onProperty": [{"@id": "http://example.org/v"}],
        "f:action": [{"@id": "f:view"}],
        "f:allow": false
    }));
    assert!(build(on_property).await.is_ok());
}

/// Every graph's class table and the union as a root's class family holds
/// them: segments, the hot object over them, tombstones applied.
async fn resolved(
    fluree: &Fluree,
    ledger: &str,
    root: &IndexRoot,
) -> (
    std::collections::BTreeMap<GraphId, Vec<ClassStatEntry>>,
    Option<Vec<ClassStatEntry>>,
) {
    let cs = fluree.branched_content_store(ledger).await.unwrap();
    let refs = root.class_store.as_ref().expect("a class store");
    let mut records: std::collections::BTreeMap<_, ClassRecord> = Default::default();
    for seg in &refs.segments {
        for r in ClassObject::decode(&cs.get(&seg.cid).await.unwrap())
            .unwrap()
            .records
        {
            records.insert(r.key(), r);
        }
    }
    if let Some(hot) = &refs.hot {
        for r in ClassObject::decode(&cs.get(hot).await.unwrap())
            .unwrap()
            .records
        {
            if r.is_tombstone() {
                records.remove(&r.key());
            } else {
                records.insert(r.key(), r);
            }
        }
    }
    let mut tables: std::collections::BTreeMap<GraphId, Vec<ClassStatEntry>> = Default::default();
    for r in records.into_values() {
        tables.entry(r.g_id).or_default().push(r.entry);
    }
    let stats = root.stats.clone().unwrap();
    let union = match stats.class_placement {
        ClassPlacement::AllInStore => tables.remove(&UNION_GRAPH),
        _ => stats.classes.clone(),
    };
    (tables, union)
}

/// The class-store update an incremental build logged, if it ran one:
/// records changed and bytes written.
fn class_store_update(spans: &span_capture::SpanStore) -> Option<(u64, u64)> {
    class_store_field(spans, "records_changed").zip(class_store_field(spans, "bytes_written"))
}

fn class_store_field(spans: &span_capture::SpanStore, name: &str) -> Option<u64> {
    spans
        .find_events("Phase 3b: class store updated")
        .last()
        .map(|e| e.fields.get(name).and_then(|v| v.parse().ok()).unwrap())
}

/// Every graph's class table and the union, wherever the root keeps them.
async fn class_state(
    fluree: &Fluree,
    ledger: &str,
    root: &IndexRoot,
) -> (
    std::collections::BTreeMap<GraphId, Vec<ClassStatEntry>>,
    Option<Vec<ClassStatEntry>>,
) {
    let stats = root.stats.clone().unwrap();
    if stats.class_placement.detail_in_store() {
        return resolved(fluree, ledger, root).await;
    }
    let tables = stats
        .per_graph_classes()
        .filter(|(_, c)| !c.is_empty())
        .map(|(g_id, c)| (g_id, c.to_vec()))
        .collect();
    (tables, stats.classes.clone())
}

type ClassState = (
    std::collections::BTreeMap<GraphId, Vec<ClassStatEntry>>,
    Option<Vec<ClassStatEntry>>,
);

/// Index a ledger, publish a window that moves classes in several ways and
/// one that moves none, then rebuild: the class state after each, under
/// `policy`'s budgets.
async fn publish_class_moves(policy: StatsCompactionPolicy, first_inline: bool) -> Vec<ClassState> {
    let ledger = "it/class-store-incremental:main";
    let mut fluree = FlureeBuilder::memory()
        .with_ledger_cache_config(fluree_db_api::LedgerManagerConfig::default())
        .build_memory();
    let config = IndexerConfig::small().with_stats_compaction(policy);
    let (local, indexer) = crate::support::start_background_indexer_for(&fluree, config);
    fluree.set_indexing_mode(fluree_db_api::tx::IndexingMode::Background(indexer.clone()));
    let spilled = policy.class_detail_inline_bytes < 1024;
    local
        .run_until(async {
            let (spans, _guard) = span_capture::init_test_tracing();
            crate::support::genesis_ledger(&fluree, ledger).await;
            let handle = fluree.ledger_cached(ledger).await.unwrap();
            // The same writes, rebuilt in full after each step: incremental
            // attribution both placements share is checked against it.
            let mirror = FlureeBuilder::memory().build_memory();
            crate::support::genesis_ledger(&mirror, ledger).await;
            let mirror_handle = mirror.ledger_cached(ledger).await.unwrap();
            let update = |sparql: &str| {
                let sparql = format!("PREFIX ex: <http://example.org/> {sparql}");
                let (fluree, handle) = (&fluree, &handle);
                let (mirror, mirror_handle) = (&mirror, &mirror_handle);
                async move {
                    mirror
                        .stage(mirror_handle)
                        .sparql_update(&sparql)
                        .execute()
                        .await
                        .unwrap();
                    fluree
                        .stage(handle)
                        .sparql_update(&sparql)
                        .execute()
                        .await
                        .unwrap()
                        .receipt
                        .t
                }
            };
            let rebuilt = || {
                let mirror = &mirror;
                async move {
                    let config = IndexerConfig::small().with_stats_compaction(policy);
                    mirror
                        .reindex(
                            ledger,
                            ReindexOptions::default().with_indexer_config(config),
                        )
                        .await
                        .unwrap();
                    class_state(mirror, ledger, &root_of(mirror, ledger).await).await
                }
            };
            let index = |t: i64| {
                let (fluree, indexer) = (&fluree, &indexer);
                async move {
                    let within = std::time::Duration::from_secs(60);
                    tokio::time::timeout(
                        within,
                        crate::support::trigger_index_and_wait_outcome(indexer, ledger, t),
                    )
                    .await
                    .expect("index build");
                    tokio::time::timeout(
                        within,
                        crate::support::wait_for_index_application(fluree, ledger, t),
                    )
                    .await
                    .expect("index installed");
                    root_of(fluree, ledger).await
                }
            };
            let reads = || {
                spans
                    .find_events("class tables read from the statistics store")
                    .len()
            };
            let mut states = Vec::new();

            let mut seed = String::from("INSERT DATA {");
            for g in 0..4 {
                seed.push_str(&format!(" GRAPH ex:g{g} {{"));
                for d in 0..3 {
                    seed.push_str(&format!(
                        " ex:d{g}-{d} a ex:Doc ; ex:t \"t{d}\" ; ex:by ex:p{g} . \
                         ex:p{g} a ex:Person ; ex:name \"n{g}\" ."
                    ));
                }
                seed.push_str(" }");
            }
            seed.push_str(" }");
            let t = update(&seed).await;
            let first = if first_inline {
                // Built within the default budgets: the incremental build
                // that follows makes the first spill.
                fluree
                    .reindex(ledger, ReindexOptions::default())
                    .await
                    .unwrap();
                crate::support::wait_for_index_application(&fluree, ledger, t).await;
                root_of(&fluree, ledger).await
            } else {
                index(t).await
            };
            let placement = first.stats.as_ref().unwrap().class_placement;
            assert_eq!(placement.detail_in_store(), spilled && !first_inline);
            states.push(class_state(&fluree, ledger, &first).await);
            if first_inline && spilled {
                // Tables inline in the base were within its budget, so a
                // build that can grow none does not measure them: inline
                // past this one until a build moves a class.
                let neutral = index(update("INSERT DATA { ex:first-untyped ex:w 1 }").await).await;
                assert_eq!(
                    neutral.stats.as_ref().unwrap().class_placement,
                    ClassPlacement::Inline
                );
            }

            // A new typed document, a retype, a class gone from a graph, a
            // new graph, and a dropped one.
            update("INSERT DATA { GRAPH ex:g0 { ex:new a ex:Doc ; ex:t \"n\"@en } }").await;
            update(
                "DELETE DATA { GRAPH ex:g1 { ex:d1-0 a ex:Doc } } ; \
                 INSERT DATA { GRAPH ex:g1 { ex:d1-0 a ex:Note } }",
            )
            .await;
            update("DELETE WHERE { GRAPH ex:g2 { ex:p2 a ex:Person } }").await;
            update("INSERT DATA { GRAPH ex:g9 { ex:z a ex:Zine ; ex:t \"z\" } }").await;
            let t = update("DROP GRAPH ex:g3").await;
            let incremental = index(t).await;
            if spilled {
                let placement = incremental.stats.as_ref().unwrap().class_placement;
                assert!(placement.detail_in_store());
                if !first_inline {
                    let (changed, _) = class_store_update(&spans).expect("an incremental build");
                    assert!(changed > 0);
                }
            }
            states.push(class_state(&fluree, ledger, &incremental).await);
            assert_eq!(states.last().unwrap(), &rebuilt().await, "after the moves");

            // No class moves: the same objects, nothing written or read.
            let before = reads();
            let neutral = index(update("INSERT DATA { ex:untyped ex:w 1 }").await).await;
            if spilled {
                assert_eq!(class_store_update(&spans), Some((0, 0)));
                assert_eq!(neutral.class_store, incremental.class_store);
                assert_eq!(reads(), before, "the install read no class object");
            }
            states.push(class_state(&fluree, ledger, &neutral).await);
            assert_eq!(states.last().unwrap(), &rebuilt().await, "after no move");

            // A move small enough for the hot object alone.
            let small =
                index(update("INSERT DATA { GRAPH ex:g0 { ex:new2 a ex:Doc } }").await).await;
            if spilled {
                let (changed, _) = class_store_update(&spans).unwrap();
                assert!((1..=3).contains(&changed), "{changed}");
                // Past the hot threshold, one compaction step a publish.
                let folded = class_store_field(&spans, "compacted_segments").unwrap();
                assert!(folded <= 1, "{folded}");
            }
            states.push(class_state(&fluree, ledger, &small).await);
            assert_eq!(
                states.last().unwrap(),
                &rebuilt().await,
                "after a small move"
            );

            // Every class gone, then one back: a union known empty in between,
            // which the next build moves from rather than leaving unknown.
            let t = update("DELETE WHERE { GRAPH ?g { ?s a ?c } }").await;
            index(t).await;
            let t = update("INSERT DATA { GRAPH ex:g0 { ex:back a ex:Doc } }").await;
            let back = index(t).await;
            states.push(class_state(&fluree, ledger, &back).await);
            assert_eq!(
                states.last().unwrap(),
                &rebuilt().await,
                "after a class back"
            );

            fluree
                .reindex(
                    ledger,
                    ReindexOptions::default()
                        .with_indexer_config(IndexerConfig::small().with_stats_compaction(policy)),
                )
                .await
                .unwrap();
            states.push(class_state(&fluree, ledger, &root_of(&fluree, ledger).await).await);
            states
        })
        .await
}

/// Incremental publishes over class tables in the store come out as the
/// same publishes over tables kept inline: per graph, in the union, and
/// after a rebuild. One that moves no class keeps every class object and
/// reads none on the install that follows.
#[tokio::test]
async fn incremental_publishes_keep_stored_class_tables_as_inline_ones() {
    let inline = publish_class_moves(StatsCompactionPolicy::default(), false).await;
    for (detail, union, first_inline) in [(1, 1 << 20, false), (1, 1, false), (1, 1 << 20, true)] {
        let policy = StatsCompactionPolicy {
            class_detail_inline_bytes: detail,
            class_union_inline_bytes: union,
            hot_threshold_entries: 3,
            segment_target_entries: 4,
            ..StatsCompactionPolicy::default()
        };
        let stored = publish_class_moves(policy, first_inline).await;
        for (step, (stored, inline)) in stored.iter().zip(&inline).enumerate() {
            assert_eq!(
                stored, inline,
                "step {step}, budgets ({detail}, {union}), first inline {first_inline}"
            );
        }
    }
}

/// A graph imported into a ledger whose class tables are in the store
/// writes its table there and moves the union, coming out as the same import
/// into a ledger keeping them inline.
#[tokio::test]
async fn a_graph_import_writes_its_class_table_to_the_store() {
    for (detail, union, placement) in [
        (1, 1 << 20, ClassPlacement::DetailInStore),
        (1, 1, ClassPlacement::AllInStore),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_string_lossy().to_string();
        let fluree = twins_with(&path, detail, union).await;
        let src = tempfile::tempdir().unwrap();
        std::fs::write(
            src.path().join("more.ttl"),
            "@prefix ex: <http://example.org/> .\n\
             ex:m1 a ex:Magazine ; ex:v 7 . ex:m2 a ex:Magazine , ex:C ; ex:v 8 .\n",
        )
        .unwrap();
        for ledger in [LEDGER, INLINE] {
            fluree
                .import_into_graph(ledger, "http://example.org/imported")
                .import(src.path())
                .execute()
                .await
                .unwrap();
        }
        let spilled = root_of(&fluree, LEDGER).await;
        let stats = spilled.stats.as_ref().unwrap();
        assert_eq!(stats.class_placement, placement);
        let inline = root_of(&fluree, INLINE).await;
        let expected = class_state(&fluree, INLINE, &inline).await;
        assert!(
            expected
                .1
                .iter()
                .flatten()
                .any(|c| c.class_sid.name.as_ref() == "Magazine"),
            "{expected:?}"
        );
        assert_eq!(class_state(&fluree, LEDGER, &spilled).await, expected);

        // And loaded cold, the union is the inline one.
        drop(fluree);
        let cold = FlureeBuilder::file(path)
            .without_indexing()
            .build()
            .unwrap();
        let union = |ledger: &'static str| {
            let cold = cold.clone();
            async move {
                cold.ledger_cached(ledger)
                    .await
                    .unwrap()
                    .clone_state()
                    .await
                    .snapshot
                    .stats
                    .clone()
                    .unwrap()
                    .classes
                    .clone()
            }
        };
        assert_eq!(union(LEDGER).await, union(INLINE).await);
    }
}

/// A graph import that would collect no statistics is refused: the ledger's
/// class union would publish as known while missing the graph's classes.
#[tokio::test]
async fn a_graph_import_without_statistics_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let fluree = twins(&dir.path().to_string_lossy()).await;
    let src = tempfile::tempdir().unwrap();
    std::fs::write(
        src.path().join("paper.ttl"),
        "@prefix ex: <http://example.org/> . ex:p1 a ex:Paper .\n",
    )
    .unwrap();
    let before = root_of(&fluree, LEDGER).await;
    let err = fluree
        .import_into_graph(LEDGER, "http://example.org/papers")
        .import(src.path())
        .collect_id_stats(false)
        .execute()
        .await
        .unwrap_err();
    assert!(err.to_string().contains("collect_id_stats"), "{err}");
    let after = root_of(&fluree, LEDGER).await;
    assert_eq!(after.class_store, before.class_store, "nothing published");
}

/// A graph import takes the caller's budgets: an import into a ledger
/// keeping its tables inline moves them to the store past those.
#[tokio::test]
async fn a_graph_import_spills_class_tables_past_the_callers_budgets() {
    let dir = tempfile::tempdir().unwrap();
    let fluree = twins(&dir.path().to_string_lossy()).await;
    assert_eq!(
        root_of(&fluree, INLINE)
            .await
            .stats
            .unwrap()
            .class_placement,
        ClassPlacement::Inline
    );
    let src = tempfile::tempdir().unwrap();
    std::fs::write(
        src.path().join("paper.ttl"),
        "@prefix ex: <http://example.org/> . ex:p1 a ex:Paper ; ex:v 1 .\n",
    )
    .unwrap();
    fluree
        .import_into_graph(INLINE, "http://example.org/papers")
        .import(src.path())
        .stats_compaction(StatsCompactionPolicy {
            class_detail_inline_bytes: 1,
            class_union_inline_bytes: 1,
            ..StatsCompactionPolicy::default()
        })
        .execute()
        .await
        .unwrap();
    let root = root_of(&fluree, INLINE).await;
    assert_eq!(
        root.stats.as_ref().unwrap().class_placement,
        ClassPlacement::AllInStore
    );
    let (tables, union) = resolved(&fluree, INLINE, &root).await;
    assert!(union
        .iter()
        .flatten()
        .any(|c| c.class_sid.name.as_ref() == "Paper"));
    assert!(tables.len() >= 3, "{tables:?}");
}
