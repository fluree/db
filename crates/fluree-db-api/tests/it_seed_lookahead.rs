//! The seed look-ahead over indexed class and value statistics: the start
//! EXPLAIN reports is the one that runs, and the types per subject edge it
//! reads follow their index root across historical reads, graph drops and
//! teardown.

#![cfg(feature = "native")]

use crate::support::{graphdb_from_ledger, start_background_indexer_local};
use fluree_db_api::{
    tx::IndexingMode, CommitOpts, FlureeBuilder, IndexConfig, LedgerState, QueryInput,
};
use fluree_db_transact::TxnOpts;
use serde_json::json;

async fn index_and_load_db(
    fluree: &fluree_db_api::Fluree,
    handle: &fluree_db_indexer::IndexerHandle,
    ledger: LedgerState,
    t: i64,
) -> LedgerState {
    let ledger_id = ledger.ledger_id().to_string();
    let completion = handle.trigger(ledger.ledger_id(), t).await;
    let root_id = match completion.wait().await {
        fluree_db_api::IndexOutcome::Completed { root_id, .. } => {
            root_id.expect("expected root_id after indexing")
        }
        fluree_db_api::IndexOutcome::Failed(e) => panic!("indexing failed: {e}"),
        fluree_db_api::IndexOutcome::Cancelled => panic!("indexing cancelled"),
    };

    // Loaded as a query would see it: the index attached, its per-graph
    // stats read from the statistics store.
    let loaded = fluree.ledger(&ledger_id).await.expect("load ledger");
    assert_eq!(loaded.snapshot.index_root_id(), Some(&root_id));
    loaded
}

/// The predicate each view of `plan` puts first: the logical and optimized
/// summaries' first pattern, and the physical plan's first join step.
fn first_predicates(plan: &serde_json::Value) -> (String, String, String) {
    fn first_step(node: &serde_json::Value) -> Option<String> {
        for child in node["children"].as_array().into_iter().flatten() {
            if let Some(step) = first_step(&child["node"]) {
                return Some(step);
            }
        }
        let details = &node["details"];
        ["right", "probe", "pattern"]
            .iter()
            .find_map(|k| details[*k].as_str().map(str::to_string))
    }
    let text = |v: &serde_json::Value| v.to_string();
    (
        text(&plan["logical"][0]["pattern"]["property"]),
        text(&plan["optimized"][0]["pattern"]["property"]),
        first_step(&plan["physical"]).expect("a physical join step"),
    )
}

#[tokio::test]
async fn indexed_class_stats_give_each_edge_its_subjects_types() {
    // Ten products of three types each and five untyped subjects carry
    // `ex:producer`: 30 typed facts over 15, two types per producer edge. Ten
    // people of one type carry three tags each: one type per tag edge, though
    // the property has three facts per subject. The seed look-ahead's step
    // estimates read these ratios and the distinct-subject count.
    let mut fluree = FlureeBuilder::memory().build_memory();
    let (local, handle) = start_background_indexer_local(
        fluree.backend().clone(),
        fluree
            .nameservice_mode()
            .publisher_arc()
            .expect("test setup requires ReadWrite nameservice mode"),
        fluree_db_indexer::IndexerConfig::small(),
    );
    fluree.set_indexing_mode(IndexingMode::Background(handle.clone()));

    local
        .run_until(async move {
            let ledger0 = fluree
                .create_ledger("test/types-per-edge:main")
                .await
                .expect("create ledger");
            let index_cfg = IndexConfig {
                reindex_min_bytes: 0,
                reindex_max_bytes: 10_000_000,
            };
            let mut nodes = Vec::new();
            for i in 0..10 {
                nodes.push(json!({
                    "@id": format!("ex:product{i}"),
                    "@type": ["ex:Product", "ex:Gadget", "ex:Thing"],
                    "ex:producer": {"@id": format!("ex:maker{}", i % 3)}
                }));
                nodes.push(json!({
                    "@id": format!("ex:person{i}"),
                    "@type": "ex:Person",
                    "ex:tag": [{"@id": "ex:red"}, {"@id": format!("ex:t{i}")}, {"@id": format!("ex:u{i}")}]
                }));
            }
            for i in 0..5 {
                nodes.push(json!({"@id": format!("ex:loose{i}"), "ex:producer": {"@id": "ex:maker0"}}));
            }
            let txn = json!({"@context": {"ex": "http://example.org/"}, "@graph": nodes});
            let r = fluree
                .insert_with_opts(ledger0, &txn, TxnOpts::default(), CommitOpts::default(), &index_cfg)
                .await
                .expect("insert");
            let ledger = index_and_load_db(&fluree, &handle, r.ledger, r.receipt.t).await;

            let stats = ledger.snapshot.stats.as_ref().expect("indexed stats");
            let view = fluree_db_core::StatsView::from_db_stats_with_namespaces(stats, &ledger.snapshot);
            let store = ledger
                .binary_store
                .as_ref()
                .expect("indexed")
                .0
                .clone()
                .downcast::<fluree_db_binary_index::BinaryIndexStore>()
                .expect("binary index store");
            let ratios =
                fluree_db_core::stats_view::derive_types_per_subject_edge(stats, store.p_sid_table());
            let encoder = view.iri_encoder.as_ref().expect("namespace table");
            let ratio = |p: &str| {
                ratios
                    .get(&encoder.encode(&format!("http://example.org/{p}")))
                    .copied()
            };
            assert_eq!(ratio("producer"), Some(2.0));
            assert_eq!(ratio("tag"), Some(1.0));

            // The ledger-wide tables and the graph-by-graph walk agree.
            let by_graph = fluree_db_core::stats_view::derive_types_per_subject_edge_by_graph(
                stats,
                store.p_sid_table(),
            );
            assert_eq!(ratios, by_graph);

            // With novelty the planner's merged stats keep class counts only;
            // its view still reads the ratios from the published index.
            let r = fluree
                .insert(
                    ledger,
                    &json!({"@context": {"ex": "http://example.org/"},
                            "@id": "ex:product0", "ex:producer": {"@id": "ex:maker9"}}),
                )
                .await
                .expect("insert novelty");
            let ledger = r.ledger;
            assert!(ledger.snapshot.t < ledger.t(), "novelty present");
            let db = graphdb_from_ledger(&ledger);
            let planner = fluree_db_query::planner_stats_view(db.as_graph_db_ref())
                .expect("planner stats");
            let producer = encoder.encode("http://example.org/producer");
            assert_eq!(planner.types_per_subject_edge.get(&producer), Some(2.0));
            let tag = view
                .get_property_by_iri("http://example.org/tag")
                .expect("tag stats");
            assert_eq!((tag.count, tag.ndv_subjects), (30, 10));
        })
        .await;
}

#[tokio::test]
async fn explain_reports_the_start_execution_plans_for_q1() {
    // BSBM BI Q1's inner join at 1/200 scale: products of six product types
    // each, a few producers, many reviewers, and the countries' shares of
    // each; reviews and people have one type, so the average subject has few.
    // The look-ahead's step estimates with the types per producer edge start
    // JP:GB at the reviewers in GB (measured 0.665 s on BSBM 100M); without
    // the types, at the producers in JP (1.060 s). EXPLAIN
    // reads the stats execution reads, so it reports the start that runs.
    let mut fluree = FlureeBuilder::memory().build_memory();
    let (local, handle) = start_background_indexer_local(
        fluree.backend().clone(),
        fluree
            .nameservice_mode()
            .publisher_arc()
            .expect("test setup requires ReadWrite nameservice mode"),
        fluree_db_indexer::IndexerConfig::small(),
    );
    fluree.set_indexing_mode(IndexingMode::Background(handle.clone()));

    local
        .run_until(async move {
            let ledger0 = fluree.create_ledger("test/q1-start:main").await.expect("create ledger");
            let index_cfg = IndexConfig {
                reindex_min_bytes: 0,
                reindex_max_bytes: 100_000_000,
            };
            // Countries of producers and of reviewers, BSBM's shares.
            let country = |i: usize| match i % 20 {
                0 | 1 => "JP",
                2 | 3 => "GB",
                4..=11 => "US",
                n => ["AT", "DE", "FR", "ES", "RU", "KR", "CN", "IT"][n - 12],
            };
            let mut nodes = Vec::new();
            for t in 0..40 {
                nodes.push(json!({"@id": format!("ex:pt{t}"), "@type": "ex:ProductType"}));
            }
            for m in 0..30 {
                nodes.push(json!({"@id": format!("ex:producer{m}"), "ex:country": {"@id": format!("ex:{}", country(m))}}));
            }
            for p in 0..1_425 {
                let types: Vec<String> = (0..6).map(|k| format!("ex:pt{}", (p * 7 + k * 5) % 40)).collect();
                nodes.push(json!({
                    "@id": format!("ex:product{p}"),
                    "@type": types,
                    "ex:producer": {"@id": format!("ex:producer{}", (p * 13) % 30)}
                }));
            }
            for r in 0..750 {
                nodes.push(json!({"@id": format!("ex:person{r}"), "@type": "ex:Person", "ex:country": {"@id": format!("ex:{}", country(r * 3))}}));
            }
            for v in 0..14_250 {
                nodes.push(json!({
                    "@id": format!("ex:review{v}"),
                    "@type": "ex:Review",
                    "ex:reviewFor": {"@id": format!("ex:product{}", (v * 31) % 1_425)},
                    "ex:reviewer": {"@id": format!("ex:person{}", (v * 17) % 750)}
                }));
            }
            let txn = json!({"@context": {"ex": "http://example.org/"}, "@graph": nodes});
            let r = fluree
                .insert_with_opts(ledger0, &txn, TxnOpts::default(), CommitOpts::default(), &index_cfg)
                .await
                .expect("insert");
            let ledger = index_and_load_db(&fluree, &handle, r.ledger, r.receipt.t).await;
            let db = graphdb_from_ledger(&ledger);
            let sparql = "PREFIX ex: <http://example.org/>
                SELECT ?productType (COUNT(?review) AS ?n) WHERE {
                  { SELECT ?productType ?review WHERE {
                    ?productType a ex:ProductType .
                    ?product a ?productType .
                    ?product ex:producer ?producer .
                    ?producer ex:country ex:JP .
                    ?review ex:reviewFor ?product .
                    ?review ex:reviewer ?reviewer .
                    ?reviewer ex:country ex:GB . } }
                } GROUP BY ?productType";
            let resp = fluree.explain_sparql(&db, sparql).await.expect("explain_sparql");
            let (_, _, physical) = first_predicates(&resp["plan"]);
            assert!(
                physical.contains("country") && physical.contains("GB"),
                "the physical plan starts at {physical}, expected the reviewers' country GB"
            );
            // EXPLAIN's flat order starts where the run did: at the
            // reviewers in GB, with a FILTER beside the triples too, and at
            // the greedy start once a BIND sits beside them (which keeps the
            // look-ahead off in execution).
            let beside = |p: &str| {
                sparql.replace(
                    "?reviewer ex:country ex:GB . }",
                    &format!("?reviewer ex:country ex:GB . {p} }}"),
                )
            };
            let mut queries: Vec<(QueryInput<'_>, &str)> = Vec::new();
            let (plain, filtered, bound) = (
                sparql.to_string(),
                beside("FILTER(?reviewer != ex:nobody)"),
                beside("BIND(1 AS ?one)"),
            );
            queries.push((plain.as_str().into(), "GB"));
            queries.push((filtered.as_str().into(), "GB"));
            queries.push((bound.as_str().into(), "ProductType"));
            // JSON-LD's twin of the FILTER shape, as the root's group.
            let jsonld = json!({
                "@context": {"ex": "http://example.org/"},
                "select": ["?productType", "?review"],
                "where": [
                    {"@id": "?productType", "@type": "ex:ProductType"},
                    {"@id": "?product", "@type": "?productType"},
                    {"@id": "?product", "ex:producer": "?producer"},
                    {"@id": "?producer", "ex:country": {"@id": "ex:JP"}},
                    {"@id": "?review", "ex:reviewFor": "?product"},
                    {"@id": "?review", "ex:reviewer": "?reviewer"},
                    {"@id": "?reviewer", "ex:country": {"@id": "ex:GB"}},
                    ["filter", "(bound ?reviewer)"]
                ]
            });
            queries.push((QueryInput::from(&jsonld), "GB"));
            for (q, start) in queries {
                let plan = match &q {
                    QueryInput::Sparql(text) => fluree.explain_sparql(&db, text).await,
                    QueryInput::JsonLd(json) => fluree.explain(&db, json).await,
                }
                .expect("explain");
                let analyzed = fluree
                    .explain_analyze(&db, q, fluree_db_api::QueryExecutionOptions::default())
                    .await
                    .expect("explain_analyze");
                let ran = analyzed_start(&analyzed).expect("an analyzed start");
                let flat = &plan["plan"]["optimized"][0]["pattern"]["object"];
                assert!(ran.ends_with(&format!("{start}>")), "ran from {ran}, expected {start}");
                assert_eq!(flat, &json!(format!("ex:{start}")), "EXPLAIN's flat start, the run's {ran}");
            }
        })
        .await;
}

/// The first join step of the tree EXPLAIN ANALYZE measured: where the
/// query started.
fn analyzed_start(report: &serde_json::Value) -> Option<String> {
    fn first(node: &serde_json::Value) -> Option<String> {
        for child in node["children"].as_array().into_iter().flatten() {
            if let Some(step) = first(child) {
                return Some(step);
            }
        }
        let details = &node["details"];
        ["right", "probe", "pattern"]
            .iter()
            .find_map(|k| details[*k].as_str().map(str::to_string))
    }
    report["analyze"]["roots"]
        .as_array()?
        .iter()
        .find_map(first)
}

/// A planner view caches beside the index's leaflets and points at its root's
/// types per subject edge. It must not keep that root's store alive: once the
/// ledger and every handle on it are gone, so is the store. (A view licensed
/// for the class-coverage proof keeps its snapshot's stats as `source` in
/// either mode; that is the view cache's to weigh, not this pointer's.)
#[tokio::test]
async fn a_cached_view_does_not_keep_its_root_alive() {
    let store = {
        let mut fluree = FlureeBuilder::memory().build_memory();
        let (local, handle) = start_background_indexer_local(
            fluree.backend().clone(),
            fluree
                .nameservice_mode()
                .publisher_arc()
                .expect("test setup requires ReadWrite nameservice mode"),
            fluree_db_indexer::IndexerConfig::small(),
        );
        fluree.set_indexing_mode(IndexingMode::Background(handle.clone()));
        local
            .run_until(async move {
                let ledger0 = fluree
                    .create_ledger("test/view-teardown:main")
                    .await
                    .expect("create ledger");
                let index_cfg = IndexConfig {
                    reindex_min_bytes: 0,
                    reindex_max_bytes: 10_000_000,
                };
                let mut nodes = Vec::new();
                for p in 0..40 {
                    nodes.push(json!({
                        "@id": format!("ex:product{p}"),
                        "@type": ["ex:Product", format!("ex:Kind{}", p % 4)],
                        "ex:producer": {"@id": format!("ex:maker{}", p % 8)}
                    }));
                }
                for m in 0..8 {
                    nodes.push(json!({"@id": format!("ex:maker{m}"), "ex:country": {"@id": if m < 2 { "ex:JP" } else { "ex:US" }}}));
                }
                for k in 0..4 {
                    nodes.push(json!({"@id": format!("ex:Kind{k}"), "@type": "ex:Kind"}));
                }
                let txn = json!({"@context": {"ex": "http://example.org/"}, "@graph": nodes});
                let r = fluree
                    .insert_with_opts(ledger0, &txn, TxnOpts::default(), CommitOpts::default(), &index_cfg)
                    .await
                    .expect("insert");
                let ledger = index_and_load_db(&fluree, &handle, r.ledger, r.receipt.t).await;
                let db = graphdb_from_ledger(&ledger);
                let sparql = "PREFIX ex: <http://example.org/>
                    SELECT ?p WHERE { ?k a ex:Kind . ?p a ?k . ?p ex:producer ?m . ?m ex:country ex:JP }";
                let resp = fluree.explain_sparql(&db, sparql).await.expect("explain");
                assert!(resp["plan"]["physical"].is_object(), "{resp}");
                let store = ledger
                    .binary_store
                    .as_ref()
                    .expect("indexed")
                    .0
                    .clone()
                    .downcast::<fluree_db_binary_index::BinaryIndexStore>()
                    .expect("binary index store");
                std::sync::Arc::downgrade(&store)
            })
            .await
    };
    assert!(
        store.upgrade().is_none(),
        "the root's store outlived its ledger"
    );
}

/// `ex:producer`'s types per subject edge as the planner reads them on `db`.
fn producer_ratio(db: &fluree_db_api::GraphDb) -> Option<f64> {
    let planner = fluree_db_query::planner_stats_view(db.as_graph_db_ref()).expect("planner stats");
    let encoder = planner.iri_encoder.as_ref().expect("namespace table");
    let producer = encoder.encode("http://example.org/producer");
    planner.types_per_subject_edge.get(&producer)
}

/// Each historical read loads a store of its own, while the planner view of
/// the same root and `t` is cached across them: the ratios must not depend on
/// the store the first read loaded.
#[tokio::test]
async fn repeated_historical_reads_keep_their_ratios() {
    let mut fluree = FlureeBuilder::memory().build_memory();
    let (local, handle) = start_background_indexer_local(
        fluree.backend().clone(),
        fluree
            .nameservice_mode()
            .publisher_arc()
            .expect("test setup requires ReadWrite nameservice mode"),
        fluree_db_indexer::IndexerConfig::small(),
    );
    fluree.set_indexing_mode(IndexingMode::Background(handle.clone()));
    local
        .run_until(async move {
            let ledger_id = "test/historical-ratio:main";
            let ledger0 = fluree
                .create_ledger(ledger_id)
                .await
                .expect("create ledger");
            let index_cfg = IndexConfig {
                reindex_min_bytes: 0,
                reindex_max_bytes: 10_000_000,
            };
            let nodes: Vec<_> = (0..10)
                .map(|i| {
                    json!({
                        "@id": format!("ex:product{i}"),
                        "@type": ["ex:Product", "ex:Gadget"],
                        "ex:producer": {"@id": format!("ex:maker{}", i % 3)}
                    })
                })
                .collect();
            let txn = json!({"@context": {"ex": "http://example.org/"}, "@graph": nodes});
            let r = fluree
                .insert_with_opts(
                    ledger0,
                    &txn,
                    TxnOpts::default(),
                    CommitOpts::default(),
                    &index_cfg,
                )
                .await
                .expect("insert");
            let indexed_t = r.receipt.t;
            let ledger = index_and_load_db(&fluree, &handle, r.ledger, indexed_t).await;
            fluree
                .insert(
                    ledger,
                    &json!({"@context": {"ex": "http://example.org/"},
                            "@id": "ex:later", "ex:producer": {"@id": "ex:maker0"}}),
                )
                .await
                .expect("a later commit");

            for read in 0..3 {
                let db = fluree
                    .db_at(ledger_id, fluree_db_api::TimeSpec::AtT(indexed_t))
                    .await
                    .expect("historical view");
                assert_eq!(producer_ratio(&db), Some(2.0), "historical read {read}");
            }
        })
        .await;
}

/// A drop after the index takes its graph's stats from the snapshot, but the
/// ledger-wide tables the index published still count it: until the next
/// build, the ratios come from the graphs that remain.
#[tokio::test]
async fn a_drop_before_reindex_leaves_the_remaining_graphs_ratio() {
    let mut fluree = FlureeBuilder::memory().build_memory();
    let (local, handle) = start_background_indexer_local(
        fluree.backend().clone(),
        fluree
            .nameservice_mode()
            .publisher_arc()
            .expect("test setup requires ReadWrite nameservice mode"),
        fluree_db_indexer::IndexerConfig::small(),
    );
    fluree.set_indexing_mode(IndexingMode::Background(handle.clone()));
    local
        .run_until(async move {
            // Ten producer edges whose subjects have three types in `g`, ten
            // with one in `h`: two types per edge over both, one over `h`.
            let ledger_id = "test/drop-ratio:main";
            let mut trig = String::from("@prefix ex: <http://example.org/> .\n");
            trig.push_str("GRAPH <http://example.org/g> {\n");
            for i in 0..10 {
                trig.push_str(&format!(
                    "ex:p{i} a ex:A, ex:B, ex:C ; ex:producer ex:m{} .\n",
                    i % 3
                ));
            }
            trig.push_str("}\nGRAPH <http://example.org/h> {\n");
            for i in 0..10 {
                trig.push_str(&format!("ex:q{i} a ex:A ; ex:producer ex:m{} .\n", i % 3));
            }
            trig.push_str("}\n");
            let ledger0 = crate::support::genesis_ledger(&fluree, ledger_id).await;
            let seeded = fluree
                .stage_owned(ledger0)
                .upsert_turtle(&trig)
                .execute()
                .await
                .expect("seed");
            let t = seeded.receipt.t;
            index_and_load_db(&fluree, &handle, seeded.ledger, t).await;
            let head = fluree.db(ledger_id).await.expect("head");
            assert_eq!(producer_ratio(&head), Some(2.0), "both graphs");

            let cached = fluree
                .ledger_cached(ledger_id)
                .await
                .expect("cached ledger");
            fluree
                .stage(&cached)
                .sparql_update("DROP GRAPH <http://example.org/g>")
                .index_config(IndexConfig {
                    reindex_min_bytes: 5_000_000_000,
                    reindex_max_bytes: 5_000_000_000,
                })
                .execute()
                .await
                .expect("drop");
            let head = fluree.db(ledger_id).await.expect("head");
            assert_eq!(producer_ratio(&head), Some(1.0), "after the drop");
        })
        .await;
}
