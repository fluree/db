//! The seed look-ahead's corrected estimates (`FLUREE_PLANNER_SEED_ESTIMATES=corrected`),
//! in a process of their own: the planner reads the switch once per process,
//! so every test here sets it before it plans anything.

#![cfg(feature = "native")]

#[path = "support/mod.rs"]
mod support;

use fluree_db_api::{tx::IndexingMode, CommitOpts, FlureeBuilder, IndexConfig, LedgerState};
use fluree_db_transact::TxnOpts;
use serde_json::json;
use support::{graphdb_from_ledger, start_background_indexer_local};

/// Turn the corrected estimates on for this process, before any planning.
fn corrected() {
    std::env::set_var("FLUREE_PLANNER_SEED_ESTIMATES", "corrected");
}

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
    // the property has three facts per subject. The seed look-ahead's
    // corrected estimates read these ratios and the distinct-subject count.
    corrected();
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
            let ratios = store.types_per_subject_edge(stats);
            let encoder = view.iri_encoder.as_ref().expect("namespace table");
            let ratio = |p: &str| {
                ratios
                    .get(&encoder.encode(&format!("http://example.org/{p}")))
                    .copied()
            };
            assert_eq!(ratio("producer"), Some(2.0));
            assert_eq!(ratio("tag"), Some(1.0));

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
    // The corrected estimates with the types per producer edge start JP:GB at
    // the reviewers in GB (measured 0.665 s on BSBM 100M), as the current
    // ones do; without the types, at the producers in JP (1.060 s). EXPLAIN
    // reads the stats execution reads, so it reports the start that runs.
    corrected();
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
        })
        .await;
}

/// A planner view caches beside the index's leaflets and points at its root's
/// types per subject edge. It must not keep that root's store alive: once the
/// ledger and every handle on it are gone, so is the store. (A view licensed
/// for the class-coverage proof keeps its snapshot's stats as `source` in
/// either mode; that is the view cache's to weigh, not this pointer's.)
#[tokio::test]
async fn a_cached_view_does_not_keep_its_root_alive() {
    corrected();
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
