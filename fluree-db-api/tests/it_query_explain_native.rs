//! Explain API integration tests that require persisted index statistics.
//!

#![cfg(feature = "native")]

use crate::support::{graphdb_from_ledger, start_background_indexer_local};
use fluree_db_api::{tx::IndexingMode, CommitOpts, FlureeBuilder, IndexConfig, LedgerState};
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

#[tokio::test]
async fn explain_no_optimization_when_equal_selectivity() {
    // Scenario: explain-no-optimization-test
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
            let ledger_id ="test/explain:main";
            let ledger0 = fluree.create_ledger(ledger_id).await.expect("create ledger");

            let index_cfg = IndexConfig {
                reindex_min_bytes: 0,
                reindex_max_bytes: 10_000_000,
            };

            let txn = json!({
                "@context": {"ex":"http://example.org/"},
                "@graph": [
                    {"@id":"ex:alice","@type":"ex:Person","ex:name":"Alice","ex:age":30},
                    {"@id":"ex:bob","@type":"ex:Person","ex:name":"Bob","ex:age":25}
                ]
            });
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

            let ledger = index_and_load_db(&fluree, &handle, r.ledger, r.receipt.t).await;

            let q = json!({
                "@context": {"ex":"http://example.org/"},
                "select": ["?person","?name"],
                "where": [
                    {"@id":"?person","@type":"ex:Person"},
                    {"@id":"?person","ex:name":"?name"}
                ]
            });

            let db = graphdb_from_ledger(&ledger);
            let resp = fluree.explain(&db, &q).await.expect("explain");
            assert_eq!(resp["plan"]["optimization"], "unchanged");
            assert_eq!(resp["plan"]["original"], resp["plan"]["optimized"]);

            // SPARQL equivalent
            let sparql = "PREFIX ex: <http://example.org/>\nSELECT ?person ?name WHERE { ?person a ex:Person . ?person ex:name ?name }";
            let resp_s = fluree
                .explain_sparql(&db, sparql)
                .await
                .expect("explain_sparql");
            assert_eq!(resp_s["plan"]["optimization"], "unchanged");
            assert_eq!(resp_s["plan"]["original"], resp_s["plan"]["optimized"]);
        })
        .await;
}

#[tokio::test]
async fn explain_reorders_bound_object_email_first() {
    // Scenario: explain-value-lookup-optimization-test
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
            let ledger_id ="test/optimize:main";
            let ledger0 = fluree.create_ledger(ledger_id).await.expect("create ledger");

            let index_cfg = IndexConfig {
                reindex_min_bytes: 0,
                reindex_max_bytes: 10_000_000,
            };

            let mut people = vec![
                json!({"@id":"ex:alice","@type":"ex:Person","ex:name":"Alice","ex:email":"rare@example.org"}),
                json!({"@id":"ex:bob","@type":"ex:Person","ex:name":"Bob","ex:email":"rare@example.org"}),
            ];
            for i in 2..100 {
                people.push(json!({"@id":format!("ex:person{i}"),"@type":"ex:Person","ex:name":format!("Person{i}"),"ex:email":format!("person{i}@example.org")}));
            }

            let txn = json!({"@context":{"ex":"http://example.org/"},"@graph": people});
            let r = fluree
                .insert_with_opts(ledger0, &txn, TxnOpts::default(), CommitOpts::default(), &index_cfg)
                .await
                .expect("insert");

            let ledger = index_and_load_db(&fluree, &handle, r.ledger, r.receipt.t).await;

            let q = json!({
                "@context": {"ex":"http://example.org/"},
                "select": ["?person"],
                "where": [
                    {"@id":"?person","@type":"ex:Person"},
                    {"@id":"?person","ex:email":"rare@example.org"}
                ]
            });

            let db = graphdb_from_ledger(&ledger);
            let resp = fluree.explain(&db, &q).await.expect("explain");
            assert_eq!(resp["plan"]["optimization"], "reordered");
            assert_eq!(resp["plan"]["optimized"][0]["pattern"]["property"], "ex:email");

            // The compound-aware `logical` view reflects the same reorder: the
            // selective bound-object email triple is placed first.
            let logical = resp["plan"]["logical"]
                .as_array()
                .expect("plan.logical array");
            assert_eq!(logical[0]["kind"], "triple");
            assert_eq!(logical[0]["pattern"]["property"], "ex:email");
            assert_eq!(logical[0]["category"], "source");

            // The physical plan is built from the real operator tree (no exec).
            let physical = &resp["plan"]["physical"];
            eprintln!(
                "PHYSICAL(star) = {}",
                serde_json::to_string_pretty(physical).unwrap()
            );
            assert!(
                physical.get("error").is_none(),
                "physical build errored: {physical}"
            );
            assert!(physical["op"].as_str().is_some_and(|s| !s.is_empty()));

            // SPARQL equivalent
            let sparql = "PREFIX ex: <http://example.org/>\nSELECT ?person WHERE { ?person a ex:Person . ?person ex:email \"rare@example.org\" }";
            let resp_s = fluree
                .explain_sparql(&db, sparql)
                .await
                .expect("explain_sparql");
            assert_eq!(resp_s["plan"]["optimization"], "reordered");
            assert_eq!(resp_s["plan"]["optimized"][0]["pattern"]["property"], "ex:email");
        })
        .await;
}

#[tokio::test]
async fn explain_reorders_badge_property_scan_before_class_scan() {
    // Scenario: explain-property-count-optimization-test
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
            let ledger_id ="test/property-opt:main";
            let ledger0 = fluree.create_ledger(ledger_id).await.expect("create ledger");

            let index_cfg = IndexConfig {
                reindex_min_bytes: 0,
                reindex_max_bytes: 10_000_000,
            };

            let mut people = Vec::new();
            for i in 0..5 {
                people.push(json!({"@id":format!("ex:person{i}"),"@type":"ex:Person","ex:name":format!("Person{i}"),"ex:badge":format!("Badge{i}")}));
            }
            for i in 5..50 {
                people.push(json!({"@id":format!("ex:person{i}"),"@type":"ex:Person","ex:name":format!("Person{i}")}));
            }
            let txn = json!({"@context":{"ex":"http://example.org/"},"@graph": people});
            let r = fluree
                .insert_with_opts(ledger0, &txn, TxnOpts::default(), CommitOpts::default(), &index_cfg)
                .await
                .expect("insert");

            let ledger = index_and_load_db(&fluree, &handle, r.ledger, r.receipt.t).await;

            let q = json!({
                "@context": {"ex":"http://example.org/"},
                "select": ["?person","?badge"],
                "where": [
                    {"@id":"?person","@type":"ex:Person"},
                    {"@id":"?person","ex:badge":"?badge"}
                ]
            });

            let db = graphdb_from_ledger(&ledger);
            let resp = fluree.explain(&db, &q).await.expect("explain");
            assert_eq!(resp["plan"]["optimization"], "reordered");
            assert_eq!(resp["plan"]["optimized"][0]["pattern"]["property"], "ex:badge");

            // SPARQL equivalent
            let sparql = "PREFIX ex: <http://example.org/>\nSELECT ?person ?badge WHERE { ?person a ex:Person . ?person ex:badge ?badge }";
            let resp_s = fluree
                .explain_sparql(&db, sparql)
                .await
                .expect("explain_sparql");
            assert_eq!(resp_s["plan"]["optimization"], "reordered");
            assert_eq!(resp_s["plan"]["optimized"][0]["pattern"]["property"], "ex:badge");
        })
        .await;
}

#[tokio::test]
async fn explain_includes_inputs_fields_and_flags() {
    // Scenario: explain-inputs-field-test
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
            let ledger_id ="test/inputs:main";
            let ledger0 = fluree.create_ledger(ledger_id).await.expect("create ledger");

            let index_cfg = IndexConfig {
                reindex_min_bytes: 0,
                reindex_max_bytes: 10_000_000,
            };

            let mut people = Vec::new();
            for i in 0..20 {
                people.push(json!({"@id":format!("ex:person{i}"),"@type":"ex:Person","ex:name":format!("Person{i}"),"ex:email":format!("person{i}@example.org")}));
            }
            let txn = json!({"@context":{"ex":"http://example.org/"},"@graph": people});
            let r = fluree
                .insert_with_opts(ledger0, &txn, TxnOpts::default(), CommitOpts::default(), &index_cfg)
                .await
                .expect("insert");

            let ledger = index_and_load_db(&fluree, &handle, r.ledger, r.receipt.t).await;

            let q = json!({
                "@context": {"ex":"http://example.org/"},
                "select": ["?person"],
                "where": [
                    {"@id":"?person","@type":"ex:Person"},
                    {"@id":"?person","ex:email":"person0@example.org"}
                ]
            });
            let db = graphdb_from_ledger(&ledger);
            let resp = fluree.explain(&db, &q).await.expect("explain");
            let original = resp["plan"]["original"].as_array().expect("original array");
            let optimized = resp["plan"]["optimized"].as_array().expect("optimized array");

            assert!(original.iter().all(|p| p.get("inputs").is_some()));
            assert!(optimized.iter().all(|p| p.get("inputs").is_some()));

            // execution-hints and the compound-aware logical view are always present.
            assert!(resp["plan"]["execution-hints"].is_array());
            assert!(resp["plan"]["logical"].is_array());

            // Bound object pattern should have used-values-ndv? + clamped-to-one? flags.
            let email_pat = original
                .iter()
                .find(|p| p["pattern"]["property"] == "ex:email")
                .expect("email pattern exists");
            let inputs = email_pat["inputs"].as_object().expect("inputs object");
            assert!(inputs.get("used-values-ndv?").is_some());
            assert!(inputs.get("clamped-to-one?").is_some());

            // SPARQL equivalent
            let sparql = "PREFIX ex: <http://example.org/>\nSELECT ?person WHERE { ?person a ex:Person . ?person ex:email \"person0@example.org\" }";
            let resp_s = fluree
                .explain_sparql(&db, sparql)
                .await
                .expect("explain_sparql");
            let original_s = resp_s["plan"]["original"].as_array().expect("original array");
            let optimized_s = resp_s["plan"]["optimized"].as_array().expect("optimized array");
            assert!(original_s.iter().all(|p| p.get("inputs").is_some()));
            assert!(optimized_s.iter().all(|p| p.get("inputs").is_some()));
            let email_pat_s = original_s
                .iter()
                .find(|p| p["pattern"]["property"] == "ex:email")
                .expect("email pattern exists");
            let inputs_s = email_pat_s["inputs"].as_object().expect("inputs object");
            assert!(inputs_s.get("used-values-ndv?").is_some());
            assert!(inputs_s.get("clamped-to-one?").is_some());
        })
        .await;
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
async fn explain_orders_a_small_limit_as_execution_does() {
    // Kind `Big` (10 product types) is the most selective single triple, so the
    // greedy start takes it; starting from the 12 makers in JP produces far fewer
    // rows through the chain, so an unlimited plan takes that start instead. A
    // `LIMIT 1` plan keeps the greedy start. Every explain view must report the
    // order execution plans for the query's own limit.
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
                .create_ledger("test/explain-row-goal:main")
                .await
                .expect("create ledger");
            let index_cfg = IndexConfig {
                reindex_min_bytes: 0,
                reindex_max_bytes: 10_000_000,
            };
            let mut nodes = Vec::new();
            for t in 0..20 {
                let kind = if t < 10 { "ex:Big" } else { "ex:Small" };
                nodes.push(json!({"@id": format!("ex:pt{t}"), "ex:kind": {"@id": kind}}));
            }
            for m in 0..100 {
                let country = if m < 12 {
                    "ex:JP".to_string()
                } else {
                    format!("ex:C{}", m % 8)
                };
                nodes.push(json!({"@id": format!("ex:maker{m}"), "ex:country": {"@id": country}}));
            }
            for p in 0..1000 {
                nodes.push(json!({
                    "@id": format!("ex:product{p}"),
                    "ex:ptype": {"@id": format!("ex:pt{}", p % 20)},
                    "ex:maker": {"@id": format!("ex:maker{}", (p / 20 + p) % 100)}
                }));
            }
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
            let ledger = index_and_load_db(&fluree, &handle, r.ledger, r.receipt.t).await;
            let db = graphdb_from_ledger(&ledger);

            let body =
                "?pt ex:kind ex:Big . ?p ex:ptype ?pt . ?p ex:maker ?m . ?m ex:country ex:JP";
            for (limit, expected) in [("", "country"), (" LIMIT 1", "kind")] {
                let sparql = format!(
                    "PREFIX ex: <http://example.org/>\nSELECT ?p WHERE {{ {body} }}{limit}"
                );
                let resp = fluree
                    .explain_sparql(&db, &sparql)
                    .await
                    .expect("explain_sparql");
                let (logical, optimized, physical) = first_predicates(&resp["plan"]);
                for (view, first) in [
                    ("logical", &logical),
                    ("optimized", &optimized),
                    ("physical", &physical),
                ] {
                    assert!(
                        first.contains(expected),
                        "SPARQL{limit}: the {view} plan starts at {first}, expected ex:{expected}"
                    );
                }

                let mut q = json!({
                    "@context": {"ex": "http://example.org/"},
                    "select": ["?p"],
                    "where": [
                        {"@id": "?pt", "ex:kind": {"@id": "ex:Big"}},
                        {"@id": "?p", "ex:ptype": "?pt"},
                        {"@id": "?p", "ex:maker": "?m"},
                        {"@id": "?m", "ex:country": {"@id": "ex:JP"}}
                    ]
                });
                if !limit.is_empty() {
                    q["limit"] = json!(1);
                }
                let resp = fluree.explain(&db, &q).await.expect("explain");
                let (logical, optimized, physical) = first_predicates(&resp["plan"]);
                for (view, first) in [
                    ("logical", &logical),
                    ("optimized", &optimized),
                    ("physical", &physical),
                ] {
                    assert!(
                        first.contains(expected),
                        "JSON-LD{limit}: the {view} plan starts at {first}, expected ex:{expected}"
                    );
                }
            }
        })
        .await;
}

#[tokio::test]
async fn indexed_class_stats_give_each_edge_its_subjects_types() {
    // Ten products of three types each and five untyped subjects carry
    // `ex:producer`: 30 typed facts over 15, two types per producer edge. Ten
    // people of one type carry three tags each: one type per tag edge, though
    // the property has three facts per subject. The seed look-ahead's
    // corrected estimates read these ratios and the distinct-subject count.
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
            // its view still reads the ratios from the published index. The
            // rollback (`FLUREE_PLANNER_SEED_ESTIMATES=current`) attaches none.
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
            let rolled_back =
                std::env::var("FLUREE_PLANNER_SEED_ESTIMATES").as_deref() == Ok("current");
            assert_eq!(
                planner.types_per_subject_edge.get(&producer),
                (!rolled_back).then_some(2.0)
            );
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
