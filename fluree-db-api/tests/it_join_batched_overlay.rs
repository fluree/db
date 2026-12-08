//! Differential tests for the batched subject-probe join lane under a
//! novelty overlay.
//!
//! The NestedLoopJoin batched lane (`scan_matches`) reads base leaflets
//! directly; it used to bail to per-row scans whenever the graph carried any
//! novelty. It now merges the right predicate's resolved overlay ops per
//! probed subject: novelty retracts suppress matched base rows, novelty
//! asserts inject new matches (including for subjects that exist only in
//! novelty), and cross-commit retract+re-assert chains net out via
//! `resolve_overlay_ops`.
//!
//! Each query runs against (a) the base index + novelty tail and (b) the same
//! ledger fully reindexed, asserting identical rows — plus explicit expected
//! values so a bug shared by both paths can't pass. Engagement is proven via
//! span capture: under an active overlay, the `join_flush_batched_binary`
//! span only exists when the merge mode engaged (the bail would route to
//! per-row scans, which never enter the flush).

#![cfg(feature = "native")]

use crate::support::{genesis_ledger_for_fluree, normalize_rows, span_capture};
use fluree_db_api::{FlureeBuilder, QueryInput, ReindexOptions};
use fluree_db_indexer::IndexerConfig;
use serde_json::json;

fn ctx() -> serde_json::Value {
    json!({"ex": "http://example.org/ns/"})
}

#[tokio::test]
async fn batched_subject_join_merges_novelty() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/join-batched-overlay:main";
    let ledger = genesis_ledger_for_fluree(&fluree, ledger_id).await;

    // t=1 (indexed): knows edges + ages + names. `lonely` must never join.
    let base = json!({
        "@context": ctx(),
        "@graph": [
            {"@id": "ex:alice", "ex:knows": {"@id": "ex:bob"}},
            {"@id": "ex:carol", "ex:knows": {"@id": "ex:dave"}},
            {"@id": "ex:eve",   "ex:knows": {"@id": "ex:frank"}},
            {"@id": "ex:bob",   "ex:age": 25, "ex:name": "Bob"},
            {"@id": "ex:dave",  "ex:age": 30},
            {"@id": "ex:frank", "ex:age": 40},
            {"@id": "ex:lonely", "ex:age": 99}
        ]
    });
    let receipt = fluree.insert(ledger, &base).await.expect("base insert");
    fluree
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .expect("reindex base");

    // Novelty tail (never indexed until the ground-truth phase):
    // retract dave's only match — the carol row must vanish.
    let receipt = fluree
        .update(
            receipt.ledger,
            &json!({
                "@context": ctx(),
                "where":  {"@id": "ex:dave", "ex:age": "?a"},
                "delete": {"@id": "ex:dave", "ex:age": "?a"}
            }),
        )
        .await
        .expect("retract dave age");
    // Cross-commit retract + re-assert of the same fact — must net to exactly
    // one frank row (resolve_overlay_ops keeps the latest op).
    let receipt = fluree
        .update(
            receipt.ledger,
            &json!({
                "@context": ctx(),
                "where":  {"@id": "ex:frank", "ex:age": "?a"},
                "delete": {"@id": "ex:frank", "ex:age": "?a"}
            }),
        )
        .await
        .expect("retract frank age");
    let receipt = fluree
        .insert(
            receipt.ledger,
            &json!({"@context": ctx(), "@id": "ex:frank", "ex:age": 40}),
        )
        .await
        .expect("re-assert frank age");
    // Extra assert beside a surviving base row, plus a novelty-only subject
    // (grace: reached through a novelty knows edge, with novelty-only age and
    // a dict-novelty string value).
    let _receipt = fluree
        .insert(
            receipt.ledger,
            &json!({
                "@context": ctx(),
                "@graph": [
                    {"@id": "ex:bob", "ex:age": 26},
                    {"@id": "ex:alice", "ex:knows": {"@id": "ex:grace"}},
                    {"@id": "ex:grace", "ex:age": 35, "ex:name": "Grace"}
                ]
            }),
        )
        .await
        .expect("novelty asserts");

    // Bound-subject left patterns keep the planner driving from the knows
    // side, so the right age/name probe is the batched subject lane.
    let queries: &[(&str, &str, usize)] = &[
        (
            "alice-ages",
            r"PREFIX ex: <http://example.org/ns/>
              SELECT ?b ?v WHERE { ex:alice ex:knows ?b . ?b ex:age ?v }
              ORDER BY ?b ?v",
            3, // bob 25, bob 26 (injected), grace 35 (novelty-only subject)
        ),
        (
            "carol-ages",
            r"PREFIX ex: <http://example.org/ns/>
              SELECT ?b ?v WHERE { ex:carol ex:knows ?b . ?b ex:age ?v }
              ORDER BY ?b ?v",
            0, // dave's only age was novelty-retracted
        ),
        (
            "eve-ages",
            r"PREFIX ex: <http://example.org/ns/>
              SELECT ?b ?v WHERE { ex:eve ex:knows ?b . ?b ex:age ?v }
              ORDER BY ?b ?v",
            1, // retract + re-assert nets to one frank row
        ),
        (
            "alice-names",
            r"PREFIX ex: <http://example.org/ns/>
              SELECT ?b ?n WHERE { ex:alice ex:knows ?b . ?b ex:name ?n }
              ORDER BY ?b ?n",
            2, // "Bob" (base), "Grace" (dict-novelty string)
        ),
        (
            "alice-ages-filtered",
            r"PREFIX ex: <http://example.org/ns/>
              SELECT ?b ?v WHERE { ex:alice ex:knows ?b . ?b ex:age ?v . FILTER(?v > 30) }
              ORDER BY ?b ?v",
            1, // bounds applied to injected asserts too: only grace 35
        ),
        (
            "values-novelty-key",
            r"PREFIX ex: <http://example.org/ns/>
              SELECT ?b ?v WHERE { VALUES ?b { ex:grace ex:bob } ?b ex:age ?v }
              ORDER BY ?b ?v",
            3, // bob 25 + 26, grace 35 — grace's key resolves via DictNovelty
        ),
    ];

    // Phase 1: base index + novelty tail. Each query gets its own span
    // capture so engagement is proven per query: under an active overlay the
    // flush span only exists in merge mode (the bail routes to per-row scans,
    // which never enter the flush).
    let view = fluree.db(ledger_id).await.expect("novelty view");
    let mut novelty_results = Vec::new();
    for (name, query, expected_len) in queries {
        let (spans, guard) = span_capture::init_test_tracing();
        let rows = run_query(&fluree, &view, query).await;
        drop(guard);
        assert_eq!(
            rows.len(),
            *expected_len,
            "{name}: row count under novelty; got {rows:?}"
        );
        let flushes = spans.find_spans("join_flush_batched_binary");
        assert!(
            !flushes.is_empty(),
            "{name}: batched subject lane should engage under novelty (merge \
             mode); captured spans: {:?}",
            spans.span_names()
        );
        if *name == "values-novelty-key" {
            // The novelty-only subject (ex:grace, Sid-form from VALUES) must
            // resolve through DictNovelty and accumulate alongside ex:bob —
            // accum_len 2 proves neither key fell back to a per-row scan.
            assert!(
                flushes
                    .iter()
                    .any(|s| s.fields.get("accum_len").map(String::as_str) == Some("2")),
                "{name}: both VALUES keys (incl. the novelty-only subject) \
                 should enter the batched accumulator; flush fields: {:?}",
                flushes.iter().map(|s| &s.fields).collect::<Vec<_>>()
            );
        }
        novelty_results.push(rows);
    }

    // Phase 2: ground truth — fully reindexed, same queries, identical rows.
    fluree
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .expect("reindex ground truth");
    let view = fluree.db(ledger_id).await.expect("indexed view");
    for ((name, query, _), novelty_rows) in queries.iter().zip(&novelty_results) {
        let indexed_rows = run_query(&fluree, &view, query).await;
        assert_eq!(
            &indexed_rows, novelty_rows,
            "{name}: novelty-merged batched join != reindexed ground truth"
        );
    }
}

/// Between two commits every query reads the same novelty, so a lane's
/// translation of its predicate's overlay flakes is made once and reused by
/// the queries that follow. The next commit is a different overlay: its
/// queries translate again and see what it wrote.
#[tokio::test]
async fn overlay_translation_is_reused_until_the_next_commit() {
    const PEOPLE: usize = 300;
    const REUSED: &str = "overlay ops: translation reused";
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/join-batched-overlay-shared:main";
    let ledger = genesis_ledger_for_fluree(&fluree, ledger_id).await;
    let people = |ages: std::ops::Range<usize>| -> Vec<serde_json::Value> {
        ages.map(|i| {
            json!({
                "@id": format!("ex:p{i}"),
                "ex:age": i,
                "ex:knows": {"@id": format!("ex:p{}", (i + 1) % PEOPLE)},
            })
        })
        .collect()
    };
    let receipt = fluree
        .insert(
            ledger,
            &json!({"@context": ctx(), "@graph": people(0..PEOPLE / 2)}),
        )
        .await
        .expect("base insert");
    fluree
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .expect("reindex base");
    let receipt = fluree
        .insert(
            receipt.ledger,
            &json!({"@context": ctx(), "@graph": people(PEOPLE / 2..PEOPLE)}),
        )
        .await
        .expect("novelty insert");

    let query = "PREFIX ex: <http://example.org/ns/>
        SELECT ?a ?age WHERE { ?a ex:knows ?b . ?b ex:age ?age }";
    let read = |view: fluree_db_api::GraphDb| {
        let fluree = &fluree;
        async move {
            let (spans, guard) = span_capture::init_test_tracing();
            let rows = run_query(fluree, &view, query).await;
            drop(guard);
            (rows, spans.has_event(REUSED))
        }
    };

    let view = fluree.db(ledger_id).await.expect("view");
    let (first, reused) = read(view.clone()).await;
    assert_eq!(first.len(), PEOPLE);
    assert!(!reused, "nothing is translated before the first read");
    let (second, reused) = read(view).await;
    assert!(reused, "the second read of one overlay translates nothing");
    assert_eq!(second, first);

    // p7 is indexed: its age changes in novelty. p200 is in novelty already.
    let receipt = fluree
        .update(
            receipt.ledger,
            &json!({
                "@context": ctx(),
                "where":  [{"@id": "ex:p7", "ex:age": "?a"}, {"@id": "ex:p200", "ex:age": "?b"}],
                "delete": [{"@id": "ex:p7", "ex:age": "?a"}, {"@id": "ex:p200", "ex:age": "?b"}],
                "insert": [{"@id": "ex:p7", "ex:age": 7000}, {"@id": "ex:p200", "ex:age": 2000}]
            }),
        )
        .await
        .expect("change two ages");
    drop(receipt);
    let view = fluree.db(ledger_id).await.expect("view after the commit");
    let (third, reused) = read(view).await;
    assert!(!reused, "another commit is another overlay");
    let expected: Vec<serde_json::Value> = normalize_rows(&json!((0..PEOPLE)
        .map(|i| {
            let known = (i + 1) % PEOPLE;
            let age = match known {
                7 => 7000,
                200 => 2000,
                other => other,
            };
            json!([format!("ex:p{i}"), age])
        })
        .collect::<Vec<_>>()));
    assert_eq!(third, expected);

    fluree
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .expect("reindex all");
    let view = fluree.db(ledger_id).await.expect("indexed view");
    assert_eq!(run_query(&fluree, &view, query).await, expected);
}

/// Two open transactions that each staged one statement on the same head
/// are overlays at the same `t` over the same index, with different flakes.
/// Only the overlay's content version tells their translations apart: each
/// transaction has to read what it staged, not what the other did.
#[tokio::test]
async fn open_transactions_at_one_t_read_their_own_staged_values() {
    use fluree_db_api::{GovernanceOptions, TrackingOptions};
    const PEOPLE: usize = 300;
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/join-batched-overlay-txns:main";
    let ledger = genesis_ledger_for_fluree(&fluree, ledger_id).await;
    let people: Vec<serde_json::Value> = (0..PEOPLE)
        .map(|i| {
            json!({
                "@id": format!("p{i}"),
                "@type": "Person",
                "age": i,
                "knows": {"@id": format!("p{}", (i + 1) % PEOPLE)},
            })
        })
        .collect();
    fluree
        .insert(ledger, &json!({"@graph": people}))
        .await
        .expect("base insert");
    fluree
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .expect("reindex base");

    let mut staged = Vec::new();
    for age in [1000, 2000] {
        let mut txn = fluree
            .begin_cypher_transaction(
                ledger_id,
                GovernanceOptions::default(),
                TrackingOptions::default(),
            )
            .await
            .expect("begin");
        fluree
            .cypher_transaction_write(
                &mut txn,
                &format!("MATCH (p:Person) SET p.age = {age}"),
                None,
            )
            .await
            .expect("stage");
        staged.push((age, txn));
    }

    // Each transaction twice: the second read of one reuses its own
    // translation, and never the other's.
    for (round, (age, txn)) in staged.iter().chain(&staged).enumerate() {
        let view = fluree.cypher_transaction_view(txn).await.expect("view");
        let (spans, guard) = span_capture::init_test_tracing();
        let result = fluree
            .query_cypher(&view, "MATCH (a:Person)-[:knows]->(b) RETURN b.age")
            .await
            .expect("cypher");
        let json = result
            .to_cypher_json_async(view.as_graph_db_ref())
            .await
            .expect("format");
        drop(guard);
        let rows = json["results"][0]["data"].as_array().expect("data");
        assert_eq!(rows.len(), PEOPLE);
        assert!(
            rows.iter().all(|entry| entry["row"][0] == json!(*age)),
            "the transaction that staged {age} read {:?}",
            rows.iter().find(|entry| entry["row"][0] != json!(*age))
        );
        assert_eq!(
            spans.has_event("overlay ops: translation reused"),
            round >= staged.len(),
            "round {round}"
        );
    }
}

async fn run_query(
    fluree: &fluree_db_api::Fluree,
    view: &fluree_db_api::GraphDb,
    query: &str,
) -> Vec<serde_json::Value> {
    run_input(fluree, view, &QueryInput::Sparql(query)).await
}

async fn run_input(
    fluree: &fluree_db_api::Fluree,
    view: &fluree_db_api::GraphDb,
    query: &QueryInput<'_>,
) -> Vec<serde_json::Value> {
    let result = fluree.query(view, *query).await.expect("query");
    let jsonld = result.to_jsonld(&view.snapshot).expect("to_jsonld");
    normalize_rows(&jsonld)
}

/// Differential test for the shared probe helpers under novelty: the EXISTS
/// lane, single and grouped OPTIONAL, and the property-join SPOT star walk —
/// all converted from the overlay-free bail to the per-subject ops merge.
#[tokio::test]
async fn probe_helpers_merge_novelty() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/probe-helpers-overlay:main";
    let ledger = genesis_ledger_for_fluree(&fluree, ledger_id).await;

    let base = json!({
        "@context": ctx(),
        "@graph": [
            {"@id": "ex:alice", "ex:knows": {"@id": "ex:bob"}},
            {"@id": "ex:carol", "ex:knows": {"@id": "ex:dave"}},
            {"@id": "ex:eve",   "ex:knows": {"@id": "ex:frank"}},
            {"@id": "ex:bob",   "ex:age": 25, "ex:name": "Bob", "ex:city": "Berlin"},
            {"@id": "ex:dave",  "ex:age": 30, "ex:name": "Dave", "ex:city": "Lyon"},
            {"@id": "ex:frank", "ex:age": 40, "ex:name": "Frank", "ex:city": "Oslo"},
            {"@id": "ex:lonely", "ex:age": 99},
            // Age-only filler sharing one value. The EXISTS cases below need
            // `ex:X ex:knows ?b` to win the seed race against the `?b ex:age N`
            // check: both estimates are means (knows count/ndv_subjects vs age
            // count/ndv_values), and with every age distinct the two land within
            // 0.1 of each other, so the check seeds instead and the exists lane
            // never runs — a miss only the span assertion catches.
            {"@id": "ex:pad-0", "ex:age": 50},
            {"@id": "ex:pad-1", "ex:age": 50},
            {"@id": "ex:pad-2", "ex:age": 50},
            {"@id": "ex:pad-3", "ex:age": 50},
            {"@id": "ex:pad-4", "ex:age": 50},
            {"@id": "ex:pad-5", "ex:age": 50},
            {"@id": "ex:pad-6", "ex:age": 50},
            {"@id": "ex:pad-7", "ex:age": 50}
        ]
    });
    let receipt = fluree.insert(ledger, &base).await.expect("base insert");
    fluree
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .expect("reindex base");

    // Novelty tail: dave loses his age (name survives), frank's age is
    // retracted + re-asserted, bob gains a second age, grace exists only in
    // novelty (knows edge + age + name).
    let receipt = fluree
        .update(
            receipt.ledger,
            &json!({
                "@context": ctx(),
                "where":  {"@id": "ex:dave", "ex:age": "?a"},
                "delete": {"@id": "ex:dave", "ex:age": "?a"}
            }),
        )
        .await
        .expect("retract dave age");
    let receipt = fluree
        .update(
            receipt.ledger,
            &json!({
                "@context": ctx(),
                "where":  {"@id": "ex:frank", "ex:age": "?a"},
                "delete": {"@id": "ex:frank", "ex:age": "?a"}
            }),
        )
        .await
        .expect("retract frank age");
    let receipt = fluree
        .insert(
            receipt.ledger,
            &json!({"@context": ctx(), "@id": "ex:frank", "ex:age": 40}),
        )
        .await
        .expect("re-assert frank age");
    let _receipt = fluree
        .insert(
            receipt.ledger,
            &json!({
                "@context": ctx(),
                "@graph": [
                    {"@id": "ex:bob", "ex:age": 26},
                    {"@id": "ex:alice", "ex:knows": {"@id": "ex:grace"}},
                    {"@id": "ex:grace", "ex:age": 35, "ex:name": "Grace", "ex:city": "Quito",
                     "ex:nick": "G"}
                ]
            }),
        )
        .await
        .expect("novelty asserts");

    // (name, query, expected row count, engagement)
    enum Engage {
        ExistsFlush,
        OptionalBatched,
        GroupedOptionalBatched,
        SpotStarWalk,
        BatchedProbe,
    }
    let queries: &[(&str, &str, usize, Engage)] = &[
        (
            "exists-injected-age",
            r"PREFIX ex: <http://example.org/ns/>
              SELECT ?b WHERE { ex:alice ex:knows ?b . ?b ex:age 26 } ORDER BY ?b",
            1, // bob: his 26 exists only in novelty
            Engage::ExistsFlush,
        ),
        (
            "exists-retracted-age",
            r"PREFIX ex: <http://example.org/ns/>
              SELECT ?b WHERE { ex:carol ex:knows ?b . ?b ex:age 30 } ORDER BY ?b",
            0, // dave's 30 was novelty-retracted
            Engage::ExistsFlush,
        ),
        (
            "optional-retracted-row-survives",
            r"PREFIX ex: <http://example.org/ns/>
              SELECT ?b ?v WHERE { ex:carol ex:knows ?b . OPTIONAL { ?b ex:age ?v } }
              ORDER BY ?b ?v",
            1, // dave row stays with ?v unbound — never dropped
            Engage::OptionalBatched,
        ),
        (
            "optional-injected",
            r"PREFIX ex: <http://example.org/ns/>
              SELECT ?b ?v WHERE { ex:alice ex:knows ?b . OPTIONAL { ?b ex:age ?v } }
              ORDER BY ?b ?v",
            3, // bob 25 + 26 (injected), grace 35 (novelty-only subject)
            Engage::OptionalBatched,
        ),
        (
            // Two consecutive single-triple OPTIONALs take the grouped
            // builder (a multi-triple OPTIONAL block goes through the
            // correlated per-row chain, whose inner joins merge via the
            // batched subject lane instead).
            "grouped-optional",
            r"PREFIX ex: <http://example.org/ns/>
              SELECT ?b ?v ?n
              WHERE { ex:alice ex:knows ?b .
                      OPTIONAL { ?b ex:age ?v } OPTIONAL { ?b ex:name ?n } }
              ORDER BY ?b ?v ?n",
            3, // bob (25,Bob) + (26,Bob), grace (35,Grace)
            Engage::GroupedOptionalBatched,
        ),
        (
            // The bound object anchors the star on PropertyJoinOperator
            // (pure variable-object stars stay on the sequential join chain).
            "property-join-spot-walk",
            r#"PREFIX ex: <http://example.org/ns/>
              SELECT ?s ?v ?n
              WHERE { ?s ex:city "Quito" . ?s ex:age ?v . ?s ex:name ?n }
              ORDER BY ?s ?v ?n"#,
            1, // grace — city/age/name are all novelty-only
            Engage::SpotStarWalk,
        ),
        (
            // ex:missing is no predicate of the ledger's, so the star probe
            // reads nothing for it while it merges the other predicates'
            // novelty: the star matches nothing, rather than refusing.
            "property-join-spot-walk-unknown-predicate",
            r#"PREFIX ex: <http://example.org/ns/>
              SELECT ?s ?v ?m
              WHERE { ?s ex:city "Quito" . ?s ex:age ?v . ?s ex:missing ?m }
              ORDER BY ?s ?v ?m"#,
            0,
            Engage::SpotStarWalk,
        ),
        (
            // ex:nick exists only in novelty, so the whole-star SPOT plan
            // declines and the remaining base predicates take the chunked
            // batched probes instead (the novelty-only predicate full-scans).
            "property-join-chunked-probe",
            r#"PREFIX ex: <http://example.org/ns/>
              SELECT ?s ?k
              WHERE { ?s ex:city "Quito" . ?s ex:age 35 . ?s ex:nick ?k }
              ORDER BY ?s ?k"#,
            1, // grace ("G"); both base predicates are bound-object so one of
            // them probes right after the driver (the novelty-only ex:nick
            // declines the SPOT walk and full-scans)
            Engage::BatchedProbe,
        ),
    ];

    let view = fluree.db(ledger_id).await.expect("novelty view");
    let mut novelty_results = Vec::new();
    for (name, query, expected_len, engage) in queries {
        let (spans, guard) = span_capture::init_test_tracing();
        let rows = run_query(&fluree, &view, query).await;
        drop(guard);
        assert_eq!(
            rows.len(),
            *expected_len,
            "{name}: row count under novelty; got {rows:?}"
        );
        match engage {
            Engage::ExistsFlush => {
                assert!(
                    spans.has_span("join_flush_batched_exists_binary"),
                    "{name}: exists lane should engage under novelty; spans: {:?}",
                    spans.span_names()
                );
            }
            Engage::OptionalBatched => {
                assert!(
                    spans.has_event("optional batched probe complete"),
                    "{name}: single OPTIONAL should stay batched under novelty"
                );
            }
            Engage::GroupedOptionalBatched => {
                assert!(
                    spans.has_event("grouped optional batched probe complete"),
                    "{name}: grouped OPTIONAL should stay batched under novelty"
                );
            }
            Engage::SpotStarWalk => {
                let opens = spans.find_events("property_join: complete");
                assert!(
                    opens
                        .iter()
                        .any(|e| e.fields.get("used_spot_star_walk").map(String::as_str)
                            == Some("true")),
                    "{name}: property join should use the SPOT star walk under \
                     novelty; events: {opens:?}"
                );
            }
            Engage::BatchedProbe => {
                let opens = spans.find_events("property_join: complete");
                assert!(
                    opens
                        .iter()
                        .any(|e| e.fields.get("used_batched_probe").map(String::as_str)
                            == Some("true")),
                    "{name}: property join should use the chunked batched probes \
                     under novelty; events: {opens:?}"
                );
            }
        }
        novelty_results.push(rows);
    }

    fluree
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .expect("reindex ground truth");
    let view = fluree.db(ledger_id).await.expect("indexed view");
    for ((name, query, _, _), novelty_rows) in queries.iter().zip(&novelty_results) {
        let indexed_rows = run_query(&fluree, &view, query).await;
        assert_eq!(
            &indexed_rows, novelty_rows,
            "{name}: novelty-merged probe helpers != reindexed ground truth"
        );
    }
}

/// Differential test for the bound-object (OPST) lane under novelty: retracts
/// suppress matched base rows (including multi-entry `@list` refs, whose
/// retract identity lives in `o_i` — the column the lane's narrow projection
/// previously never decoded), asserts inject new matches, and novelty-only
/// subjects emit as encoded ids.
#[tokio::test]
async fn batched_object_join_merges_novelty() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/join-batched-object-overlay:main";
    let ledger = genesis_ledger_for_fluree(&fluree, ledger_id).await;

    let base = json!({
        "@context": ctx(),
        "@graph": [
            {"@id": "ex:alice", "ex:knows": {"@id": "ex:bob"}},
            {"@id": "ex:b1", "ex:author": {"@id": "ex:alice"}},
            {"@id": "ex:b2", "ex:author": {"@id": "ex:bob"}},
            {"@id": "ex:b5", "ex:authors": {"@list": [{"@id": "ex:bob"}, {"@id": "ex:bob"}]}},
            {"@id": "ex:d1", "ex:author": {"@id": "ex:dave"}}
        ]
    });
    let receipt = fluree.insert(ledger, &base).await.expect("base insert");
    fluree
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .expect("reindex base");

    // Novelty tail: b2's author retracted, b3 asserted, grace + b4 exist only
    // in novelty, and one entry of b5's two-entry author @list is retracted
    // (both flakes share (s, p, o) and differ only in o_i).
    let receipt = fluree
        .update(
            receipt.ledger,
            &json!({
                "@context": ctx(),
                "where":  {"@id": "ex:b2", "ex:author": "?a"},
                "delete": {"@id": "ex:b2", "ex:author": "?a"}
            }),
        )
        .await
        .expect("retract b2 author");
    let receipt = fluree
        .update(
            receipt.ledger,
            // Writing the list again with its head replaced retracts that
            // entry alone: the second entry is restated at its place, so its
            // retraction and assertion cancel (`ex:carol` is in none of the
            // queries below). Naming the value would retract every entry
            // holding it.
            &json!({
                "@context": ctx(),
                "delete": {"@id": "ex:b5", "ex:authors": {"@list": [{"@id": "ex:bob"}, {"@id": "ex:bob"}]}},
                "insert": {"@id": "ex:b5", "ex:authors": {"@list": [{"@id": "ex:carol"}, {"@id": "ex:bob"}]}}
            }),
        )
        .await
        .expect("retract one b5 author entry");
    let counts = (receipt.receipt.retract_count, receipt.receipt.assert_count);
    assert_eq!(counts, (1, 1), "one entry out, carol in");
    let _receipt = fluree
        .insert(
            receipt.ledger,
            &json!({
                "@context": ctx(),
                "@graph": [
                    {"@id": "ex:b3", "ex:author": {"@id": "ex:bob"}},
                    {"@id": "ex:alice", "ex:knows": {"@id": "ex:grace"}},
                    {"@id": "ex:b4", "ex:author": {"@id": "ex:grace"}}
                ]
            }),
        )
        .await
        .expect("novelty asserts");

    // (name, query, expected rows, must route through the batched-object lane).
    // The `@list` cases are JSON-LD queries, which read list entries as
    // values; SPARQL reads a list's head and cells.
    let list_probe = json!({
        "@context": ctx(),
        "select": ["?x"],
        "values": ["?b", [{"@id": "ex:bob"}, {"@id": "ex:dave"}]],
        "where": {"@id": "?x", "ex:authors": "?b"},
        "orderBy": ["?x"]
    });
    let list_const = json!({
        "@context": ctx(),
        "select": ["?x"],
        "where": {"@id": "?x", "ex:authors": {"@id": "ex:bob"}},
        "orderBy": ["?x"]
    });
    let queries: &[(&str, QueryInput<'_>, usize, bool)] = &[
        (
            "object-probe-mixed",
            QueryInput::Sparql(
                r"PREFIX ex: <http://example.org/ns/>
              SELECT ?b ?x WHERE { ex:alice ex:knows ?b . ?x ex:author ?b }
              ORDER BY ?b ?x",
            ),
            2, // (bob, b3 injected) + (grace novelty-only, b4 injected);
            // b2 retracted, b1/d1 authors not known by alice
            true,
        ),
        (
            "object-probe-list-retract",
            // Two rows on purpose: a SINGLE-row VALUES is folded into the
            // object position by the planner (`inline_singleton_values_objects`)
            // and takes the plain bound-object scan instead of this lane.
            // `ex:dave` has no `ex:authors` edge, so the answer is unchanged.
            QueryInput::from(&list_probe),
            1, // exactly ONE of the two o_i entries is retracted: the fate
            // check must discriminate the entries by o_i (a default-read o_i
            // would either resurrect both or drop both)
            true,
        ),
        (
            // The folded form of the same `@list` retraction, which is what a
            // one-row VALUES now plans as. Same answer, different lane.
            "object-const-list-retract",
            QueryInput::from(&list_const),
            1,
            false,
        ),
    ];

    let view = fluree.db(ledger_id).await.expect("novelty view");
    let mut novelty_results = Vec::new();
    for (name, query, expected_len, expect_lane) in queries {
        let (spans, guard) = span_capture::init_test_tracing();
        let rows = run_input(&fluree, &view, query).await;
        drop(guard);
        assert_eq!(
            rows.len(),
            *expected_len,
            "{name}: row count under novelty; got {rows:?}"
        );
        if *expect_lane {
            assert!(
                spans.has_span("join_flush_batched_object_binary"),
                "{name}: bound-object lane should engage under novelty; spans: {:?}",
                spans.span_names()
            );
            assert!(
                spans.has_event("join batched object flush merged novelty overlay"),
                "{name}: object flush should merge the overlay"
            );
        }
        novelty_results.push(rows);
    }

    fluree
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .expect("reindex ground truth");
    let view = fluree.db(ledger_id).await.expect("indexed view");
    for ((name, query, _, _), novelty_rows) in queries.iter().zip(&novelty_results) {
        let indexed_rows = run_input(&fluree, &view, query).await;
        assert_eq!(
            &indexed_rows, novelty_rows,
            "{name}: novelty-merged object join != reindexed ground truth"
        );
    }
}

/// The bound-object lane reads a predicate's POST rows, where its refs share
/// a leaflet with its literals, and only the ref rows may answer. `ex:topic`
/// puts literals on both sides of the refs (numbers and strings sort below,
/// language-tagged strings above), so the leaflet's object keys are not
/// ordered as a whole. `ex:tag` loses every ref after the first index, which
/// leaves its leaflet holding strings alone: a query at the earlier `t` needs
/// rows that neither the leaflet's type constant nor its keys describe.
#[tokio::test]
async fn batched_object_join_reads_refs_among_literals() {
    refs_among_literals("it/join-batched-object-mixed:main", ReindexOptions::default).await;
}

/// The same shapes over an index of two-row leaflets, two to a leaf, so an
/// object's run spans leaflets and leaves and the walk jumps between leaves.
#[tokio::test]
async fn batched_object_join_reads_refs_among_literals_across_small_leaflets() {
    refs_among_literals("it/join-batched-object-mixed-small:main", || {
        ReindexOptions::default().with_indexer_config(
            IndexerConfig::default()
                .with_leaflet_rows(2)
                .with_leaf_rows(4),
        )
    })
    .await;
}

async fn refs_among_literals(ledger_id: &str, reindex_opts: fn() -> ReindexOptions) {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = genesis_ledger_for_fluree(&fluree, ledger_id).await;

    let lang = |value: &str, language: &str| json!({"@value": value, "@language": language});
    let base = json!({
        "@context": ctx(),
        "@graph": [
            {"@id": "ex:alice", "ex:knows": [
                {"@id": "ex:bob"}, {"@id": "ex:carol"}, {"@id": "ex:erin"}
            ]},
            {"@id": "ex:d1", "ex:topic": {"@id": "ex:bob"}, "ex:tag": {"@id": "ex:bob"}},
            {"@id": "ex:d2", "ex:topic": {"@id": "ex:carol"}, "ex:tag": {"@id": "ex:carol"}},
            {"@id": "ex:d3", "ex:topic": [{"@id": "ex:bob"}, 7, "bob"]},
            {"@id": "ex:d4", "ex:topic": [1, 2, "carol"], "ex:tag": [
                "bob", "carol", "erin", "dave", "frank", "grace"
            ]},
            {"@id": "ex:d5", "ex:topic": [
                lang("bob", "en"), lang("carol", "en"), lang("erin", "en"), lang("dave", "en"),
                lang("bob", "fr"), lang("carol", "fr"), lang("erin", "fr"), lang("dave", "fr")
            ]}
        ]
    });
    let receipt = fluree.insert(ledger, &base).await.expect("base insert");
    let base_t = receipt.ledger.t();
    fluree
        .reindex(ledger_id, reindex_opts())
        .await
        .expect("reindex base");

    let topic_jsonld = json!({
        "@context": ctx(),
        "select": ["?b", "?x"],
        "where": [{"@id": "ex:alice", "ex:knows": "?b"}, {"@id": "?x", "ex:topic": "?b"}]
    });
    let queries: [(&str, QueryInput<'_>); 3] = [
        (
            "topic-sparql",
            QueryInput::Sparql(
                r"PREFIX ex: <http://example.org/ns/>
                  SELECT ?b ?x WHERE { ex:alice ex:knows ?b . ?x ex:topic ?b }",
            ),
        ),
        ("topic-jsonld", QueryInput::from(&topic_jsonld)),
        (
            "tag-sparql",
            QueryInput::Sparql(
                r"PREFIX ex: <http://example.org/ns/>
                  SELECT ?b ?x WHERE { ex:alice ex:knows ?b . ?x ex:tag ?b }",
            ),
        ),
    ];
    let pairs = |rows: &[(&str, &str)]| -> Vec<serde_json::Value> {
        normalize_rows(&json!(rows
            .iter()
            .map(|(b, x)| json!([format!("ex:{b}"), format!("ex:{x}")]))
            .collect::<Vec<_>>()))
    };
    // Every phase must answer through the lane, or it proves nothing about it.
    let check = |phase: &'static str, view: fluree_db_api::GraphDb, expected: [Vec<_>; 3]| {
        let (fluree, queries) = (&fluree, &queries);
        async move {
            for ((name, query), expected) in queries.iter().zip(expected) {
                let (spans, guard) = span_capture::init_test_tracing();
                let rows = run_input(fluree, &view, query).await;
                drop(guard);
                assert_eq!(rows, expected, "{phase}/{name}");
                assert!(
                    spans.has_span("join_flush_batched_object_binary"),
                    "{phase}/{name}: bound-object lane should engage; spans: {:?}",
                    spans.span_names()
                );
            }
        }
    };

    let at_base = || {
        let topic = pairs(&[("bob", "d1"), ("bob", "d3"), ("carol", "d2")]);
        [
            topic.clone(),
            topic,
            pairs(&[("bob", "d1"), ("carol", "d2")]),
        ]
    };
    let view = fluree.db(ledger_id).await.expect("indexed view");
    check("indexed", view, at_base()).await;

    // Novelty: `ex:tag` loses both refs; `ex:topic` loses one and gains one.
    let ledger = fluree.ledger(ledger_id).await.expect("indexed ledger");
    let receipt = fluree
        .update(
            ledger,
            &json!({
                "@context": ctx(),
                "delete": [
                    {"@id": "ex:d1", "ex:tag": {"@id": "ex:bob"}},
                    {"@id": "ex:d2", "ex:tag": {"@id": "ex:carol"}},
                    {"@id": "ex:d3", "ex:topic": {"@id": "ex:bob"}}
                ],
                "insert": {"@id": "ex:d6", "ex:topic": {"@id": "ex:carol"}}
            }),
        )
        .await
        .expect("novelty update");
    assert!(receipt.ledger.t() > base_t);
    let at_head = || {
        let topic = pairs(&[("bob", "d1"), ("carol", "d2"), ("carol", "d6")]);
        [topic.clone(), topic, pairs(&[])]
    };
    let view = fluree.db(ledger_id).await.expect("novelty view");
    check("novelty", view, at_head()).await;

    fluree
        .reindex(ledger_id, reindex_opts())
        .await
        .expect("reindex head");
    let view = fluree.db(ledger_id).await.expect("reindexed view");
    check("reindexed", view, at_head()).await;
    let view = fluree.db_at_t(ledger_id, base_t).await.expect("base view");
    check("reindexed, at the base t", view, at_base()).await;
}

/// The bound-object lane keys a string term on its exact `(o_type, o_key)`:
/// `"bob"`, `"bob"@en`, `"zed"^^xsd:anyURI` and `"zed"^^ex:code` share a string
/// id with a term they must not join. Each case counts the left rows the lane
/// took, so a term cannot pass by falling back to the per-row scan — nor a
/// number (`7`), which matches across datatypes, by riding the lane.
#[tokio::test]
async fn batched_object_join_reads_string_terms() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/join-batched-object-strings:main";
    let ledger = genesis_ledger_for_fluree(&fluree, ledger_id).await;

    let context = json!({
        "ex": "http://example.org/ns/",
        "xsd": "http://www.w3.org/2001/XMLSchema#"
    });
    let lang = |value: &str, language: &str| json!({"@value": value, "@language": language});
    let typed = |value: &str, datatype: &str| json!({"@value": value, "@type": datatype});
    // Enough `ex:tag` rows that the planner drives from `ex:says`.
    let many_refs: Vec<_> = (1..=14)
        .map(|i| json!({"@id": format!("ex:r{i}")}))
        .collect();
    let base = json!({
        "@context": context,
        "@graph": [
            {"@id": "ex:alice", "ex:says": [
                "bob", "nobody", "erin", lang("carol", "en"), lang("dave", "fr"),
                typed("zed", "xsd:anyURI"), typed("zed", "ex:code"), 7
            ]},
            {"@id": "ex:mix", "ex:says": [{"@id": "ex:bob"}, "bob", lang("bob", "en")]},
            {"@id": "ex:d1", "ex:topic": "bob"},
            {"@id": "ex:d2", "ex:topic": lang("bob", "en")},
            {"@id": "ex:d3", "ex:topic": lang("carol", "en")},
            {"@id": "ex:d4", "ex:topic": "carol"},
            {"@id": "ex:d5", "ex:topic": lang("carol", "fr")},
            {"@id": "ex:d6", "ex:topic": lang("dave", "fr")},
            {"@id": "ex:d7", "ex:topic": {"@id": "ex:bob"}},
            {"@id": "ex:d8", "ex:topic": 7},
            {"@id": "ex:d9", "ex:topic": ["bob", typed("zed", "xsd:anyURI")]},
            {"@id": "ex:d10", "ex:topic": "zed"},
            {"@id": "ex:d11", "ex:topic": "erin"},
            {"@id": "ex:d18", "ex:topic": typed("zed", "ex:code")},
            {"@id": "ex:d20", "ex:tag": "bob"},
            {"@id": "ex:d21", "ex:tag": "erin"},
            {"@id": "ex:d22", "ex:tag": {"@id": "ex:bob"}},
            {"@id": "ex:d23", "ex:tag": {"@id": "ex:carol"}},
            {"@id": "ex:d24", "ex:tag": many_refs}
        ]
    });
    let receipt = fluree.insert(ledger, &base).await.expect("base insert");
    let base_t = receipt.ledger.t();
    fluree
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .expect("reindex base");

    let topic_jsonld = json!({
        "@context": context,
        "select": ["?v", "?x"],
        "where": [{"@id": "ex:alice", "ex:says": "?v"}, {"@id": "?x", "ex:topic": "?v"}]
    });
    let queries: [(&str, QueryInput<'_>); 4] = [
        (
            "topic-sparql",
            QueryInput::Sparql(
                r"PREFIX ex: <http://example.org/ns/>
                  PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
                  SELECT ?v ?x WHERE { ex:alice ex:says ?v . ?x ex:topic ?v }",
            ),
        ),
        ("topic-jsonld", QueryInput::from(&topic_jsonld)),
        // Refs and strings in one flush.
        (
            "mixed-sparql",
            QueryInput::Sparql(
                r"PREFIX ex: <http://example.org/ns/>
                  SELECT ?v ?x WHERE { ex:mix ex:says ?v . ?x ex:topic ?v }",
            ),
        ),
        // `ex:tag` loses its strings after the first index, so at the earlier
        // `t` the lane needs rows its leaflet's type constant does not describe.
        (
            "tag-sparql",
            QueryInput::Sparql(
                r"PREFIX ex: <http://example.org/ns/>
                  SELECT ?v ?x WHERE { ex:alice ex:says ?v . ?x ex:tag ?v }",
            ),
        ),
    ];
    let rows = |rows: &[(serde_json::Value, &str)]| -> Vec<serde_json::Value> {
        normalize_rows(&json!(rows
            .iter()
            .map(|(v, x)| json!([v, format!("ex:{x}")]))
            .collect::<Vec<_>>()))
    };
    // `(rows, left rows on the lane)` per query.
    type Expected = [(Vec<serde_json::Value>, usize); 4];
    let check = |phase: &'static str, view: fluree_db_api::GraphDb, expected: Expected| {
        let (fluree, queries) = (&fluree, &queries);
        async move {
            for ((name, query), (expected, lane_rows)) in queries.iter().zip(expected) {
                let (spans, guard) = span_capture::init_test_tracing();
                let got = run_input(fluree, &view, query).await;
                drop(guard);
                assert_eq!(got, expected, "{phase}/{name}");
                let on_lane: usize = spans
                    .find_spans("join_flush_batched_object_binary")
                    .iter()
                    .map(|span| span.fields["accum_len"].parse::<usize>().unwrap())
                    .sum();
                assert_eq!(
                    on_lane,
                    lane_rows,
                    "{phase}/{name}: left rows on the bound-object lane; spans: {:?}",
                    spans.span_names()
                );
            }
        }
    };

    let (uri, code) = (typed("zed", "xsd:anyURI"), typed("zed", "ex:code"));
    let at_base = || -> Expected {
        let topic = rows(&[
            (json!("bob"), "d1"),
            (json!("bob"), "d9"),
            (json!("erin"), "d11"),
            (lang("carol", "en"), "d3"),
            (lang("dave", "fr"), "d6"),
            (uri.clone(), "d9"),
            (code.clone(), "d18"),
            (json!(7), "d8"),
        ]);
        let mixed = rows(&[
            (json!("ex:bob"), "d7"),
            (json!("bob"), "d1"),
            (json!("bob"), "d9"),
            (lang("bob", "en"), "d2"),
        ]);
        let tag = rows(&[(json!("bob"), "d20"), (json!("erin"), "d21")]);
        // Every value of `ex:alice ex:says` but `7`.
        [(topic.clone(), 7), (topic, 7), (mixed, 3), (tag, 7)]
    };
    let view = fluree.db(ledger_id).await.expect("indexed view");
    check("indexed", view, at_base()).await;

    // Novelty retracts and asserts string rows, one of them a string the index
    // has never seen. `"hola"@es` brings a language tag the index has no id
    // for: that row has no key until the reindex.
    let ledger = fluree.ledger(ledger_id).await.expect("indexed ledger");
    let receipt = fluree
        .update(
            ledger,
            &json!({
                "@context": context,
                "delete": [
                    {"@id": "ex:d1", "ex:topic": "bob"},
                    {"@id": "ex:d3", "ex:topic": lang("carol", "en")},
                    {"@id": "ex:d20", "ex:tag": "bob"},
                    {"@id": "ex:d21", "ex:tag": "erin"}
                ],
                "insert": [
                    {"@id": "ex:alice", "ex:says": ["fresh", lang("hola", "es")]},
                    {"@id": "ex:d12", "ex:topic": "bob"},
                    {"@id": "ex:d13", "ex:topic": lang("bob", "en")},
                    {"@id": "ex:d14", "ex:topic": lang("dave", "fr")},
                    {"@id": "ex:d15", "ex:topic": "fresh"},
                    {"@id": "ex:d17", "ex:topic": "hola"}
                ]
            }),
        )
        .await
        .expect("novelty update");
    assert!(receipt.ledger.t() > base_t);
    let at_head = |keyed: usize| -> Expected {
        let topic = rows(&[
            (json!("bob"), "d9"),
            (json!("bob"), "d12"),
            (json!("erin"), "d11"),
            (lang("dave", "fr"), "d6"),
            (lang("dave", "fr"), "d14"),
            (uri.clone(), "d9"),
            (code.clone(), "d18"),
            (json!(7), "d8"),
            (json!("fresh"), "d15"),
        ]);
        let mixed = rows(&[
            (json!("ex:bob"), "d7"),
            (json!("bob"), "d9"),
            (json!("bob"), "d12"),
            (lang("bob", "en"), "d2"),
            (lang("bob", "en"), "d13"),
        ]);
        [
            (topic.clone(), keyed),
            (topic, keyed),
            (mixed, 3),
            (rows(&[]), keyed),
        ]
    };
    let view = fluree.db(ledger_id).await.expect("novelty view");
    check("novelty", view, at_head(8)).await;

    fluree
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .expect("reindex head");
    let view = fluree.db(ledger_id).await.expect("reindexed view");
    check("reindexed", view, at_head(9)).await;
    let view = fluree.db_at_t(ledger_id, base_t).await.expect("base view");
    check("reindexed, at the base t", view, at_base()).await;
}

/// A bound-object walk reconciles against the novelty of the type it probes.
/// `ex:topic` holds refs and strings: string novelty on it is nothing to a ref
/// probe, and ref novelty nothing to a string probe, so each phase says which
/// of the two flushes merges the overlay and which reads the index as it is.
#[tokio::test]
async fn batched_object_join_merges_only_the_probed_types_novelty() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/join-batched-object-typed-novelty:main";
    let ledger = genesis_ledger_for_fluree(&fluree, ledger_id).await;

    // Enough `ex:topic` rows that the planner drives from `ex:alice`.
    let many_refs: Vec<_> = (1..=14)
        .map(|i| json!({"@id": format!("ex:r{i}")}))
        .collect();
    let base = json!({
        "@context": ctx(),
        "@graph": [
            {
                "@id": "ex:alice",
                "ex:knows": [{"@id": "ex:bob"}, {"@id": "ex:carol"}],
                "ex:says": ["bob", "carol"]
            },
            {"@id": "ex:d1", "ex:topic": {"@id": "ex:bob"}},
            {"@id": "ex:d2", "ex:topic": {"@id": "ex:carol"}},
            {"@id": "ex:d3", "ex:topic": "bob"},
            {"@id": "ex:d9", "ex:topic": many_refs}
        ]
    });
    fluree.insert(ledger, &base).await.expect("base insert");
    fluree
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .expect("reindex base");

    let refs_jsonld = json!({
        "@context": ctx(),
        "select": ["?v", "?x"],
        "where": [{"@id": "ex:alice", "ex:knows": "?v"}, {"@id": "?x", "ex:topic": "?v"}]
    });
    let strings_jsonld = json!({
        "@context": ctx(),
        "select": ["?v", "?x"],
        "where": [{"@id": "ex:alice", "ex:says": "?v"}, {"@id": "?x", "ex:topic": "?v"}]
    });
    // Refs, refs, strings, strings.
    let queries: [(&str, QueryInput<'_>); 4] = [
        (
            "refs-sparql",
            QueryInput::Sparql(
                r"PREFIX ex: <http://example.org/ns/>
                  SELECT ?v ?x WHERE { ex:alice ex:knows ?v . ?x ex:topic ?v }",
            ),
        ),
        ("refs-jsonld", QueryInput::from(&refs_jsonld)),
        (
            "strings-sparql",
            QueryInput::Sparql(
                r"PREFIX ex: <http://example.org/ns/>
                  SELECT ?v ?x WHERE { ex:alice ex:says ?v . ?x ex:topic ?v }",
            ),
        ),
        ("strings-jsonld", QueryInput::from(&strings_jsonld)),
    ];
    let rows = |rows: &[(&str, &str)]| -> Vec<serde_json::Value> {
        normalize_rows(&json!(rows
            .iter()
            .map(|(v, x)| json!([v, format!("ex:{x}")]))
            .collect::<Vec<_>>()))
    };
    // `(rows, whether the flush merges the overlay)` for refs and for strings.
    type Expected = [(Vec<serde_json::Value>, bool); 2];
    let check = |phase: &'static str, view: fluree_db_api::GraphDb, expected: Expected| {
        let (fluree, queries) = (&fluree, &queries);
        async move {
            for (i, (name, query)) in queries.iter().enumerate() {
                let (expected, merges) = &expected[i / 2];
                let (spans, guard) = span_capture::init_test_tracing();
                let got = run_input(fluree, &view, query).await;
                drop(guard);
                assert_eq!(&got, expected, "{phase}/{name}");
                assert!(
                    spans.has_span("join_flush_batched_object_binary"),
                    "{phase}/{name}: bound-object lane should engage; spans: {:?}",
                    spans.span_names()
                );
                assert_eq!(
                    spans.has_event("join batched object flush merged novelty overlay"),
                    *merges,
                    "{phase}/{name}: flush merging the overlay"
                );
            }
        }
    };

    let ref_rows = rows(&[("ex:bob", "d1"), ("ex:carol", "d2")]);
    let view = fluree.db(ledger_id).await.expect("indexed view");
    let indexed = [(ref_rows.clone(), false), (rows(&[("bob", "d3")]), false)];
    check("indexed", view, indexed).await;

    let ledger = fluree.ledger(ledger_id).await.expect("indexed ledger");
    fluree
        .update(
            ledger,
            &json!({
                "@context": ctx(),
                "delete": {"@id": "ex:d3", "ex:topic": "bob"},
                "insert": {"@id": "ex:d4", "ex:topic": "carol"}
            }),
        )
        .await
        .expect("string novelty");
    let view = fluree.db(ledger_id).await.expect("string-novelty view");
    let string_rows = rows(&[("carol", "d4")]);
    let strings_only = [(ref_rows, false), (string_rows.clone(), true)];
    check("string novelty", view, strings_only).await;

    fluree
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .expect("reindex strings");
    let ledger = fluree.ledger(ledger_id).await.expect("reindexed ledger");
    let receipt = fluree
        .update(
            ledger,
            &json!({
                "@context": ctx(),
                "delete": {"@id": "ex:d1", "ex:topic": {"@id": "ex:bob"}},
                "insert": {"@id": "ex:d5", "ex:topic": {"@id": "ex:carol"}}
            }),
        )
        .await
        .expect("ref novelty");
    let view = fluree.db(ledger_id).await.expect("ref-novelty view");
    let ref_rows = rows(&[("ex:carol", "d2"), ("ex:carol", "d5")]);
    let refs_only = [(ref_rows.clone(), true), (string_rows, false)];
    check("ref novelty", view, refs_only).await;

    fluree
        .insert(
            receipt.ledger,
            &json!({"@context": ctx(), "@graph": [{"@id": "ex:d6", "ex:topic": "bob"}]}),
        )
        .await
        .expect("string novelty over ref novelty");
    let view = fluree.db(ledger_id).await.expect("mixed-novelty view");
    let string_rows = rows(&[("bob", "d6"), ("carol", "d4")]);
    let both = |merges: bool| [(ref_rows.clone(), merges), (string_rows.clone(), merges)];
    check("both", view, both(true)).await;

    fluree
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .expect("reindex head");
    let view = fluree.db(ledger_id).await.expect("reindexed view");
    check("reindexed", view, both(false)).await;
}

/// Decimal (NumBig arena) overlay translation: retracts and re-asserts of
/// already-indexed `xsd:decimal` values resolve to their arena handles, so
/// the batched lane stays live (previously ANY decimal in novelty declined
/// the whole predicate lane and, on the range path, warned per flake). A
/// value the index has never seen has no handle — the lane declines to the
/// overlay-correct fallback.
#[tokio::test]
async fn batched_join_decimal_novelty() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/join-batched-decimal:main";
    let ledger = genesis_ledger_for_fluree(&fluree, ledger_id).await;

    fn dec(v: &str) -> serde_json::Value {
        json!({"@value": v, "@type": "http://www.w3.org/2001/XMLSchema#decimal"})
    }

    let base = json!({
        "@context": ctx(),
        "@graph": [
            {"@id": "ex:alice", "ex:knows": {"@id": "ex:bob"}},
            {"@id": "ex:carol", "ex:knows": {"@id": "ex:dave"}},
            {"@id": "ex:eve",   "ex:knows": {"@id": "ex:frank"}},
            {"@id": "ex:bob",   "ex:budget": dec("19.99")},
            {"@id": "ex:dave",  "ex:budget": dec("30.50")},
            {"@id": "ex:frank", "ex:budget": dec("40.25")}
        ]
    });
    let receipt = fluree.insert(ledger, &base).await.expect("base insert");
    fluree
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .expect("reindex base");

    // Novelty phase A: only arena-resolvable decimal ops — dave's budget
    // retracted, frank's retracted and re-asserted with the same value.
    let receipt = fluree
        .update(
            receipt.ledger,
            &json!({
                "@context": ctx(),
                "where":  {"@id": "ex:dave", "ex:budget": "?v"},
                "delete": {"@id": "ex:dave", "ex:budget": "?v"}
            }),
        )
        .await
        .expect("retract dave budget");
    let receipt = fluree
        .update(
            receipt.ledger,
            &json!({
                "@context": ctx(),
                "where":  {"@id": "ex:frank", "ex:budget": "?v"},
                "delete": {"@id": "ex:frank", "ex:budget": "?v"}
            }),
        )
        .await
        .expect("retract frank budget");
    let receipt = fluree
        .insert(
            receipt.ledger,
            &json!({"@context": ctx(), "@id": "ex:frank", "ex:budget": dec("40.25")}),
        )
        .await
        .expect("re-assert frank budget");

    let phase_a: &[(&str, &str, usize)] = &[
        (
            "carol-budget-retracted",
            r"PREFIX ex: <http://example.org/ns/>
              SELECT ?v WHERE { ex:carol ex:knows ?b . ?b ex:budget ?v } ORDER BY ?v",
            0,
        ),
        (
            "eve-budget-reasserted",
            r"PREFIX ex: <http://example.org/ns/>
              SELECT ?v WHERE { ex:eve ex:knows ?b . ?b ex:budget ?v } ORDER BY ?v",
            1,
        ),
        (
            "alice-budget-base",
            r"PREFIX ex: <http://example.org/ns/>
              SELECT ?v WHERE { ex:alice ex:knows ?b . ?b ex:budget ?v } ORDER BY ?v",
            1,
        ),
    ];

    let view = fluree.db(ledger_id).await.expect("phase A view");
    let mut results_a = Vec::new();
    for (name, query, expected_len) in phase_a {
        let (spans, guard) = span_capture::init_test_tracing();
        let rows = run_query(&fluree, &view, query).await;
        drop(guard);
        assert_eq!(rows.len(), *expected_len, "{name}: rows; got {rows:?}");
        // Arena-resolved decimal ops keep the lane live — engagement proves
        // translation succeeded (a single untranslatable op would decline
        // the predicate's lane entirely).
        assert!(
            spans.has_span("join_flush_batched_binary"),
            "{name}: decimal ops should translate and keep the batched lane \
             live; spans: {:?}",
            spans.span_names()
        );
        results_a.push(rows);
    }

    // Novelty phase B: a decimal the index has never seen — no arena handle,
    // so the budget lane declines and the fallback serves (still correct).
    let _receipt = fluree
        .insert(
            receipt.ledger,
            &json!({
                "@context": ctx(),
                "@graph": [
                    {"@id": "ex:alice", "ex:knows": {"@id": "ex:grace"}},
                    {"@id": "ex:grace", "ex:budget": dec("55.55")}
                ]
            }),
        )
        .await
        .expect("novelty-new decimal");

    // Second view fetch after more commits: db() must reflect the latest
    // commit (read-your-writes), even with a handle cached from phase A.
    let view = fluree.db(ledger_id).await.expect("phase B view");
    let alice_q = r"PREFIX ex: <http://example.org/ns/>
        SELECT ?v WHERE { ex:alice ex:knows ?b . ?b ex:budget ?v } ORDER BY ?v";
    let rows_b = run_query(&fluree, &view, alice_q).await;
    assert_eq!(rows_b.len(), 2, "phase B: bob + grace; got {rows_b:?}");

    // Ground truth for both phases' final state.
    fluree
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .expect("reindex ground truth");
    let view = fluree.db(ledger_id).await.expect("indexed view");
    // Decimal rendering differs between raw-flake-served values (plain
    // string) and arena-decoded ones (`{"@value": …}`) — a pre-existing
    // formatter discrepancy — so compare extracted decimal values rather
    // than exact JSON shapes.
    let indexed_b = run_query(&fluree, &view, alice_q).await;
    assert_eq!(
        decimal_values(&indexed_b),
        decimal_values(&rows_b),
        "phase B != reindexed ground truth"
    );
    for ((name, query, _), novelty_rows) in phase_a.iter().zip(&results_a) {
        // dave/frank state is unchanged by phase B; their queries must match.
        if *name == "alice-budget-base" {
            continue;
        }
        let indexed_rows = run_query(&fluree, &view, query).await;
        assert_eq!(
            decimal_values(&indexed_rows),
            decimal_values(novelty_rows),
            "{name} != reindexed ground truth"
        );
    }
}

/// Extract decimal lexical values from result rows regardless of whether the
/// formatter rendered them as plain strings or `{"@value": …}` objects.
fn decimal_values(rows: &[serde_json::Value]) -> Vec<String> {
    let mut out: Vec<String> = rows
        .iter()
        .flat_map(|row| row.as_array().into_iter().flatten())
        .map(|cell| match cell {
            serde_json::Value::String(s) => s.clone(),
            serde_json::Value::Object(o) => o
                .get("@value")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string(),
            other => other.to_string(),
        })
        .collect();
    out.sort();
    out
}

/// Three subjects probed across a predicate partition of many leaflets: the
/// batched subject lane loads only the leaflets that can hold them, where it
/// used to load every leaflet between the lowest and highest probed subject.
/// Pinned on the indexed lane and under novelty, with a time-travel read whose
/// replay must still restore a changed value.
#[tokio::test]
async fn batched_subject_join_loads_only_leaflets_holding_probed_subjects() {
    const LANE: &str = "join batched binary scan complete";
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/join-batched-leaflet-skip:main";
    let ledger = genesis_ledger_for_fluree(&fluree, ledger_id).await;
    let small_leaflets = || {
        ReindexOptions::default().with_indexer_config(IndexerConfig::default().with_leaflet_rows(4))
    };

    // The hub lands in its own commit: refs minted with it would take
    // adjacent subject ids and share one leaflet.
    let graph: Vec<serde_json::Value> = (0..120)
        .map(|i| json!({"@id": format!("ex:s{i:03}"), "ex:val": i}))
        .collect();
    let receipt = fluree
        .insert(ledger, &json!({"@context": ctx(), "@graph": graph}))
        .await
        .expect("base insert");
    let hub = json!({"@context": ctx(), "@id": "ex:hub", "ex:ref": [
        {"@id": "ex:s005"}, {"@id": "ex:s060"}, {"@id": "ex:s115"}
    ]});
    let receipt = fluree.insert(receipt.ledger, &hub).await.expect("hub");
    let base_t = receipt.ledger.t();
    fluree
        .update(
            receipt.ledger,
            &json!({
                "@context": ctx(),
                "delete": {"@id": "ex:s060", "ex:val": 60},
                "insert": {"@id": "ex:s060", "ex:val": 600}
            }),
        )
        .await
        .expect("change s060");
    fluree
        .reindex(ledger_id, small_leaflets())
        .await
        .expect("reindex");

    let query = r"PREFIX ex: <http://example.org/ns/>
        SELECT ?s ?v WHERE { ex:hub ex:ref ?s . ?s ex:val ?v }";
    let (spans, guard) = span_capture::init_test_tracing();
    // Sibling tests share the lane's callsite and can pin its interest to
    // "never" while the subscriber installs: run once, then recompute.
    let view = fluree.db(ledger_id).await.expect("indexed view");
    run_query(&fluree, &view, query).await;
    tracing::callsite::rebuild_interest_cache();
    let leaflets_loaded = |from: usize| -> Vec<u64> {
        spans.find_events(LANE)[from..]
            .iter()
            .map(|e| e.fields["leaflets_scanned"].parse().expect("count"))
            .collect()
    };
    let vals = |rows: &[serde_json::Value]| -> Vec<i64> {
        let mut v: Vec<i64> = rows.iter().map(|r| r[1].as_i64().expect("int")).collect();
        v.sort_unstable();
        v
    };

    let before = spans.find_events(LANE).len();
    let rows = run_query(&fluree, &view, query).await;
    assert_eq!(vals(&rows), [5, 115, 600], "indexed: {rows:?}");
    assert_eq!(
        leaflets_loaded(before),
        [3],
        "indexed: one leaflet per subject"
    );

    let view = fluree.db_at_t(ledger_id, base_t).await.expect("base view");
    let rows = run_query(&fluree, &view, query).await;
    assert_eq!(
        vals(&rows),
        [5, 60, 115],
        "replayed to the base t: {rows:?}"
    );

    let ledger = fluree.ledger(ledger_id).await.expect("indexed ledger");
    fluree
        .update(
            ledger,
            &json!({
                "@context": ctx(),
                "delete": {"@id": "ex:s005", "ex:val": 5},
                "insert": {"@id": "ex:s115", "ex:val": 1150}
            }),
        )
        .await
        .expect("novelty update");
    let view = fluree.db(ledger_id).await.expect("novelty view");
    let before = spans.find_events(LANE).len();
    let rows = run_query(&fluree, &view, query).await;
    assert_eq!(vals(&rows), [115, 600, 1150], "novelty: {rows:?}");
    assert_eq!(
        leaflets_loaded(before),
        [3],
        "novelty: one leaflet per subject"
    );
    drop(guard);

    fluree
        .reindex(ledger_id, small_leaflets())
        .await
        .expect("reindex ground truth");
    let view = fluree.db(ledger_id).await.expect("reindexed view");
    let rows = run_query(&fluree, &view, query).await;
    assert_eq!(vals(&rows), [115, 600, 1150], "reindexed: {rows:?}");
}

/// A label check over a hub's neighbours decodes each class once, where it
/// decoded the class of every probed row. The classes are named as Cypher
/// names a label, without a namespace, so each decode is a search of the
/// subject dictionary. Nodes with two types, a type changed in novelty and a
/// class that exists only in novelty keep the answer a reindexed ledger gives.
#[tokio::test]
async fn label_check_decodes_each_class_once() {
    const PROBE: &str = "batched subject probe complete";
    const NODES: usize = 300;
    // Fewer neighbours than the class has members, so the join starts at the hub.
    const KNOWN: usize = 120;
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/join-batched-label-check:main";
    let ledger = genesis_ledger_for_fluree(&fluree, ledger_id).await;

    let mut graph: Vec<serde_json::Value> = (0..NODES)
        .map(|i| {
            let mut types = vec![if i % 2 == 0 { "Person" } else { "Robot" }];
            if i % 3 == 0 {
                types.push("Agent");
            }
            json!({"@id": format!("ex:n{i:03}"), "@type": types})
        })
        .collect();
    let neighbours: Vec<serde_json::Value> = (0..KNOWN)
        .map(|i| json!({"@id": format!("ex:n{i:03}")}))
        .collect();
    graph.push(json!({"@id": "ex:hub", "ex:knows": neighbours}));
    let receipt = fluree
        .insert(ledger, &json!({"@context": ctx(), "@graph": graph}))
        .await
        .expect("insert");
    fluree
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .expect("reindex");

    let label_check = |class: &str| {
        json!({
            "@context": ctx(),
            "select": ["?x"],
            "where": [{"@id": "ex:hub", "ex:knows": "?x"}, {"@id": "?x", "@type": class}]
        })
    };
    let people = label_check("Person");
    let query = QueryInput::JsonLd(&people);
    let ids = |keep: &dyn Fn(usize) -> bool| -> Vec<serde_json::Value> {
        normalize_rows(&json!((0..KNOWN)
            .filter(|&i| keep(i))
            .map(|i| vec![format!("ex:n{i:03}")])
            .collect::<Vec<_>>()))
    };

    let (spans, guard) = span_capture::init_test_tracing();
    let view = fluree.db(ledger_id).await.expect("indexed view");
    // Sibling tests can pin the lane's callsite to "never" while the
    // subscriber installs: run once, then recompute.
    run_input(&fluree, &view, &query).await;
    tracing::callsite::rebuild_interest_cache();

    let store = view.binary_store().expect("indexed store").clone();
    let probes_before = spans.find_events(PROBE).len();
    let lookups_before = store.subject_reverse_leaf_lookups();
    let result = fluree.query(&view, query).await.expect("query");
    let lookups = store.subject_reverse_leaf_lookups() - lookups_before;
    let probed: Vec<usize> = spans.find_events(PROBE)[probes_before..]
        .iter()
        .map(|e| e.fields["subjects"].parse().expect("count"))
        .collect();
    assert_eq!(
        probed,
        [KNOWN],
        "the label check probes the hub's neighbours"
    );
    assert!(
        lookups < 16,
        "{lookups} subject dictionary lookups for three classes over {KNOWN} neighbours"
    );
    let rows = normalize_rows(&result.to_jsonld(&view.snapshot).expect("to_jsonld"));
    assert_eq!(rows, ids(&|i| i % 2 == 0), "indexed");
    drop(guard);

    // n000 stops being a Person, n001 becomes one, and n003 takes a class no
    // index has seen.
    fluree
        .update(
            receipt.ledger,
            &json!({
                "@context": ctx(),
                "delete": {"@id": "ex:n000", "@type": "Person"},
                "insert": [
                    {"@id": "ex:n001", "@type": "Person"},
                    {"@id": "ex:n003", "@type": "Cyborg"}
                ]
            }),
        )
        .await
        .expect("retype");
    let expected = ids(&|i| i == 1 || (i % 2 == 0 && i != 0));
    let view = fluree.db(ledger_id).await.expect("novelty view");
    assert_eq!(run_input(&fluree, &view, &query).await, expected, "novelty");
    let cyborgs = label_check("Cyborg");
    assert_eq!(
        run_input(&fluree, &view, &QueryInput::JsonLd(&cyborgs)).await,
        ids(&|i| i == 3),
        "novelty-only class"
    );

    fluree
        .reindex(ledger_id, ReindexOptions::default())
        .await
        .expect("reindex ground truth");
    let view = fluree.db(ledger_id).await.expect("reindexed view");
    assert_eq!(
        run_input(&fluree, &view, &query).await,
        expected,
        "reindexed"
    );
}

/// Four subjects probed over leaves of two small leaflets: the nested-loop
/// join, the OPTIONAL probe and the property join's SPOT walk each open only
/// the leaves that can hold a probed subject, where they opened every leaf
/// between the lowest and highest one. The partition's first subject sits in
/// a leaf that starts inside another predicate, where the PSOT bound is
/// open-ended. A time-travel read, which opens them all, still restores a
/// changed value and a subject whose only value was retracted.
#[tokio::test]
async fn subject_probes_open_only_leaves_holding_probed_subjects() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger_id = "it/join-batched-leaf-skip:main";
    let ledger = genesis_ledger_for_fluree(&fluree, ledger_id).await;
    let probed = [0, 5, 60, 115];
    let graph: Vec<serde_json::Value> = (0..120)
        .map(|i| {
            let mut s = json!({
                "@id": format!("ex:s{i:03}"),
                "ex:val": i, "ex:tag": format!("t{i}"), "ex:num": i * 2
            });
            if probed.contains(&i) {
                s["ex:group"] = json!("g");
            }
            s
        })
        .collect();
    let receipt = fluree
        .insert(ledger, &json!({"@context": ctx(), "@graph": graph}))
        .await
        .expect("base insert");
    // Refs minted with the hub would take adjacent subject ids.
    let hub = json!({"@context": ctx(), "@id": "ex:hub", "ex:ref": [
        {"@id": "ex:s000"}, {"@id": "ex:s005"}, {"@id": "ex:s060"},
        {"@id": "ex:s115"}
    ]});
    let receipt = fluree.insert(receipt.ledger, &hub).await.expect("hub");
    let base_t = receipt.ledger.t();
    fluree
        .update(
            receipt.ledger,
            &json!({
                "@context": ctx(),
                "delete": [
                    {"@id": "ex:s060", "ex:val": 60},
                    {"@id": "ex:s115", "ex:val": 115}
                ],
                "insert": {"@id": "ex:s060", "ex:val": 600}
            }),
        )
        .await
        .expect("change s060, retract s115");
    fluree
        .reindex(
            ledger_id,
            ReindexOptions::default().with_indexer_config(
                IndexerConfig::default()
                    .with_leaflet_rows(4)
                    .with_leaf_rows(8),
            ),
        )
        .await
        .expect("reindex");

    // (lane, its event, query with ?v second, most leaves it may open). A
    // subject's SPOT rows can straddle two leaves.
    let lanes = [
        (
            "nested loop",
            "join batched binary scan complete",
            r"PREFIX ex: <http://example.org/ns/>
            SELECT ?s ?v WHERE { ex:hub ex:ref ?s . ?s ex:val ?v }",
            4,
        ),
        (
            "optional",
            "batched subject probe complete",
            r"PREFIX ex: <http://example.org/ns/>
            SELECT ?s ?v WHERE { ex:hub ex:ref ?s . OPTIONAL { ?s ex:val ?v } }",
            4,
        ),
        (
            "spot star",
            "spot star walk",
            r#"PREFIX ex: <http://example.org/ns/>
            SELECT ?s ?v ?t ?n
            WHERE { ?s ex:group "g" . ?s ex:val ?v . ?s ex:tag ?t . ?s ex:num ?n }"#,
            8,
        ),
    ];
    // The OPTIONAL lane keeps s115 with ?v unbound; only bound values count.
    let vals = |rows: &[serde_json::Value]| -> Vec<i64> {
        let mut v: Vec<i64> = rows.iter().filter_map(|r| r[1].as_i64()).collect();
        v.sort_unstable();
        v
    };

    let view = fluree.db(ledger_id).await.expect("indexed view");
    let (spans, guard) = span_capture::init_test_tracing();
    // Sibling tests share these callsites and can pin their interest to
    // "never" while the subscriber installs: run once, then recompute.
    for (_, _, query, _) in &lanes {
        run_query(&fluree, &view, query).await;
    }
    tracing::callsite::rebuild_interest_cache();
    for (lane, event, query, max_leaves) in &lanes {
        let before = spans.find_events(event).len();
        let rows = run_query(&fluree, &view, query).await;
        assert_eq!(vals(&rows), [0, 5, 600], "{lane}: {rows:?}");
        let opened: Vec<u64> = spans.find_events(event)[before..]
            .iter()
            .map(|e| e.fields["leaves_opened"].parse().expect("count"))
            .collect();
        assert!(
            !opened.is_empty() && opened.iter().all(|n| n <= max_leaves),
            "{lane}: leaves opened per probe {opened:?}, at most {max_leaves}"
        );
    }
    drop(guard);

    let view = fluree.db_at_t(ledger_id, base_t).await.expect("base view");
    for (lane, _, query, _) in &lanes {
        let rows = run_query(&fluree, &view, query).await;
        assert_eq!(
            vals(&rows),
            [0, 5, 60, 115],
            "{lane} at the base t: {rows:?}"
        );
    }
}
