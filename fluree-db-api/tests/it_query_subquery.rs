//! Subquery integration tests
//!
//! All inserts and queries are explicit with `@context`.

use crate::support;
use crate::support::{
    context_ex_schema, genesis_ledger, normalize_rows, MemoryFluree, MemoryLedger,
};
use fluree_db_api::FlureeBuilder;
use serde_json::json;

async fn seed_people(fluree: &MemoryFluree, ledger_id: &str) -> MemoryLedger {
    let ledger0 = genesis_ledger(fluree, ledger_id).await;
    let ctx = context_ex_schema();

    // Matches the dataset used across other query tests (people-strings)
    let insert = json!({
        "@context": ctx,
        "@graph": [
            {"@id":"ex:brian","@type":"ex:User","schema:name":"Brian","schema:email":"brian@example.org","schema:age":50,"ex:favNums":7},
            {"@id":"ex:alice","@type":"ex:User","schema:name":"Alice","schema:email":"alice@example.org","schema:age":50,"ex:favNums":[42,76,9]},
            {"@id":"ex:cam","@type":"ex:User","schema:name":"Cam","schema:email":"cam@example.org","schema:age":34,"ex:favNums":[5,10]},
            {"@id":"ex:liam","@type":"ex:User","schema:name":"Liam","schema:email":"liam@example.org","schema:age":13,"ex:favNums":[42,11]}
        ]
    });

    fluree.insert(ledger0, &insert).await.unwrap().ledger
}

#[tokio::test]
async fn subquery_basic_correlated_join() {
    // Scenario: subquery-basics / "binding an IRI in the select"
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_people(&fluree, "subquery:people").await;

    let ctx = json!({
        "schema": "http://schema.org/",
        "ex": "http://example.org/ns/"
    });

    let q = json!({
        "@context": ctx,
        "select": ["?name","?age"],
        "where": [
            {"@id":"?s","schema:name":"?name"},
            ["query", {
                "@context": ctx,
                "select": ["?s","?age"],
                "where": {"@id":"?s","schema:age":"?age"}
            }]
        ],
        "orderBy": "?name"
    });

    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    assert_eq!(
        rows,
        json!([["Alice", 50], ["Brian", 50], ["Cam", 34], ["Liam", 13]])
    );
}

#[tokio::test]
async fn subquery_unrelated_vars_cartesian_expand() {
    // Scenario: subquery-basics / "with unrelated vars in subquery expand to all parent vals"
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_people(&fluree, "subquery:people").await;

    let ctx = json!({
        "schema": "http://schema.org/",
        "ex": "http://example.org/ns/"
    });

    let q = json!({
        "@context": ctx,
        "select": ["?age","?favNums"],
        "where": [
            {"schema:age":"?age"},
            ["query", {
                "@context": ctx,
                "select": ["?favNums"],
                "where": {"ex:favNums":"?favNums"}
            }]
        ],
        "orderBy": ["?age","?favNums"]
    });

    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    // Order-insensitive: result ordering may vary.
    assert_eq!(
        normalize_rows(&rows),
        normalize_rows(&json!([
            [13, 5],
            [13, 7],
            [13, 9],
            [13, 10],
            [13, 11],
            [13, 42],
            [13, 42],
            [13, 76],
            [34, 5],
            [34, 7],
            [34, 9],
            [34, 10],
            [34, 11],
            [34, 42],
            [34, 42],
            [34, 76],
            [50, 5],
            [50, 5],
            [50, 7],
            [50, 7],
            [50, 9],
            [50, 9],
            [50, 10],
            [50, 10],
            [50, 11],
            [50, 11],
            [50, 42],
            [50, 42],
            [50, 42],
            [50, 42],
            [50, 76],
            [50, 76]
        ]))
    );
}

#[tokio::test]
async fn subquery_limit_applies_inside_subquery() {
    // Scenario: subquery-basics / "shorten results with subquery limit"
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_people(&fluree, "subquery:people").await;

    let ctx = json!({
        "schema": "http://schema.org/",
        "ex": "http://example.org/ns/"
    });

    let q = json!({
        "@context": ctx,
        "select": ["?age","?favNums"],
        "where": [
            {"schema:age":"?age"},
            ["query", {
                "@context": ctx,
                "select": ["?favNums"],
                "where": {"ex:favNums":"?favNums"},
                // Make the LIMIT deterministic (depends on deterministic index order;
                // in Rust we make the intended behavior explicit).
                "orderBy": "?favNums",
                "limit": 2
            }]
        ],
        "orderBy": ["?age","?favNums"]
    });

    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    assert_eq!(
        normalize_rows(&rows),
        normalize_rows(&json!([
            [13, 5],
            [13, 7],
            [34, 5],
            [34, 7],
            [50, 5],
            [50, 5],
            [50, 7],
            [50, 7]
        ]))
    );
}

#[tokio::test]
async fn subquery_distinct_applies_to_subquery_select() {
    // Scenario: subquery-basics / "obeys selectDistinct in subquery"
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_people(&fluree, "subquery:people").await;

    let ctx = json!({
        "schema": "http://schema.org/",
        "ex": "http://example.org/ns/"
    });

    let q = json!({
        "@context": ctx,
        "select": ["?age","?favNums"],
        "where": [
            {"ex:favNums":"?favNums"},
            ["query", {
                "@context": ctx,
                "select": ["?age"],
                "distinct": true,
                "where": {"schema:age":"?age"}
            }]
        ],
        "orderBy": ["?age","?favNums"]
    });

    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    assert_eq!(
        normalize_rows(&rows),
        normalize_rows(&json!([
            [13, 5],
            [13, 7],
            [13, 9],
            [13, 10],
            [13, 11],
            [13, 42],
            [13, 42],
            [13, 76],
            [34, 5],
            [34, 7],
            [34, 9],
            [34, 10],
            [34, 11],
            [34, 42],
            [34, 42],
            [34, 76],
            [50, 5],
            [50, 7],
            [50, 9],
            [50, 10],
            [50, 11],
            [50, 42],
            [50, 42],
            [50, 76]
        ]))
    );
}

#[tokio::test]
async fn multiple_subqueries_parallel() {
    // Scenario: multiple-subqueries / "in parallel gets all values"
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_people(&fluree, "subquery:people").await;

    let ctx = json!({
        "schema": "http://schema.org/",
        "ex": "http://example.org/ns/"
    });

    let q = json!({
        "@context": ctx,
        "select": ["?age","?favNums"],
        "where": [
            ["query", {"@context": ctx, "select": ["?age"], "where": {"schema:age":"?age"}}],
            ["query", {"@context": ctx, "select": ["?favNums"], "where": {"ex:favNums":"?favNums"}}]
        ],
        "orderBy": ["?age","?favNums"]
    });

    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    assert_eq!(
        normalize_rows(&rows),
        normalize_rows(&json!([
            [13, 5],
            [13, 7],
            [13, 9],
            [13, 10],
            [13, 11],
            [13, 42],
            [13, 42],
            [13, 76],
            [34, 5],
            [34, 7],
            [34, 9],
            [34, 10],
            [34, 11],
            [34, 42],
            [34, 42],
            [34, 76],
            [50, 5],
            [50, 5],
            [50, 7],
            [50, 7],
            [50, 9],
            [50, 9],
            [50, 10],
            [50, 10],
            [50, 11],
            [50, 11],
            [50, 42],
            [50, 42],
            [50, 42],
            [50, 42],
            [50, 76],
            [50, 76]
        ]))
    );
}

#[tokio::test]
async fn nested_subqueries_distinct() {
    // Scenario: multiple-subqueries / "with nested subqueries"
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_people(&fluree, "subquery:people").await;

    let ctx = json!({
        "schema": "http://schema.org/",
        "ex": "http://example.org/ns/"
    });

    let q = json!({
        "@context": ctx,
        "select": ["?name","?email","?age"],
        "where": [
            {"schema:name":"?name"},
            ["query", {
                "@context": ctx,
                "select": ["?age","?email"],
                "distinct": true,
                "where": [
                    {"schema:age":"?age"},
                    ["query", {"@context": ctx, "select": ["?email"], "where": {"schema:email":"?email"}}]
                ]
            }]
        ],
        "orderBy": ["?name","?email","?age"]
    });

    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    // This is a large cartesian product; just assert cardinality and a few sentinel rows.
    assert_eq!(rows.as_array().unwrap().len(), 48);
    let set = normalize_rows(&rows);
    assert!(set.contains(&json!(["Alice", "alice@example.org", 13])));
    assert!(set.contains(&json!(["Liam", "liam@example.org", 50])));
}

#[tokio::test]
async fn subquery_inside_union() {
    // Scenario: subquery-unions
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_people(&fluree, "subquery:people").await;
    let ctx = context_ex_schema();

    let q = json!({
        "@context": ctx,
        "select": ["?person","?avgFavNum"],
        "where": [
            ["union",
                [
                    ["query", {
                        "@context": ctx,
                        "select": ["?person","(as (avg ?favN) ?avgFavNum)"],
                        "where": {"@id":"ex:alice","ex:favNums":"?favN"},
                        "groupBy": ["?person"],
                        "values": ["?person", ["Alice"]]
                    }]
                ],
                [
                    ["query", {
                        "@context": ctx,
                        "select": ["?person","(as (avg ?favN) ?avgFavNum)"],
                        "where": {"@id":"ex:cam","ex:favNums":"?favN"},
                        "groupBy": ["?person"],
                        "values": ["?person", ["Cam"]]
                    }]
                ]
            ]
        ]
    });

    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    // Per W3C, AVG of integers yields xsd:decimal (JSON-LD serializes as string).
    let normalized = normalize_rows(&rows);
    let avg_alice: f64 = normalized[0][1].as_str().unwrap().parse().unwrap();
    let avg_cam: f64 = normalized[1][1].as_str().unwrap().parse().unwrap();
    assert_eq!(normalized[0][0].as_str().unwrap(), "Alice");
    assert!((avg_alice - 42.333_333_333_333_336_f64).abs() < 1e-12);
    assert_eq!(normalized[1][0].as_str().unwrap(), "Cam");
    assert!((avg_cam - 7.5_f64).abs() < 1e-12);
}

#[tokio::test]
async fn subquery_union_branch_query_alone_has_results() {
    // Sanity check: the branch query used in subquery_inside_union should produce a row on its own.
    // If this fails, the issue is aggregates/groupBy/values in the query engine (not UNION).
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_people(&fluree, "subquery:people").await;
    let ctx = context_ex_schema();

    let q_alice = json!({
        "@context": ctx,
        "select": ["?person","(as (avg ?favN) ?avgFavNum)"],
        "values": ["?person", ["Alice"]],
        "where": {"@id":"ex:alice","ex:favNums":"?favN"},
        "groupBy": ["?person"]
    });

    let rows = support::query_jsonld(&fluree, &ledger, &q_alice)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    // AVG of integers yields xsd:decimal (JSON-LD: string).
    let row = &rows.as_array().unwrap()[0].as_array().unwrap();
    assert_eq!(row[0].as_str().unwrap(), "Alice");
    let avg: f64 = row[1].as_str().unwrap().parse().unwrap();
    assert!((avg - 42.333_333_333_333_336_f64).abs() < 1e-12);
}

#[tokio::test]
async fn subquery_with_values_filters_results() {
    // Scenario: subquery-values
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_people(&fluree, "subquery:people").await;
    let ctx = context_ex_schema();

    let q = json!({
        "@context": ctx,
        "select": "?person",
        "where": [
            ["query", {
                "@context": ctx,
                "values": ["?name", ["Alice","Liam"]],
                "where": [
                    {"@id":"?person","schema:name":"?name"},
                    {"@id":"?person","ex:favNums":"?num"}
                ],
                "select": ["?person"],
                "distinct": true
            }]
        ]
    });

    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    assert_eq!(
        normalize_rows(&rows),
        normalize_rows(&json!(["ex:alice", "ex:liam"]))
    );
}

#[tokio::test]
async fn subquery_having_groups_jsonld() {
    // HAVING inside a JSON-LD subquery: counts favNums per name, keeps groups
    // with more than one. Exercises the unified grouping/HAVING path.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_people(&fluree, "subquery:people").await;
    let ctx = context_ex_schema();

    let q = json!({
        "@context": ctx,
        "select": ["?name", "?count"],
        "where": [
            ["query", {
                "@context": ctx,
                "select": ["?name", "(as (count ?favNums) ?count)"],
                "where": [
                    {"@id":"?s","schema:name":"?name"},
                    {"@id":"?s","ex:favNums":"?favNums"}
                ],
                "groupBy": ["?name"],
                "having": [">", ["count", "?favNums"], 1]
            }]
        ]
    });

    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    // Counts: Brian 1, Alice 3, Cam 2, Liam 2 → HAVING(count > 1) drops Brian.
    assert_eq!(
        normalize_rows(&rows),
        normalize_rows(&json!([["Alice", 3], ["Cam", 2], ["Liam", 2]]))
    );
}

#[tokio::test]
async fn subquery_post_aggregation_bind_jsonld() {
    // Post-aggregation SELECT bind inside a JSON-LD subquery — previously
    // REJECTED ("post-aggregation BINDs are not supported inside subqueries").
    // `(as (+ ?count 100) ?bumped)` references the aggregate alias `?count`, so
    // it now rides in the grouping's aggregation stage like a top-level query.
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_people(&fluree, "subquery:people").await;
    let ctx = context_ex_schema();

    let q = json!({
        "@context": ctx,
        "select": ["?name", "?bumped"],
        "where": [
            ["query", {
                "@context": ctx,
                "select": [
                    "?name",
                    "(as (count ?favNums) ?count)",
                    "(as (+ ?count 100) ?bumped)"
                ],
                "where": [
                    {"@id":"?s","schema:name":"?name"},
                    {"@id":"?s","ex:favNums":"?favNums"}
                ],
                "groupBy": ["?name"]
            }]
        ]
    });

    let rows = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();
    // Counts: Brian 1, Alice 3, Cam 2, Liam 2 → bumped = count + 100.
    assert_eq!(
        normalize_rows(&rows),
        normalize_rows(&json!([
            ["Brian", 101],
            ["Alice", 103],
            ["Cam", 102],
            ["Liam", 102]
        ]))
    );
}

/// Ten subjects, each with an `ex:home` naming one of two named graphs:
/// `ex:g1` holds thirty `ex:v` facts and `ex:g2` twenty, so the ten-row
/// `ex:home` scan plans ahead of a sub-select over the graphs.
async fn seed_homes(fluree: &MemoryFluree, ledger_id: &str) -> MemoryLedger {
    let homes: String = (0..10)
        .map(|i| format!("ex:s{i} ex:home ex:g{} .\n", i % 2 + 1))
        .collect();
    let facts = |graph: u8, n: usize| -> String {
        (0..n)
            .map(|i| format!("ex:t{graph}_{i} ex:v {i} . "))
            .collect()
    };
    let trig = format!(
        r"
        @prefix ex: <http://example.org/> .
        {homes}
        GRAPH ex:g1 {{ {} }}
        GRAPH ex:g2 {{ {} }}
        ",
        facts(1, 30),
        facts(2, 20)
    );
    fluree
        .stage_owned(genesis_ledger(fluree, ledger_id).await)
        .upsert_turtle(&trig)
        .execute()
        .await
        .expect("seed")
        .ledger
}

/// A sub-select grouped by the variable its `GRAPH ?g` binds joins the outer
/// rows a triple bound to the same graph name, on both surfaces.
#[tokio::test]
async fn a_subquery_grouped_by_its_graph_variable_joins_a_triple_bound_graph_name() {
    let fluree = FlureeBuilder::memory().build_memory();
    let ledger = seed_homes(&fluree, "subquery:homes").await;
    let expected: Vec<_> = (0..10)
        .map(|i| json!([format!("ex:s{i}"), if i % 2 == 0 { 30 } else { 20 }]))
        .collect();
    let expected = normalize_rows(&json!(expected));

    let sparql = "PREFIX ex: <http://example.org/> \
        SELECT ?s ?n WHERE { \
          ?s ex:home ?g . \
          { SELECT ?g (COUNT(?t) AS ?n) WHERE { GRAPH ?g { ?t ex:v ?o } } GROUP BY ?g } \
        }";
    let from_sparql = support::query_sparql(&fluree, &ledger, sparql)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();

    let ctx = json!({"ex": "http://example.org/"});
    let q = json!({
        "@context": ctx,
        "select": ["?s", "?n"],
        "where": [
            {"@id": "?s", "ex:home": "?g"},
            ["query", {
                "@context": ctx,
                "select": ["?g", "(as (count ?t) ?n)"],
                "where": [["graph", "?g", {"@id": "?t", "ex:v": "?o"}]],
                "groupBy": ["?g"]
            }]
        ]
    });
    let from_jsonld = support::query_jsonld(&fluree, &ledger, &q)
        .await
        .unwrap()
        .to_jsonld(&ledger.snapshot)
        .unwrap();

    let wrong: Vec<_> = [("SPARQL", from_sparql), ("JSON-LD", from_jsonld)]
        .into_iter()
        .filter(|(_, rows)| normalize_rows(rows) != expected)
        .collect();
    assert!(wrong.is_empty(), "{wrong:?}");
}
