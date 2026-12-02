//! A dataset that spans ledgers plans each scope from the statistics of the
//! graphs it reads.
//!
//! Two ledgers over the same subjects: `cases` holds the outer predicates,
//! `labels` a class per subject. With the dataset planned from `cases`'
//! statistics alone, `ex:labelClass` read as absent, so a `GRAPH ?g` block
//! over it was ranked empty, placed first and scanned every label however
//! selective the rest of the query was. The answers were right either way;
//! these tests pin the plan through the executed operator tree
//! (`EXPLAIN ANALYZE`'s profile), and the answers beside it, on both query
//! surfaces.

use crate::support::{assert_index_defaults, genesis_ledger, MemoryFluree};
use fluree_db_api::{FlureeBuilder, FormatterConfig};
use fluree_db_query::analyze::QueryProfile;
use serde_json::{json, Value as JsonValue};
use std::collections::BTreeSet;

const CASES: &str = "scope-cases:main";
const LABELS: &str = "scope-labels:main";
const EX: &str = "http://example.org/ns/";
/// Subjects in each ledger.
const N: usize = 200;
/// Subjects with `ex:kind 7`: every twentieth.
const KIND_7: [usize; 10] = [7, 27, 47, 67, 87, 107, 127, 147, 167, 187];

/// `cases`: `ex:kind` (twenty values), `ex:status` and an `ex:link` to one of
/// forty objects. `labels`: an `ex:labelClass` per subject. Both indexed, so
/// each plans from its index statistics.
async fn seed(fluree: &MemoryFluree) {
    let mut cases = Vec::with_capacity(N);
    let mut labels = Vec::with_capacity(N);
    for i in 0..N {
        cases.push(json!({
            "@id": format!("ex:c{i}"),
            "ex:kind": i % 20,
            "ex:status": format!("S{}", i % 3),
            "ex:link": {"@id": format!("ex:o{}", i % 40)}
        }));
        labels.push(json!({
            "@id": format!("ex:c{i}"),
            "ex:labelClass": format!("L{}", i % 5)
        }));
    }
    let ctx = json!({"ex": EX});
    for (id, graph) in [(CASES, cases), (LABELS, labels)] {
        let ledger = genesis_ledger(fluree, id).await;
        fluree
            .insert(ledger, &json!({"@context": ctx, "@graph": graph}))
            .await
            .unwrap_or_else(|e| panic!("seed {id}: {e}"));
        crate::support::build_and_publish_index(fluree, id).await;
    }
}

/// The class `labels` gives subject `i`.
fn class_of(i: usize) -> String {
    format!("L{}", i % 5)
}

/// A query surface's answer as a set of `(subject, value)` pairs, and the
/// operator tree that produced it.
async fn run(fluree: &MemoryFluree, query: &Query<'_>) -> (BTreeSet<(String, String)>, JsonValue) {
    let profile = QueryProfile::new();
    let builder = fluree.query_from();
    let result = match query {
        Query::Sparql(q) => {
            profile
                .scope(
                    builder
                        .sparql(q)
                        .format(FormatterConfig::sparql_json())
                        .execute_formatted(),
                )
                .await
        }
        Query::JsonLd(q) => {
            profile
                .scope(
                    builder
                        .jsonld(q)
                        .format(FormatterConfig::sparql_json())
                        .execute_formatted(),
                )
                .await
        }
    }
    .unwrap_or_else(|e| panic!("{query:?}: {e}"));
    let rows = result["results"]["bindings"]
        .as_array()
        .expect("bindings")
        .iter()
        .map(|b| {
            let value = |var: &str| {
                b[var]["value"]
                    .as_str()
                    .unwrap_or_else(|| panic!("{var} unbound in {b}"))
                    .trim_start_matches(EX)
                    .to_string()
            };
            (value("c"), value("x"))
        })
        .collect();
    (rows, profile.report())
}

#[derive(Debug)]
enum Query<'a> {
    Sparql(&'a str),
    JsonLd(&'a JsonValue),
}

/// The `GRAPH` block's operator in a profile (`GRAPH ?g` plans a quad block,
/// `GRAPH <iri>` a block a SQL source could take, each falling back to the
/// graph operator), and the operator it reads its parent rows from.
fn graph_block(report: &JsonValue) -> (&JsonValue, &str) {
    fn find(node: &JsonValue) -> Option<&JsonValue> {
        if node["op"].as_str().is_some_and(|op| {
            ["QuadBlockOperator", "SqlBlockOperator", "GraphOperator"].contains(&op)
        }) {
            return Some(node);
        }
        node["children"].as_array()?.iter().find_map(find)
    }
    let block = report["roots"]
        .as_array()
        .and_then(|roots| roots.iter().find_map(find))
        .unwrap_or_else(|| panic!("no GRAPH block in {report:#}"));
    let parent = block["children"]
        .as_array()
        .and_then(|kids| kids.iter().find(|k| k["edge"] == "child"))
        .and_then(|k| k["op"].as_str())
        .unwrap_or_else(|| panic!("no input to the GRAPH block in {block:#}"));
    (block, parent)
}

/// Whether the `GRAPH` block runs first, reading only the unit seed.
fn block_runs_first(report: &JsonValue) -> bool {
    graph_block(report).1 == "EmptyOperator"
}

fn sparql_graph_query(graph: &str, outer: &str) -> String {
    format!(
        "PREFIX ex: <{EX}>
         SELECT ?c ?x FROM <{CASES}> FROM NAMED <{LABELS}>
         WHERE {{ {outer} GRAPH {graph} {{ ?c ex:labelClass ?x }} }}"
    )
}

/// The JSON-LD twin of [`sparql_graph_query`]; `graph` as SPARQL spells it.
fn jsonld_graph_query(graph: &str, outer: JsonValue) -> JsonValue {
    let graph = graph.trim_start_matches('<').trim_end_matches('>');
    json!({
        "@context": {"ex": EX},
        "from": CASES,
        "fromNamed": [LABELS],
        "select": ["?c", "?x"],
        "where": [outer, ["graph", graph, {"@id": "?c", "ex:labelClass": "?x"}]]
    })
}

/// A selective outer pattern seeds the `GRAPH` block over the other ledger,
/// for `GRAPH ?g` and `GRAPH <labels>` alike, on both surfaces: the block
/// runs once per seeded subject, not once over every label.
#[tokio::test]
async fn selective_outer_pattern_seeds_a_graph_block_over_another_ledger() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    seed(&fluree).await;
    let expected: BTreeSet<(String, String)> = KIND_7
        .iter()
        .map(|&i| (format!("c{i}"), class_of(i)))
        .collect();

    for graph in ["?g", &format!("<{LABELS}>")] {
        let sparql = sparql_graph_query(graph, "?c ex:kind 7 .");
        let jsonld = jsonld_graph_query(graph, json!({"@id": "?c", "ex:kind": 7}));
        for query in [Query::Sparql(&sparql), Query::JsonLd(&jsonld)] {
            let (rows, report) = run(&fluree, &query).await;
            assert_eq!(rows, expected, "{query:?}");
            assert!(
                !block_runs_first(&report),
                "{query:?}: the ten-subject pattern must seed the {N}-row block: {report:#}"
            );
        }
    }
}

/// With nothing to filter on, the block and the scan beside it are estimated
/// alike. The block then seeds: placed second it would be planned and opened
/// once per parent row.
#[tokio::test]
async fn unfiltered_graph_block_over_another_ledger_seeds() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    seed(&fluree).await;
    let expected: BTreeSet<(String, String)> =
        (0..N).map(|i| (format!("c{i}"), class_of(i))).collect();

    for graph in ["?g", &format!("<{LABELS}>")] {
        let sparql = sparql_graph_query(graph, "?c ex:status ?v .");
        let jsonld = jsonld_graph_query(graph, json!({"@id": "?c", "ex:status": "?v"}));
        for query in [Query::Sparql(&sparql), Query::JsonLd(&jsonld)] {
            let (rows, report) = run(&fluree, &query).await;
            assert_eq!(rows, expected, "{query:?}");
            assert!(
                block_runs_first(&report),
                "{query:?}: the block must seed a near-tie: {report:#}"
            );
        }
    }
}
