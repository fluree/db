//! A dataset that spans ledgers reads each scope through the index of the
//! ledger the scope reads.
//!
//! Two ledgers over the same subjects: `cases` holds the outer predicates,
//! `labels` a class per subject. A scope that reads `cases` alone (the default
//! graph of `FROM <cases> FROM NAMED <labels>`) takes the lanes a query of
//! `cases` alone takes, however many other ledgers the dataset names. The
//! plans are pinned through the executed operator tree (`EXPLAIN ANALYZE`'s
//! profile) and its fast-path stamps, with the answers beside them, on both
//! query surfaces.

use crate::support::{assert_index_defaults, genesis_ledger, MemoryFluree};
use fluree_db_api::{FlureeBuilder, FormatterConfig};
use fluree_db_query::analyze::QueryProfile;
use serde_json::{json, Value as JsonValue};
use std::collections::BTreeMap;

const CASES: &str = "lanes-cases:main";
const LABELS: &str = "lanes-labels:main";
const EX: &str = "http://example.org/ns/";
/// Subjects in each ledger.
const N: usize = 200;

/// `cases`: `ex:kind` (twenty values), `ex:status` and an `ex:link` to one of
/// forty objects. `labels`: an `ex:labelClass` and `ex:labelRank` per subject.
/// Both indexed.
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
            "ex:labelClass": format!("L{}", i % 5),
            "ex:labelRank": i % 7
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

#[derive(Debug)]
enum Query {
    Sparql(String),
    JsonLd(JsonValue),
}

/// A query's answer as a multiset of rows (each variable's value, by name),
/// and the operator tree that produced it.
async fn run(fluree: &MemoryFluree, query: &Query) -> (BTreeMap<String, usize>, JsonValue) {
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
    let mut rows = BTreeMap::new();
    for b in result["results"]["bindings"].as_array().expect("bindings") {
        let row: BTreeMap<&String, &str> = b
            .as_object()
            .expect("a row")
            .iter()
            .map(|(k, v)| (k, v["value"].as_str().unwrap_or_default()))
            .collect();
        *rows.entry(row_key(row)).or_default() += 1;
    }
    (rows, profile.report())
}

/// One row of an answer, as `var=value` pairs in variable order.
fn row_key<K: AsRef<str>, V: AsRef<str>>(row: impl IntoIterator<Item = (K, V)>) -> String {
    let row: BTreeMap<String, String> = row
        .into_iter()
        .map(|(k, v)| (k.as_ref().to_string(), v.as_ref().to_string()))
        .collect();
    row.iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join(";")
}

/// The plan a profile ran: each operator with its fast-path stamps, nested
/// as executed. Timings, row counts and estimates are left out.
fn plan_shape(report: &JsonValue) -> JsonValue {
    fn node(n: &JsonValue) -> JsonValue {
        let mut stamps: Vec<String> = n["fast-paths"]
            .as_array()
            .map(|fps| {
                fps.iter()
                    .map(|fp| format!("{}={}", fp["site"], fp["outcome"]))
                    .collect()
            })
            .unwrap_or_default();
        stamps.sort();
        let children: Vec<JsonValue> = n["children"]
            .as_array()
            .map(|kids| kids.iter().map(node).collect())
            .unwrap_or_default();
        json!({"op": n["op"], "edge": n["edge"], "fast-paths": stamps, "children": children})
    }
    let roots: Vec<JsonValue> = report["roots"]
        .as_array()
        .map(|roots| roots.iter().map(node).collect())
        .unwrap_or_default();
    json!({"prepare": report["prepare-fast-paths"], "roots": roots})
}

/// Whether any operator of the plan took a fast path.
fn took_a_lane(shape: &JsonValue) -> bool {
    shape.to_string().contains("=\\\"proceed\\\"")
}

fn sparql(from: &str, select: &str, body: &str, tail: &str) -> Query {
    Query::Sparql(format!(
        "PREFIX ex: <{EX}>
         SELECT {select} {from}
         WHERE {{ {body} }} {tail}"
    ))
}

fn jsonld(dataset: &JsonValue, query: JsonValue) -> Query {
    let mut q = query;
    q["@context"] = json!({"ex": EX});
    for (k, v) in dataset.as_object().expect("dataset keys") {
        q[k] = v.clone();
    }
    Query::JsonLd(q)
}

/// The shapes the default-graph tests run, each over a dataset given as its
/// SPARQL clauses and its JSON-LD keys.
fn default_graph_shapes(from: &str, dataset: &JsonValue) -> Vec<(&'static str, Query)> {
    vec![
        (
            "a selective star",
            sparql(from, "?c ?v", "?c ex:kind 7 ; ex:status ?v", ""),
        ),
        (
            "a selective star, JSON-LD",
            jsonld(
                dataset,
                json!({"select": ["?c", "?v"],
                       "where": {"@id": "?c", "ex:kind": 7, "ex:status": "?v"}}),
            ),
        ),
        (
            "a grouped count over a star",
            sparql(
                from,
                "?v (COUNT(?c) AS ?n)",
                "?c ex:kind 7 ; ex:status ?v",
                "GROUP BY ?v",
            ),
        ),
        (
            "a grouped count over a star, JSON-LD",
            jsonld(
                dataset,
                json!({"select": ["?v", "(as (count ?c) ?n)"],
                       "where": {"@id": "?c", "ex:kind": 7, "ex:status": "?v"},
                       "groupBy": ["?v"]}),
            ),
        ),
        (
            "a join through a link",
            sparql(
                from,
                "?c ?d",
                "?c ex:kind 3 ; ex:link ?o . ?d ex:link ?o ; ex:status \"S1\"",
                "",
            ),
        ),
        (
            "an unfiltered count",
            sparql(from, "(COUNT(*) AS ?n)", "?c ex:status ?v", ""),
        ),
    ]
}

/// The default graph of a dataset that spans ledgers, when it is the primary
/// ledger's alone, runs the plan the primary alone runs: the same operators,
/// taking the same fast paths, with the same answers. An unused `FROM NAMED`
/// of another ledger used to cost every lane, so every scan ran through the
/// range fallback and every join per row.
#[tokio::test]
async fn the_default_graph_reads_its_ledger_index_beside_another_ledger() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    seed(&fluree).await;

    let alone = default_graph_shapes(&format!("FROM <{CASES}>"), &json!({"from": CASES}));
    let spanning = default_graph_shapes(
        &format!("FROM <{CASES}> FROM NAMED <{LABELS}>"),
        &json!({"from": CASES, "fromNamed": [LABELS]}),
    );
    // The stamps compared include lanes the process-wide fast-path kill
    // switch controls, which other tests in this binary turn on.
    let _switch = crate::support::FAST_PATH_SWITCH.read().await;
    let mut lanes = 0;
    for ((what, alone), (_, spanning)) in alone.iter().zip(&spanning) {
        let (alone_rows, alone_report) = run(&fluree, alone).await;
        let (rows, report) = run(&fluree, spanning).await;
        assert!(!alone_rows.is_empty(), "{what}: no rows");
        assert_eq!(rows, alone_rows, "{what}: {spanning:?}");
        let (alone_plan, plan) = (plan_shape(&alone_report), plan_shape(&report));
        assert_eq!(
            plan, alone_plan,
            "{what}: the spanning dataset's default graph must run the plan \
             its ledger alone runs\n{spanning:?}\nspanning: {report:#}\nalone: {alone_report:#}"
        );
        lanes += usize::from(took_a_lane(&plan));
    }
    assert!(
        lanes >= 3,
        "the shapes must take index lanes, or the comparison is blind ({lanes})"
    );
}
