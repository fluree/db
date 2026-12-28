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
use fluree_db_api::{
    CommitOpts, DataSetDb, FlureeBuilder, FormatterConfig, GovernanceOptions, IndexConfig, TxnOpts,
};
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

/// [`run`] over a dataset of views, which names its own members: the answer,
/// and every fast-path stamp of the operators that produced it.
async fn run_on(
    fluree: &MemoryFluree,
    dataset: &DataSetDb,
    query: &Query,
) -> (BTreeMap<String, usize>, Vec<String>) {
    let profile = QueryProfile::new();
    let result = match query {
        Query::Sparql(q) => profile.scope(fluree.query_dataset(dataset, q)).await,
        Query::JsonLd(q) => profile.scope(fluree.query_dataset(dataset, q)).await,
    }
    .unwrap_or_else(|e| panic!("{query:?}: {e}"));
    let primary = dataset.primary().expect("a default graph");
    let result = result
        .to_sparql_json(&primary.snapshot)
        .unwrap_or_else(|e| panic!("{query:?}: {e}"));
    let report = profile.report();
    let roots: Vec<&JsonValue> = report["roots"].as_array().into_iter().flatten().collect();
    (answer(&result), stamps_under(&roots))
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
    (answer(&result), profile.report())
}

/// A SPARQL JSON result's rows, as a multiset.
fn answer(result: &JsonValue) -> BTreeMap<String, usize> {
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
    rows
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

/// The class and rank `labels` gives subject `i`.
fn label_of(i: usize) -> (String, usize) {
    (format!("L{}", i % 5), i % 7)
}

/// The `GRAPH` block's operator in a profile, and the operators of its inner
/// subplan (the trees it runs at run time: one instance per execution).
fn graph_block(report: &JsonValue) -> (&JsonValue, Vec<&JsonValue>) {
    fn find(node: &JsonValue) -> Option<&JsonValue> {
        // `GRAPH ?g` plans a quad block, `GRAPH <iri>` a block a SQL source
        // could take, each running the graph operator inside.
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
    let inner = block["children"]
        .as_array()
        .map(|kids| kids.iter().filter(|k| k["edge"] == "runtime").collect())
        .unwrap_or_default();
    (block, inner)
}

/// Every fast-path stamp of the trees under `nodes`, as `site=outcome`.
fn stamps_under(nodes: &[&JsonValue]) -> Vec<String> {
    fn walk(n: &JsonValue, out: &mut Vec<String>) {
        for fp in n["fast-paths"].as_array().into_iter().flatten() {
            out.push(format!(
                "{}={}",
                fp["site"].as_str().unwrap_or_default(),
                fp["outcome"].as_str().unwrap_or_default()
            ));
        }
        for k in n["children"].as_array().into_iter().flatten() {
            walk(k, out);
        }
    }
    let mut out = Vec::new();
    for n in nodes {
        walk(n, &mut out);
    }
    out
}

/// The answer the label join over `kind` gives: each subject of that kind
/// with its class.
fn label_join_rows(kind: usize) -> BTreeMap<String, usize> {
    (0..N)
        .filter(|i| i % 20 == kind)
        .map(|i| {
            (
                row_key([("c", format!("{EX}c{i}")), ("x", label_of(i).0)]),
                1,
            )
        })
        .collect()
}

/// The label join, on both surfaces: a selective pattern of `cases` beside a
/// `GRAPH` block over `labels`.
fn label_join(graph: &str) -> [Query; 2] {
    let dataset = json!({"from": CASES, "fromNamed": [LABELS]});
    [
        sparql(
            &format!("FROM <{CASES}> FROM NAMED <{LABELS}>"),
            "?c ?x",
            &format!("?c ex:kind 7 . GRAPH {graph} {{ ?c ex:labelClass ?x }}"),
            "",
        ),
        jsonld(
            &dataset,
            json!({"select": ["?c", "?x"],
                   "where": [{"@id": "?c", "ex:kind": 7},
                             ["graph", graph.trim_start_matches('<').trim_end_matches('>'),
                              {"@id": "?c", "ex:labelClass": "?x"}]]}),
        ),
    ]
}

/// A `GRAPH` block over another ledger reads that ledger through its own
/// index: its join probes the subjects the default graph carries in through
/// `labels`' store, keyed by their IRIs, for `GRAPH <labels>` and `GRAPH ?g`
/// alike, on both surfaces. It used to read `labels` through the range scan,
/// one lookup per carried subject.
#[tokio::test]
async fn a_graph_block_reads_another_ledger_through_its_index() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    seed(&fluree).await;
    let expected = label_join_rows(7);
    for graph in [format!("<{LABELS}>"), "?g".to_string()] {
        for query in label_join(&graph) {
            let (rows, report) = run(&fluree, &query).await;
            assert_eq!(rows, expected, "{query:?}");
            let (_, inner) = graph_block(&report);
            let stamps = stamps_under(&inner);
            assert!(
                stamps.iter().any(|s| s == "nested-loop-batched=proceed"),
                "{query:?}: the block's join must probe through the member's index: \
                 {stamps:?}\n{report:#}"
            );
        }
    }
}

const P: &str = "lanes-p:main";
const Q: &str = "lanes-q:main";

/// Two ledgers that code the predicates' namespace alike and the subjects'
/// apart: `q` codes `http://q.example/` as `p` codes `http://p.example/`, and
/// `http://decoy.example/` as `p` codes `http://q.example/`; both of those
/// hold decoys. Each statement is its own transaction, so the codes are
/// allocated in this order.
async fn seed_colliding_subjects(fluree: &MemoryFluree) {
    let ctx = json!({"ex": EX});
    for (id, txns) in [
        (
            P,
            vec![
                json!({"@id": "ex:s0", "ex:tag": "seed"}),
                json!({"@id": "http://p.example/d1", "ex:tag": "decoy", "ex:rank": 91}),
                json!({"@id": "http://q.example/d1", "ex:tag": "real", "ex:kind": 1}),
                json!({"@id": "http://q.example/d2", "ex:tag": "real2", "ex:kind": 1}),
            ],
        ),
        (
            Q,
            vec![
                json!({"@id": "ex:s0", "ex:tag": "seed"}),
                json!({"@id": "http://q.example/d1", "ex:rank": 11,
                       "ex:near": {"@id": "http://q.example/d2"},
                       "http://q.example/score": 5}),
                json!({"@id": "http://decoy.example/d1", "ex:rank": 91,
                       "ex:near": {"@id": "http://decoy.example/d2"}}),
                json!({"@id": "http://q.example/d2", "ex:rank": 12,
                       "ex:near": {"@id": "http://q.example/d1"},
                       "http://q.example/score": 6}),
                json!({"@id": "http://decoy.example/d2", "ex:rank": 92}),
                // More ranks, references and scores than the outer pattern
                // has rows, so the block runs after it, over the subjects
                // it carries.
                JsonValue::Array(
                    (0..40)
                        .map(|i| {
                            json!({"@id": format!("http://q.example/e{i}"), "ex:rank": i,
                                   "ex:near": {"@id": format!("http://q.example/e{}", i + 1)},
                                   "http://q.example/score": i})
                        })
                        .collect(),
                ),
            ],
        ),
    ] {
        let mut ledger = genesis_ledger(fluree, id).await;
        for txn in txns {
            ledger = fluree
                .insert(
                    ledger,
                    &json!({"@context": ctx, "@graph": match txn {
                        JsonValue::Array(nodes) => nodes,
                        node => vec![node],
                    }}),
                )
                .await
                .unwrap_or_else(|e| panic!("seed {id}: {e}"))
                .ledger;
        }
        crate::support::build_and_publish_index(fluree, id).await;
    }
    let code = |id: &'static str, iri: &'static str| async move {
        fluree
            .db(id)
            .await
            .expect("view")
            .snapshot
            .encode_iri(iri)
            .expect("a code")
            .namespace_code
    };
    assert_eq!(
        code(Q, "http://q.example/d1").await,
        code(P, "http://p.example/d1").await,
        "q codes q.example as p codes p.example"
    );
    assert_eq!(
        code(Q, "http://decoy.example/d1").await,
        code(P, "http://q.example/d1").await,
        "q codes decoy.example as p codes q.example"
    );
}

/// A block over another ledger probes the subjects it is handed by their
/// IRIs in that ledger's index, never by the code the primary gave them
/// (which names a decoy there): through the batched lane, and on both
/// surfaces. The references the lane binds leave the block by their IRIs
/// too, not by `q`'s code (which names `p`'s decoys).
#[tokio::test]
async fn a_graph_block_probes_carried_subjects_by_iri() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    seed_colliding_subjects(&fluree).await;
    let q = |s: &str| format!("http://q.example/{s}");
    let ranks: BTreeMap<String, usize> = [("d1", "11"), ("d2", "12")]
        .iter()
        .map(|(s, r)| (row_key([("s", q(s)), ("r", r.to_string())]), 1))
        .collect();
    let nears: BTreeMap<String, usize> = [("d1", "d2"), ("d2", "d1")]
        .iter()
        .map(|(s, o)| (row_key([("s", q(s)), ("o", q(o))]), 1))
        .collect();
    let hops: BTreeMap<String, usize> = [("d1", "d2", "6"), ("d2", "d1", "5")]
        .iter()
        .map(|(s, o, x)| (row_key([("s", q(s)), ("o", q(o)), ("x", x.to_string())]), 1))
        .collect();
    let dataset = json!({"from": P, "fromNamed": [Q]});
    let from = format!("FROM <{P}> FROM NAMED <{Q}>");
    for (query, expected) in [
        (
            sparql(
                &from,
                "?s ?r",
                &format!("?s ex:kind 1 . GRAPH <{Q}> {{ ?s ex:rank ?r }}"),
                "",
            ),
            &ranks,
        ),
        (
            jsonld(
                &dataset,
                json!({"select": ["?s", "?r"],
                       "where": [{"@id": "?s", "ex:kind": 1},
                                 ["graph", Q, {"@id": "?s", "ex:rank": "?r"}]]}),
            ),
            &ranks,
        ),
        (
            sparql(
                &from,
                "?s ?o",
                &format!("?s ex:kind 1 . GRAPH <{Q}> {{ ?s ex:near ?o }}"),
                "",
            ),
            &nears,
        ),
        (
            // The second hop's predicate is in a namespace the two ledgers
            // code apart, so it reads `q` through the range scan, per row,
            // substituting the reference the first hop's lane bound: by its
            // IRI, which the lane's stamp carries.
            sparql(
                &from,
                "?s ?o ?x",
                &format!(
                    "?s ex:kind 1 . GRAPH <{Q}> {{ ?s ex:near ?o . ?o <http://q.example/score> ?x }}"
                ),
                "",
            ),
            &hops,
        ),
    ] {
        let (rows, report) = run(&fluree, &query).await;
        assert_eq!(&rows, expected, "{query:?}\n{report:#}");
        let (_, inner) = graph_block(&report);
        assert!(
            stamps_under(&inner)
                .iter()
                .any(|s| s == "nested-loop-batched=proceed"),
            "{query:?}: the probe must run through the member's index\n{report:#}"
        );
    }
}

/// How many times the block's inner subplan ran: its root's instances.
///
/// (The colliding-codes twin of these tests, a batched block keeping its
/// parent rows' literals in their own terms, is in
/// `it_cross_ledger_term_encoding`.)
fn inner_runs(report: &JsonValue) -> u64 {
    let (_, inner) = graph_block(report);
    inner
        .iter()
        .map(|n| n["instances"].as_u64().unwrap_or(0))
        .sum()
}

/// A conjunctive `GRAPH` block over another ledger runs once per batch of
/// parent rows, not once per row, for `GRAPH <labels>` and `GRAPH ?g` alike,
/// on both surfaces, with the answers it gave per row.
#[tokio::test]
async fn a_conjunctive_graph_block_runs_once_per_parent_batch() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    seed(&fluree).await;
    let expected = label_join_rows(7);
    for graph in [format!("<{LABELS}>"), "?g".to_string()] {
        for query in label_join(&graph) {
            let (rows, report) = run(&fluree, &query).await;
            assert_eq!(rows, expected, "{query:?}");
            assert_eq!(
                inner_runs(&report),
                1,
                "{query:?}: the ten parent rows arrive in one batch, so the block \
                 runs once\n{report:#}"
            );
        }
    }
    // An enumerated `?g` the block does not bind itself is bound to the
    // graph's name on the batched output, as on the per-row path.
    let named: BTreeMap<String, usize> = (0..N)
        .filter(|i| i % 20 == 7)
        .map(|i| {
            (
                row_key([("c", format!("{EX}c{i}")), ("g", LABELS.to_string())]),
                1,
            )
        })
        .collect();
    let query = sparql(
        &format!("FROM <{CASES}> FROM NAMED <{LABELS}>"),
        "?c ?g",
        "?c ex:kind 7 . GRAPH ?g { ?c ex:labelClass ?x }",
        "",
    );
    let (rows, report) = run(&fluree, &query).await;
    assert_eq!(rows, named, "{query:?}\n{report:#}");
    assert_eq!(inner_runs(&report), 1, "{query:?}\n{report:#}");
}

/// A batched block still reads the outer variables each parent row binds:
/// a FILTER and a BIND over them answer per row, as the block answered when
/// it ran once per row.
///
/// `GRAPH <labels>` only: whether such a block sees the outer variables
/// depends on where the planner puts it, and it puts the `GRAPH ?g` twin
/// first, where the outer variables are unbound, batched or not (see #2548's
/// caution; that question is open and this change leaves it alone).
#[tokio::test]
async fn a_batched_graph_block_reads_each_rows_outer_variables() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    seed(&fluree).await;
    let from = format!("FROM <{CASES}> FROM NAMED <{LABELS}>");
    // Subjects whose kind (i % 20) is below 7 and equals their rank (i % 7).
    let filtered: BTreeMap<String, usize> = (0..N)
        .filter(|i| i % 20 < 7 && i % 20 == i % 7)
        .map(|i| {
            (
                row_key([("c", format!("{EX}c{i}")), ("r", (i % 7).to_string())]),
                1,
            )
        })
        .collect();
    let bound: BTreeMap<String, usize> = (0..N)
        .filter(|i| i % 20 == 7)
        .map(|i| {
            (
                row_key([
                    ("c", format!("{EX}c{i}")),
                    ("w", format!("S{}", i % 3)),
                    ("x", label_of(i).0),
                ]),
                1,
            )
        })
        .collect();
    {
        let graph = format!("<{LABELS}>");
        let filter = sparql(
            &from,
            "?c ?r",
            &format!(
                "?c ex:kind ?k FILTER(?k < 7) \
                 GRAPH {graph} {{ ?c ex:labelRank ?r FILTER(?r = ?k) }}"
            ),
            "",
        );
        let bind = sparql(
            &from,
            "?c ?w ?x",
            &format!(
                "?c ex:kind 7 ; ex:status ?v . \
                 GRAPH {graph} {{ ?c ex:labelClass ?x BIND(?v AS ?w) }}"
            ),
            "",
        );
        for (query, expected) in [(filter, &filtered), (bind, &bound)] {
            let (rows, report) = run(&fluree, &query).await;
            assert_eq!(&rows, expected, "{query:?}\n{report:#}");
            let (block, _) = graph_block(&report);
            let parent = block["children"]
                .as_array()
                .and_then(|kids| kids.iter().find(|k| k["edge"] == "child"))
                .and_then(|k| k["op"].as_str());
            assert_ne!(
                parent,
                Some("EmptyOperator"),
                "{query:?}: the block runs after the outer pattern\n{report:#}"
            );
            assert_eq!(inner_runs(&report), 1, "{query:?}: {report:#}");
        }
    }
}

/// The connection path that attaches no store to a dataset spanning ledgers
/// (the one search queries take) reads its default graph in
/// namespace-neutral terms: the default graph's member is stamped, so it
/// reads through its own store decoded, as a `GRAPH` body over another
/// ledger does.
#[tokio::test]
async fn a_neutral_default_graph_reads_its_member_decoded() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    seed(&fluree).await;
    let query = json!({
        "@context": {"ex": EX},
        "from": CASES,
        "fromNamed": [LABELS],
        "select": ["?c", "?v"],
        "where": {"@id": "?c", "ex:kind": 7, "ex:status": "?v"}
    });
    let result = fluree
        .query_connection_with_bm25(&query)
        .await
        .expect("a query over a neutral default graph");
    assert_eq!(result.row_count(), N / 20);
}

/// A VALUES joining the subjects a `GRAPH` block over another ledger binds
/// keys them by their `Sid`s: they reach the default graph's scope as its
/// own decoded terms, which the id lane keys through the store's
/// dictionaries, one lookup per row. An `UNDEF` row (it matches every row)
/// and an IRI neither ledger holds are answered as the scan answers them, for
/// `GRAPH <labels>` and `GRAPH ?g`.
///
/// Only SPARQL's VALUES after the WHERE joins the block's output. JSON-LD has
/// no such clause: its top-level `values` seeds the query, and the planner
/// runs a VALUES in the `where` before the block, so the JSON-LD twin checks
/// the answers alone.
#[tokio::test]
async fn a_values_join_keys_a_graph_blocks_subjects_by_sid() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    seed(&fluree).await;
    let listed: Vec<usize> = (0..N).step_by(9).collect();
    // Every subject once (the `UNDEF` row), the listed ones once more.
    let mut expected: BTreeMap<String, usize> = BTreeMap::new();
    for i in (0..N).chain(listed.iter().copied()) {
        let row = row_key([("c", format!("{EX}c{i}")), ("x", label_of(i).0)]);
        *expected.entry(row).or_default() += 1;
    }
    let constants: String = listed.iter().map(|i| format!("ex:c{i} ")).collect();
    let mut objects: Vec<JsonValue> = listed
        .iter()
        .map(|i| json!({"@value": format!("ex:c{i}"), "@type": "@id"}))
        .collect();
    objects.push(json!({"@value": "ex:absent", "@type": "@id"}));
    objects.push(JsonValue::Null);
    let dataset = json!({"from": CASES, "fromNamed": [LABELS]});
    for graph in [format!("<{LABELS}>"), "?g".to_string()] {
        let queries = [
            sparql(
                &format!("FROM <{CASES}> FROM NAMED <{LABELS}>"),
                "?c ?x",
                &format!("GRAPH {graph} {{ ?c ex:labelClass ?x }}"),
                &format!("VALUES ?c {{ {constants}ex:absent UNDEF }}"),
            ),
            jsonld(
                &dataset,
                json!({"select": ["?c", "?x"],
                       "where": [["graph", graph.trim_start_matches('<').trim_end_matches('>'),
                                  {"@id": "?c", "ex:labelClass": "?x"}],
                                 ["values", ["?c", objects.clone()]]]}),
            ),
        ];
        for (query, trails_the_block) in queries.into_iter().zip([true, false]) {
            let (rows, report) = run(&fluree, &query).await;
            assert_eq!(rows, expected, "{query:?}");
            if !trails_the_block {
                continue;
            }
            let roots: Vec<&JsonValue> = report["roots"].as_array().into_iter().flatten().collect();
            let stamps = stamps_under(&roots);
            assert!(
                stamps.iter().any(|s| s == "values_sid_lane=proceed"),
                "{query:?}: the VALUES must key the block's subjects by Sid: {stamps:?}\n{report:#}"
            );
        }
    }
}

/// What a parent row leaves unbound (a VALUES `UNDEF`), the `GRAPH` block it
/// seeds may bind, and the join keeps the block's term while every bound
/// parent column leaves as it came in. The block over one ledger runs per
/// parent row, and over a dataset spanning ledgers once per parent batch;
/// both answer alike, on both surfaces.
#[tokio::test]
async fn a_graph_block_binds_what_its_parent_row_left_unbound() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    seed(&fluree).await;
    let listed: Vec<usize> = (0..N).step_by(9).collect();
    // Every subject once (the `UNDEF` row), the listed ones once more.
    let mut expected: BTreeMap<String, usize> = BTreeMap::new();
    for i in (0..N).chain(listed.iter().copied()) {
        let row = row_key([("c", format!("{EX}c{i}")), ("x", label_of(i).0)]);
        *expected.entry(row).or_default() += 1;
    }
    let constants: String = listed.iter().map(|i| format!("ex:c{i} ")).collect();
    let mut objects: Vec<JsonValue> = listed
        .iter()
        .map(|i| json!({"@value": format!("ex:c{i}"), "@type": "@id"}))
        .collect();
    objects.push(JsonValue::Null);
    for (from, dataset) in [
        (
            format!("FROM <{CASES}> FROM NAMED <{LABELS}>"),
            json!({"from": CASES, "fromNamed": [LABELS]}),
        ),
        (
            format!("FROM <{LABELS}> FROM NAMED <{LABELS}>"),
            json!({"from": LABELS, "fromNamed": [LABELS]}),
        ),
    ] {
        let queries = [
            sparql(
                &from,
                "?c ?x",
                &format!(
                    "VALUES ?c {{ {constants}UNDEF }} GRAPH <{LABELS}> {{ ?c ex:labelClass ?x }}"
                ),
                "",
            ),
            jsonld(
                &dataset,
                json!({"select": ["?c", "?x"],
                       "where": [["values", ["?c", objects.clone()]],
                                 ["graph", LABELS, {"@id": "?c", "ex:labelClass": "?x"}]]}),
            ),
        ];
        for query in queries {
            let (rows, _) = run(&fluree, &query).await;
            assert_eq!(rows, expected, "{query:?}");
        }
    }
}

/// Values of `ex:note` each subject of `labels` has in
/// [`a_graph_reads_under_each_dataset_entrys_own_policy`]: enough that a
/// block over every subject hands on more rows than a batch holds.
const NOTES: usize = 6;

/// One graph, three times in a dataset that spans ledgers: under a policy of
/// its own that hides `ex:labelClass`; with no governance applied, so under
/// the query's policy, which hides `ex:note`; and unrestricted. The entries
/// share the ledger's snapshot, overlay, graph and `t`, which is all that the
/// memos a block's join keeps for its member are keyed by, and each shows what
/// its own policy shows wherever the others are read: in a block before it, in
/// the block around it, or in the block inside it. SPARQL and JSON-LD twins.
///
/// Run with the graph in another ledger than the default graph's, and in the
/// same one. A block's join takes the batched lanes, over an overlay it has to
/// translate, for an unrestricted entry; for a governed one only where its
/// policy leaves the predicate alone and is coded as the query is, which is
/// the default graph's ledger.
#[tokio::test]
async fn a_graph_reads_under_each_dataset_entrys_own_policy() {
    assert_index_defaults();
    let fluree = FlureeBuilder::memory().build_memory();
    seed(&fluree).await;
    // Half of the notes indexed, half in novelty.
    let no_background = IndexConfig {
        reindex_min_bytes: 1_000_000_000,
        reindex_max_bytes: 1_000_000_000,
    };
    for (half, indexed) in [(0..NOTES / 2, true), (NOTES / 2..NOTES, false)] {
        let notes: Vec<String> = half.map(|n| format!("n{n}")).collect();
        let nodes: Vec<JsonValue> = (0..N)
            .map(|i| json!({"@id": format!("ex:c{i}"), "ex:note": notes}))
            .collect();
        let ledger = fluree.ledger(LABELS).await.expect("load labels");
        fluree
            .insert_with_opts(
                ledger,
                &json!({"@context": {"ex": EX}, "@graph": nodes}),
                TxnOpts::default(),
                CommitOpts::default(),
                &no_background,
            )
            .await
            .expect("insert notes");
        if indexed {
            crate::support::build_and_publish_index(&fluree, LABELS).await;
        }
    }

    let hiding = |property: &str| GovernanceOptions {
        policy: Some(json!([{
            "@id": format!("{EX}hide"),
            "f:action": "f:view",
            "f:required": true,
            "f:onProperty": [{"@id": format!("{EX}{property}")}],
            "f:allow": false
        }])),
        default_allow: Some(true),
        ..Default::default()
    };
    let entry = |name: &str| format!("http://example.org/entry/{name}");
    let shows = |name: &str, property: &str| match name {
        "own" => property != "labelClass",
        "inherits" => property != "note",
        _ => true,
    };
    let values = |property: &str, i: usize| -> Vec<String> {
        match property {
            "labelClass" => vec![label_of(i).0],
            _ => (0..NOTES).map(|n| format!("n{n}")).collect(),
        }
    };

    let mut wrong = Vec::new();
    for (default, all, selective, modulus, residue) in [
        (CASES, "status", "kind", 20, 7),
        (LABELS, "labelRank", "labelRank", 7, 3),
    ] {
        let dataset = DataSetDb::new()
            .with_default(
                fluree
                    .db_with_policy(default, &hiding("note"))
                    .await
                    .expect("the default graph, under the query's policy"),
            )
            .with_named(
                entry("own"),
                fluree
                    .db_with_policy(LABELS, &hiding("labelClass"))
                    .await
                    .expect("labels under its own policy"),
            )
            .with_named(
                entry("inherits"),
                fluree.db(LABELS).await.expect("labels, no governance"),
            )
            .with_named(
                entry("open"),
                fluree
                    .wrap_policy_defaults(fluree.db(LABELS).await.expect("labels"))
                    .await
                    .expect("labels, unrestricted"),
            )
            .with_named(
                entry("cases"),
                fluree
                    .db(CASES)
                    .await
                    .expect("so the dataset spans ledgers"),
            );

        // One block: what it shows, and through which lane. The notes of every
        // subject, and the class of a few (of every subject it is a scan).
        for name in ["own", "inherits", "open"] {
            for property in ["labelClass", "note"] {
                let shown = shows(name, property);
                let every = property == "note";
                let expected: BTreeMap<String, usize> = (0..N)
                    .filter(|i| shown && (every || i % modulus == residue))
                    .flat_map(|i| {
                        values(property, i)
                            .into_iter()
                            .map(move |x| (row_key([("c", format!("{EX}c{i}")), ("x", x)]), 1))
                    })
                    .collect();
                let (graph, pred) = (entry(name), format!("ex:{property}"));
                let (driving, of, of_jsonld) = if every {
                    (format!("ex:{all}"), "?s".to_string(), json!("?s"))
                } else {
                    (
                        format!("ex:{selective}"),
                        residue.to_string(),
                        json!(residue),
                    )
                };
                for query in [
                    sparql(
                        "",
                        "?c ?x",
                        &format!("?c {driving} {of} . GRAPH <{graph}> {{ ?c {pred} ?x }}"),
                        "",
                    ),
                    jsonld(
                        &json!({}),
                        json!({"select": ["?c", "?x"],
                               "where": [{"@id": "?c", (driving.as_str()): of_jsonld},
                                         ["graph", graph, {"@id": "?c", (pred.as_str()): "?x"}]]}),
                    ),
                ] {
                    let label = format!("over {default}, {property} in {name}: {query:?}");
                    let (rows, stamps) = run_on(&fluree, &dataset, &query).await;
                    if rows != expected {
                        wrong.push(format!(
                            "{label}: {} rows, want {}",
                            rows.values().sum::<usize>(),
                            expected.values().sum::<usize>()
                        ));
                    }
                    let probed = stamps.iter().any(|s| s == "nested-loop-batched=proceed");
                    if probed != (name == "open" || (shown && default == LABELS)) {
                        wrong.push(format!("{label}: batched probe {probed}: {stamps:?}"));
                    }
                }
            }
        }

        // Two blocks over two of the entries, one after the other and nested.
        for (a, b) in [
            ("own", "inherits"),
            ("inherits", "own"),
            ("own", "open"),
            ("open", "own"),
            ("inherits", "open"),
            ("open", "inherits"),
        ] {
            for (p, q) in [
                ("labelClass", "note"),
                ("note", "labelClass"),
                ("labelClass", "labelClass"),
            ] {
                let mut expected: BTreeMap<String, usize> = BTreeMap::new();
                for i in (0..N).filter(|i| i % modulus == residue) {
                    if !(shows(a, p) && shows(b, q)) {
                        break;
                    }
                    for x in values(p, i) {
                        for y in values(q, i) {
                            let row = [("c", format!("{EX}c{i}")), ("x", x.clone()), ("y", y)];
                            *expected.entry(row_key(row)).or_default() += 1;
                        }
                    }
                }
                let (ga, gb) = (entry(a), entry(b));
                let (p_iri, q_iri) = (format!("ex:{p}"), format!("ex:{q}"));
                let driving = format!("ex:{selective}");
                let in_a = json!({"@id": "?c", (p_iri.as_str()): "?x"});
                let block_b = json!(["graph", gb, {"@id": "?c", (q_iri.as_str()): "?y"}]);
                let select = |blocks: String| {
                    let body = format!("?c {driving} {residue} . {blocks}");
                    sparql("", "?c ?x ?y", &body, "")
                };
                let select_jsonld = |mut blocks: Vec<JsonValue>| {
                    blocks.insert(0, json!({"@id": "?c", (driving.as_str()): residue}));
                    jsonld(
                        &json!({}),
                        json!({"select": ["?c", "?x", "?y"], "where": blocks}),
                    )
                };
                for query in [
                    select(format!(
                        "GRAPH <{ga}> {{ ?c {p_iri} ?x }} GRAPH <{gb}> {{ ?c {q_iri} ?y }}"
                    )),
                    select(format!(
                        "GRAPH <{ga}> {{ ?c {p_iri} ?x . GRAPH <{gb}> {{ ?c {q_iri} ?y }} }}"
                    )),
                    select_jsonld(vec![json!(["graph", ga, in_a]), block_b.clone()]),
                    select_jsonld(vec![json!(["graph", ga, in_a, block_b])]),
                ] {
                    let (rows, _) = run_on(&fluree, &dataset, &query).await;
                    if rows != expected {
                        wrong.push(format!(
                            "over {default}, {p} in {a}, {q} in {b}: {} rows, want {}: {query:?}",
                            rows.values().sum::<usize>(),
                            expected.values().sum::<usize>()
                        ));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A FILTER on a literal of a custom datatype is pushed into the block's scan
/// as a bound of that datatype, which each reader resolves in the index it
/// reads. The join's lanes read another ledger's block through that ledger's
/// index, and match the bound there, over stored facts and over novelty.
#[tokio::test]
async fn a_typed_filter_in_a_graph_block_matches_through_the_members_index() {
    const OUTER: &str = "lanes-typed-outer:main";
    const CODES: &str = "lanes-typed-codes:main";
    let fluree = FlureeBuilder::memory().build_memory();
    let ctx = json!({"ex": EX});
    let code = |i: usize| {
        let value = if i.is_multiple_of(2) { "x" } else { "y" };
        json!({"@id": format!("ex:c{i}"), "ex:code": {"@value": value, "@type": "ex:Code"}})
    };
    let insert = |id: &'static str, graph: Vec<JsonValue>| {
        let (fluree, ctx) = (&fluree, &ctx);
        async move {
            let ledger = fluree.ledger(id).await.expect("ledger");
            fluree
                .insert(ledger, &json!({"@context": ctx, "@graph": graph}))
                .await
                .unwrap_or_else(|e| panic!("insert into {id}: {e}"));
        }
    };
    for id in [OUTER, CODES] {
        genesis_ledger(&fluree, id).await;
    }
    let kinds = |i: usize| json!({"@id": format!("ex:c{i}"), "ex:kind": i % 4});
    insert(OUTER, (0..N).map(kinds).collect()).await;
    insert(CODES, (0..N / 2).map(code).collect()).await;

    let queries = [
        sparql(
            &format!("FROM <{OUTER}> FROM NAMED <{CODES}>"),
            "?c ?v",
            &format!(
                "?c ex:kind 2 . GRAPH <{CODES}> {{ ?c ex:code ?v FILTER(?v = \"x\"^^ex:Code) }}"
            ),
            "",
        ),
        jsonld(
            &json!({"from": OUTER, "fromNamed": [CODES]}),
            json!({"select": ["?c", "?v"], "where": [
                {"@id": "?c", "ex:kind": 2},
                ["graph", CODES, {"@id": "?c", "ex:code": "?v"},
                    ["filter", "(= ?v (str-dt \"x\" \"ex:Code\"))"]]
            ]}),
        ),
    ];
    let expected = |subjects: usize| -> BTreeMap<String, usize> {
        (0..subjects)
            .filter(|i| i % 4 == 2)
            .map(|i| (row_key([("c", format!("{EX}c{i}")), ("v", "x".into())]), 1))
            .collect()
    };
    let _switch = crate::support::FAST_PATH_SWITCH.read().await;
    for (state, subjects) in [
        ("unindexed", N / 2),
        ("indexed", N / 2),
        ("indexed, with novelty", N),
    ] {
        match state {
            "indexed" => {
                for id in [OUTER, CODES] {
                    crate::support::build_and_publish_index(&fluree, id).await;
                    fluree.disconnect_ledger(id).await;
                }
            }
            "indexed, with novelty" => insert(CODES, (N / 2..N).map(code).collect()).await,
            _ => {}
        }
        for query in &queries {
            let (rows, report) = run(&fluree, query).await;
            assert_eq!(rows, expected(subjects), "{state}: {query:?}");
            let roots: Vec<&JsonValue> = report["roots"].as_array().into_iter().flatten().collect();
            assert_eq!(
                stamps_under(&roots).contains(&"nested-loop-batched=proceed".to_string()),
                state != "unindexed",
                "{state}: the join's lane reads the member's index: {report:#}"
            );
        }
    }
}
